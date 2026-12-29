"""The parts of the provider, inside a real Airflow. Whole DAGs: test_whole_dags.py."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from types import SimpleNamespace

import pytest

BOAT = {"prompt": "a paper boat"}


@pytest.fixture(autouse=True)
def short_pauses(monkeypatch, server):
    import imagera_provider.hook

    monkeypatch.setattr(imagera_provider.hook.time, "sleep", lambda seconds: None)


def context(**changed):
    ti = {"dag_id": "shop", "task_id": "Draw boats!", "run_id": "manual__1", "map_index": -1, **changed}
    return {"ti": SimpleNamespace(**ti, xcom_push=lambda key, value: None)}


def operator(**given):
    from imagera_provider.operator import ImageraRunOperator

    return ImageraRunOperator(**{"task_id": "draw", "model": "z-image", "input": BOAT, "poll_interval": 0.01, **given})


def test_the_connection_form_asks_for_an_api_key_only(server):
    # First in this file, as in a web server: Airflow 3.0 and 3.1 keep what the first caller has loaded.
    try:
        from airflow.api_fastapi.core_api.services.ui.connections import HookMetaService
    except ImportError:  # Airflow 2
        from airflow.providers_manager import ProvidersManager

        form = ProvidersManager().field_behaviours["imagera"]
        assert form["relabeling"] == {"password": "API key"}
        assert set(form["hidden_fields"]) == {"host", "schema", "login", "port", "extra"}
        return
    forms = {hook.connection_type: hook.standard_fields for hook in HookMetaService.hook_meta_data()}
    if not any(forms.values()):
        pytest.skip("Airflow 3.0 without Flask AppBuilder shows its plain form for every connection type")
    form = forms["imagera"]
    assert form.password.title == "API key" and not form.password.hidden
    assert all(field.hidden for field in (form.host, form.url_schema, form.login, form.port))


def test_airflow_finds_the_provider_and_its_connection_type(server):
    from airflow.providers_manager import ProvidersManager

    manager = ProvidersManager()
    assert manager.providers["airflow-provider-imagera"].version == "0.1.0"
    assert manager.hooks["imagera"].hook_name == "Imagera"


def test_a_sensor_leaves_the_worker_and_looks_again(api):
    from imagera_provider.sensor import ImageraRunSensor

    api.plan = [["IN_QUEUE", "IN_PROGRESS", "COMPLETED"]]
    run = operator(wait_for_completion=False).execute(context())
    sensor = ImageraRunSensor(task_id="done", request_id=run["request_id"])
    assert (sensor.mode, sensor.poke_interval) == ("reschedule", 30)
    assert not sensor.poke(context()).is_done
    assert sensor.poke(context()).is_done


def test_a_run_above_the_limit_is_never_started(api):
    from airflow.exceptions import AirflowFailException

    api.usd, api.held_usd = 0.25, 0.4
    with pytest.raises(AirflowFailException, match=r"costs \$0\.2500, up to \$0\.4000 if a backup server .* started"):
        operator(max_usd=0.3).execute(context())
    assert not api.starts()
    assert operator(max_usd=0.4).execute(context())["usd"] == 0.25


@pytest.mark.parametrize("limit", ["None", "", "a dollar"])
def test_a_limit_that_is_no_number_stops_the_task(api, limit):
    from airflow.exceptions import AirflowFailException

    task = operator(max_usd="{{ params.limit }}")
    for rendered in (limit, None):  # with native rendering a missing value arrives as None
        task.max_usd = rendered
        with pytest.raises(AirflowFailException, match="not a number. Nothing was started"):
            task.execute(context())
    assert not api.seen


def test_the_higher_of_the_two_prices_counts_and_a_missing_one_stops_the_task(api):
    from airflow.exceptions import AirflowFailException

    api.usd, api.held_usd = 0.5, 0.01
    with pytest.raises(AirflowFailException, match=r"costs \$0\.5000\. max_usd is \$0\.0500"):
        operator(max_usd=0.05).execute(context())
    for answer in ({"credits": 3}, {"usd": 0.01, "currency": "eur"}):
        api.faults = [(200, answer, {})]
        with pytest.raises(AirflowFailException, match="no price in US dollars"):
            operator(max_usd=0.05).execute(context())
    assert not api.starts()


def test_a_price_that_rose_between_two_tries_names_the_way_out(api):
    operator(max_usd=0.05).execute(context(try_number=1))
    api.usd = 0.06
    with pytest.raises(Exception, match="a higher max_usd finds it"):
        operator(max_usd=0.05).execute(context(try_number=2))
    assert operator(max_usd=0.07).execute(context(try_number=3))["request_id"] == "req_1"
    assert len(api.runs) == 1


def test_a_retried_task_finds_its_run_and_is_not_charged_twice(api):
    api.plan = [["IN_QUEUE", "COMPLETED"]]
    first, again = operator().execute(context()), operator().execute(context())
    assert first == again and len(api.runs) == 1
    keys = {headers["Idempotency-Key"] for _, _, headers, _ in api.starts()}
    assert len(keys) == 1


@pytest.mark.parametrize(
    "other", [{"run_id": "manual__2"}, {"map_index": 3}, {"task_id": "other"}, {"dag_id": "other"}]
)
def test_other_work_gets_a_run_of_its_own(api, other):
    operator().execute(context())
    operator().execute(context(**other))
    assert len(api.runs) == 2
    operator(input={"prompt": "a kite"}).execute(context())
    assert len(api.runs) == 3


def test_the_order_of_the_inputs_does_not_matter(api):
    operator(input={"prompt": "a kite", "aspect_ratio": "1:1"}).execute(context())
    operator(input={"aspect_ratio": "1:1", "prompt": "a kite"}).execute(context())
    assert len(api.runs) == 1


def test_a_failed_run_is_started_anew_by_the_next_try(api):
    from airflow.exceptions import AirflowException, AirflowFailException

    api.plan = [["IN_QUEUE", "FAILED"], ["IN_QUEUE", "FAILED"], ["IN_QUEUE", "COMPLETED"]]
    for _ in range(2):
        with pytest.raises(AirflowException, match="ended as FAILED: The provider gave up. It was not charged") as bad:
            operator().execute(context())
        assert not isinstance(bad.value, AirflowFailException)
    assert operator().execute(context())["request_id"] == "req_3"
    assert operator().execute(context())["request_id"] == "req_3"


def test_wrong_input_fails_without_retries(api):
    from airflow.exceptions import AirflowFailException

    wrong = {"path": "/size", "message": "Not one of 1K, 2K."}
    problem = {"detail": "One or more parameters were rejected.", "code": "invalid_request", "errors": [wrong]}
    api.faults = [(422, problem, {})]
    with pytest.raises(AirflowFailException, match="rejected. /size: Not one of 1K, 2K."):
        operator().execute(context())


def test_a_busy_api_is_asked_again_with_the_same_key(api):
    busy = {"detail": "Too many runs at once.", "code": "concurrency_limit_reached", "retryable": True}
    api.faults = [(429, busy, {"Retry-After": "1"}), (502, b"<html>bad gateway</html>", {})]
    assert operator().execute(context())["request_id"] == "req_1"
    assert len({headers["Idempotency-Key"] for _, _, headers, _ in api.starts()}) == 1


def test_a_start_whose_line_dropped_is_found_again_when_the_api_lets_go(api):
    held = {"detail": "The first request with this key is still open.", "code": "idempotency_conflict"}
    api.faults = [(409, held, {"Retry-After": "1"})] * 7
    assert operator().execute(context())["request_id"] == "req_1"
    api.faults = [(409, held, {})] * 8
    with pytest.raises(Exception, match="still open"):
        operator().execute(context())
    assert not api.faults


def test_the_pauses_outlast_a_held_start(api, monkeypatch):
    import imagera_provider.hook as hook

    slept = []
    monkeypatch.setattr(hook.time, "sleep", slept.append)
    api.faults = [(409, {"code": "idempotency_conflict", "retryable": True}, {"Retry-After": "1"})] * 7
    operator().execute(context())
    assert sum(slept) > hook.HOLD_SECONDS


@pytest.mark.parametrize("code, status", [("spend_limit_exceeded", 429), ("not_implemented", 501)])
def test_what_a_pause_cannot_help_fails_without_retries(api, code, status):
    from airflow.exceptions import AirflowFailException

    api.faults = [(status, {"detail": "Not today.", "code": code}, {"Retry-After": "Tue, 29 Dec 2026 00:00:00 GMT"})]
    with pytest.raises(AirflowFailException, match="Not today."):
        operator().execute(context())
    assert len(api.seen) == 1


@pytest.mark.parametrize(
    "given, held", [({}, True), ({"wait_for_completion": False}, False), ({"deferrable": True}, False)]
)
def test_only_a_waiting_worker_lets_the_api_hold_the_start(api, given, held):
    operator(**given).execute(context())
    assert ("Prefer" in api.starts()[0][2]) is held


def test_a_run_that_is_not_finished_has_no_result(api):
    from imagera_provider.hook import ImageraHook

    api.plan = [["IN_QUEUE", "IN_PROGRESS", "COMPLETED"]]
    run = operator(wait_for_completion=False).execute(context())
    with pytest.raises(Exception, match="not finished yet: IN_PROGRESS"):
        ImageraHook().result(run["request_id"])
    # The status can be a moment ahead of the files.
    early = (202, {"detail": "Still running.", "code": "request_not_ready"}, {"Retry-After": "1"})
    api.faults = [(200, {"status": "COMPLETED"}, {}), early, early]
    assert ImageraHook().result(run["request_id"])["files"]


def test_files_beside_the_result_and_data_are_handed_on(api):
    frame = {"url": f"{api.url}/files/last.png", "file_name": "last.png", "content_type": "image/png"}
    api.result = {"extras": {"last_frame": frame}, "metadata": {"ai_generated": True}}
    result = operator().execute(context())
    assert [file["kind"] for file in result["files"]] == ["image", "last_frame"]
    assert result["metadata"] == {"ai_generated": True}


def test_a_copy_is_whole_or_not_there(api, tmp_path):
    from airflow.exceptions import AirflowException, AirflowFailException

    api.file_faults = [(200, b"half", {"Content-Length": "4000"}), (403, b"no", {})]
    for why in ("RemoteProtocolError", "HTTP 403"):
        with pytest.raises(AirflowException, match=f"boat.png could not be copied: {why}") as bad:
            operator(save_to=str(tmp_path)).execute(context())
        assert "signed" not in str(bad.value) and not isinstance(bad.value, AirflowFailException)
        assert not list(tmp_path.iterdir())
    operator(save_to=str(tmp_path)).execute(context())
    assert [(file.name, file.read_bytes()) for file in tmp_path.iterdir()] == [("req_1-1.png", b"PNG of a boat")]
    assert len(api.runs) == 1


@pytest.mark.parametrize(
    "url, name, saved",
    [("/files/download?id=1", "clip.mp4", "a.mp4"), ("/files/x.png/", "", "a.png"), ("/files/x.p-n", "y", "a")],
)
def test_the_ending_of_a_copy(api, tmp_path, url, name, saved):
    from imagera_provider.operator import _save

    _save({"url": api.url + url, "file_name": name}, str(tmp_path), "a")
    _save({"url": api.url + url, "file_name": name}, str(tmp_path / "in"), "../../a")
    assert sorted(path.name for path in tmp_path.rglob("*")) == sorted(["in", saved, saved.replace("a", "-a", 1)])


def test_tags_are_always_ones_the_api_takes(api):
    from imagera_provider.hook import ImageraHook

    ImageraHook().start("z-image", BOAT, tags=("_Team: Shop", "", "--", *(f"t{n}" for n in range(20))))
    ImageraHook().start("z-image", BOAT, tags=("...",))
    first, second = (headers for _, _, headers, _ in api.starts())
    assert first["Imagera-Tags"] == "team:-shop,t0,t1,t2,t3,t4,t5,t6,t7,t8"
    assert "Imagera-Tags" not in second


def test_every_run_carries_its_dag_and_task_as_tags(api):
    operator().execute(context())
    (_, _, headers, body) = api.starts()[0]
    assert headers["Imagera-Tags"] == "airflow,dag:shop,task:draw-boats-"
    assert body == BOAT


def test_a_killed_task_cancels_its_run(api):
    task = operator(wait_for_completion=False)
    api.plan = [["IN_QUEUE"]]
    task.on_kill()  # before anything was started
    task.execute(context())
    task.on_kill()
    assert api.seen[-1][:2] == ("PUT", "/v1/queue/requests/req_1/cancel")


def test_the_trigger_can_be_stored_and_says_what_went_wrong(api):
    from imagera_provider.trigger import ImageraRunTrigger

    path, given = ImageraRunTrigger("req_1", "imagera_default", 0.01).serialize()
    assert path == "imagera_provider.trigger.ImageraRunTrigger"

    async def event(trigger):
        return [e.payload async for e in trigger.run()]

    api.plan = [["IN_QUEUE", "IN_PROGRESS", "COMPLETED"]]
    operator(wait_for_completion=False).execute(context())
    api.faults = [(503, {"detail": "Back soon."}, {})]
    assert asyncio.run(event(ImageraRunTrigger(**given))) == [{"request_id": "req_1", "error": None, "refused": False}]
    api.faults = [(404, {"detail": "No such run.", "code": "request_not_found"}, {})]
    assert asyncio.run(event(ImageraRunTrigger(**given)))[0]["error"] == "No such run."
    with pytest.raises(Exception, match="No such run."):
        operator().execute_complete(context(), {"request_id": "req_1", "error": "No such run."})


def test_the_trigger_is_patient_with_a_busy_api_and_tells_a_refusal_apart(api):
    from airflow.exceptions import AirflowFailException

    from imagera_provider.trigger import ImageraRunTrigger

    def event(conn_id="imagera_default"):
        async def first():
            return [e.payload async for e in ImageraRunTrigger("req_1", conn_id, 0.001).run()][0]

        return asyncio.run(first())

    operator(wait_for_completion=False).execute(context())
    api.faults = [(429, {"detail": "Slower."}, {})] * 25 + [(200, b"<html>", {}), (200, b"{}", {})]
    assert event() == {"request_id": "req_1", "error": None, "refused": False}
    api.faults = [(503, {"detail": "Down."}, {})] * 10
    assert event() == {"request_id": "req_1", "error": "Down.", "refused": False}
    refused = event("wrong_key")
    assert refused == {"request_id": "req_1", "error": "This key is not known.", "refused": True}
    with pytest.raises(AirflowFailException, match="not known"):
        operator().execute_complete(context(), refused)


def test_a_waiting_task_that_is_killed_cancels_its_run(api):
    from airflow.triggers.base import BaseTrigger

    from imagera_provider.trigger import ImageraRunTrigger

    api.plan = [["IN_QUEUE"]]
    operator(wait_for_completion=False).execute(context())
    asyncio.run(ImageraRunTrigger("req_1", "imagera_default", 0.01).on_kill())
    assert api.seen[-1][:2] == ("PUT", "/v1/queue/requests/req_1/cancel")
    from airflow import __version__

    # The name that Airflow calls. If it goes away again, the README is wrong.
    assert hasattr(BaseTrigger, "on_kill") == (tuple(map(int, __version__.split(".")[:2])) >= (3, 3))


def test_a_wait_has_an_end(api):
    api.plan = [["IN_QUEUE", "IN_PROGRESS"]]
    with pytest.raises(Exception, match="A retry goes on waiting"):
        operator(run_timeout=timedelta(seconds=-1)).execute(context())


def test_the_test_key_of_the_connection_form(api):
    from imagera_provider.hook import ImageraHook

    assert ImageraHook().test_connection() == (True, "The key works.")
    assert ImageraHook("wrong_key").test_connection() == (False, "This key is not known.")
    assert not api.starts()
    api.faults = [(503, {"detail": "Back soon."}, {})]
    before = len(api.seen)
    assert ImageraHook().test_connection() == (False, "Back soon.")
    assert len(api.seen) == before + 1  # the web server waits for the answer: no second question
