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
    assert asyncio.run(event(ImageraRunTrigger(**given))) == [{"request_id": "req_1", "error": None}]
    api.faults = [(404, {"detail": "No such run.", "code": "request_not_found"}, {})]
    assert asyncio.run(event(ImageraRunTrigger(**given)))[0]["error"] == "No such run."
    with pytest.raises(Exception, match="No such run."):
        operator().execute_complete(context(), {"request_id": "req_1", "error": "No such run."})


def test_a_wait_has_an_end(api):
    api.plan = [["IN_QUEUE", "IN_PROGRESS"]]
    with pytest.raises(Exception, match="A retry goes on waiting"):
        operator(run_timeout=timedelta(seconds=-1)).execute(context())


def test_the_test_key_of_the_connection_form(api):
    from imagera_provider.hook import ImageraHook

    assert ImageraHook().test_connection() == (True, "The key works.")
    assert ImageraHook("wrong_key").test_connection() == (False, "This key is not known.")
    assert not api.starts()
