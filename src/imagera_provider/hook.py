"""ImageraHook: one connection to the Imagera API."""

from __future__ import annotations

import hashlib
import json
import re
import time
import uuid
from typing import Any, NamedTuple
from urllib.parse import quote

import httpx

from imagera_provider import CONNECTION_FORM, __version__
from imagera_provider._compat import AirflowException, AirflowFailException, BaseHook

API_URL = "https://api.imagera.ai"
KEYS_URL = "https://platform.imagera.ai/keys"
FINISHED = frozenset({"COMPLETED", "FAILED", "CANCELLED"})
_ATTEMPTS = 4
HOLD_SECONDS = 20  # the API may keep a submit open this long; most images are ready by then
# When the line drops, that submit is still held, and the same key is refused until it ends: 8 looks, 5 seconds apart.
_CONFLICT_ATTEMPTS, _CONFLICT_PAUSE = 8, 5
_AFTER_A_WAIT = frozenset({"idempotency_conflict", "request_not_ready", "workflow_changed"})
_NEVER_AGAIN = frozenset({"spend_limit_exceeded", "not_implemented"})
_MOST_RESTARTS = 50
_FIELDS = (("images", "image"), ("videos", "video"), ("audio", "audio"), ("files", "file"))


class ImageraError(AirflowException):
    """A run or a request that failed. Trying again can help, so the task's retries apply."""


class ImageraRefused(AirflowFailException, ImageraError):
    """Something has to change first: the input, the price limit, the key. The task fails without retries."""


class Price(NamedTuple):
    usd: float
    most: float
    """A backup server may finish the run at a higher price, never above this one."""


class ImageraHook(BaseHook):
    """Talks to the Imagera API with the key from an Airflow connection of the type ``imagera``.

    :param imagera_conn_id: The connection. Its password is an API key from https://platform.imagera.ai/keys
    """

    conn_name_attr = "imagera_conn_id"
    default_conn_name = "imagera_default"
    conn_type = "imagera"
    hook_name = "Imagera"

    def __init__(self, imagera_conn_id: str = default_conn_name) -> None:
        super().__init__()
        self.imagera_conn_id = imagera_conn_id
        self._client: httpx.Client | None = None

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """For Airflow before 3.2. Newer versions read the same from ``get_provider_info``."""
        return {name.replace("-", "_"): value for name, value in CONNECTION_FORM.items()}

    def get_conn(self) -> httpx.Client:
        if self._client is None:
            self._client = httpx.Client(**client_options(self.get_connection(self.imagera_conn_id)))
        return self._client

    def test_connection(self) -> tuple[bool, str]:
        """The "Test" key of Airflow's connection form. It reads one past request and starts nothing.

        It asks once and briefly, because the web server waits for it.
        """
        try:
            options = {**client_options(self.get_connection(self.imagera_conn_id)), "timeout": 10}
            with httpx.Client(**options) as client:
                reply = client.get("/v1/requests", params={"limit": 1})
        except Exception as error:
            return False, str(error)
        return (True, "The key works.") if reply.is_success else (False, problem_of(reply).text)

    def price(self, model: str, input: dict[str, Any]) -> Price:
        """What this exact run costs, in US dollars. Nothing is started."""
        found = self._call("POST", f"/v1/estimate/{quote(model, safe='')}", content=_body(input)).json()
        if found.get("usd") is None or found.get("currency", "usd") != "usd":
            raise ImageraRefused(f"The API named no price in US dollars for this run of {model}.")
        usd = float(found["usd"])
        return Price(usd, max(usd, float(found.get("held_usd") or 0)))

    def start(
        self,
        model: str,
        input: dict[str, Any],
        *,
        same_as: str = "",
        tags: tuple[str, ...] = (),
        hold_seconds: int = HOLD_SECONDS,
    ) -> dict[str, Any]:
        """Starts a run, or finds the one that was already started for the same work.

        :param same_as: Names the piece of work, for example DAG, DAG run and task. With the same name, model and input,
            the API hands back the first run within 24 hours and charges once. A run that failed or was cancelled is
            started anew. Without a name, every call starts a new run.
        :param tags: At most 10 labels for ``GET /v1/usage?group_by=tag``.
        :param hold_seconds: How long the API may keep the request open for a quick model. 0 answers at once.
        :returns: ``request_id`` and ``status``.
        """
        body = _body(input)
        name = hashlib.sha256("\n".join([same_as or uuid.uuid4().hex, model, body]).encode()).hexdigest()
        for restart in range(_MOST_RESTARTS):
            headers = {"Idempotency-Key": f"airflow-{name[:40]}-{restart}"}
            if hold_seconds > 0:
                headers["Prefer"] = f"wait={hold_seconds}"
            if labels := [label for label in map(_tag, tags) if label][:10]:
                headers["Imagera-Tags"] = ",".join(labels)
            reply = self._call("POST", f"/v1/queue/{quote(model, safe='')}", content=body, headers=headers)
            run = reply.json()
            found = {"request_id": run["request_id"], "status": run["status"]}
            if reply.headers.get("Idempotency-Replayed", "").lower() != "true":
                return found
            # The answer is the first one again, so its status may be old.
            found["status"] = self.status(found["request_id"])["status"]
            if found["status"] not in ("FAILED", "CANCELLED"):
                self.log.info("Found the run of an earlier try: %s. It is not charged again.", found["request_id"])
                return found
        raise ImageraRefused(f"This run failed {_MOST_RESTARTS} times today. Change the input or the model.")

    def status(self, request_id: str) -> dict[str, Any]:
        """``status`` is IN_QUEUE, IN_PROGRESS, COMPLETED, FAILED or CANCELLED."""
        return self._call("GET", f"/v1/queue/requests/{quote(request_id, safe='')}/status").json()

    def wait(self, request_id: str, *, timeout: float, poll_interval: float) -> None:
        """Returns when the run has ended, well or not."""
        give_up = time.monotonic() + timeout
        while self.status(request_id)["status"] not in FINISHED:
            if time.monotonic() > give_up:
                raise ImageraError(
                    f"The run {request_id} is still going after {timeout:.0f} seconds. A retry goes on waiting for it."
                )
            time.sleep(poll_interval)

    def result(self, request_id: str) -> dict[str, Any]:
        """The files of a finished run. Raises when it failed, which costs nothing, or when it is still going."""
        now = self.status(request_id)
        if now["status"] in ("FAILED", "CANCELLED"):
            why = now.get("error") or {}
            text = f"The run {request_id} ended as {now['status']}: {why.get('message') or 'no reason given'}"
            kind = ImageraRefused if why.get("code") in ("content_policy", "invalid_request") else ImageraError
            raise kind(f"{text} It was not charged.")
        if now["status"] != "COMPLETED":
            raise ImageraError(f"The run {request_id} is not finished yet: {now['status']}")
        run = self._call("GET", f"/v1/queue/requests/{quote(request_id, safe='')}").json()
        made = [(kind, item) for field, kind in _FIELDS for item in run.get(field) or []]
        made += (run.get("extras") or {}).items()  # such as last_frame or usdz_model
        files = [
            {"kind": kind, "url": item["url"], "file_name": item.get("file_name"), "type": item.get("content_type")}
            for kind, item in made
        ]
        cost = run.get("cost") or {}
        found = {"request_id": request_id, "model": run.get("model"), "files": files, "usd": cost.get("usd")}
        # Some models answer with data instead of a file, for example whether a picture was made by AI.
        return {**found, "metadata": run["metadata"]} if run.get("metadata") else found

    def cancel(self, request_id: str) -> bool:
        """Cancels a run that still waits in the queue. One that has begun goes on: then this is False."""
        try:
            self._call("PUT", f"/v1/queue/requests/{quote(request_id, safe='')}/cancel")
        except ImageraError as error:
            self.log.info("Not cancelled: %s", error)
            return False
        return True

    def _call(self, method: str, path: str, **request: Any) -> httpx.Response:
        """One request, sent again when the line drops or the API is busy. A start repeats under the same key."""
        client = self.get_conn()
        for attempt in range(1, _CONFLICT_ATTEMPTS + 1):
            try:
                reply = client.request(method, path, **request)
            except httpx.TransportError as error:
                if attempt >= _ATTEMPTS:
                    raise ImageraError(f"No answer from the Imagera API: {error}") from error
                time.sleep(2**attempt)
                continue
            # 202 is the good answer to a start, and "not ready" to a question for the result.
            if reply.is_success and not (method == "GET" and reply.status_code == 202):
                return reply
            problem = problem_of(reply)
            held = problem.code == "idempotency_conflict"
            if not problem.again or attempt >= (_CONFLICT_ATTEMPTS if held else _ATTEMPTS):
                raise (ImageraError if problem.again else ImageraRefused)(problem.text)
            time.sleep(max(problem.pause, _CONFLICT_PAUSE) if held else problem.pause or 2**attempt)
        raise AssertionError("unreachable")


class Problem(NamedTuple):
    text: str
    again: bool
    """The same request may work after a pause."""
    pause: float
    code: str


def problem_of(reply: httpx.Response) -> Problem:
    """The API's problem document in one sentence, with every wrong field named."""
    try:
        said = reply.json()
    except ValueError:
        said = {}
    said = said if isinstance(said, dict) else {}
    text = said.get("detail") or said.get("title") or f"The Imagera API answered HTTP {reply.status_code}."
    fields = [f"{e.get('path') or 'input'}: {e.get('message')}" for e in said.get("errors") or []]
    code = str(said.get("code") or "")
    busy = reply.status_code in (408, 429) or reply.status_code >= 500 or code in _AFTER_A_WAIT
    again = bool(said.get("retryable", busy)) and code not in _NEVER_AGAIN
    after = reply.headers.get("Retry-After", "")
    return Problem(" ".join([text, *fields]), again, min(float(after), 60) if after.isdigit() else 0, code)


def client_options(connection: Any) -> dict[str, Any]:
    """The arguments of an httpx client for an Airflow connection. A host is only needed for tests."""
    key = (connection.password or "").strip()
    if not key:
        raise ImageraRefused(f"The connection {connection.conn_id} has no API key. Create one at {KEYS_URL}")
    host = (connection.host or "").strip()
    return {
        "base_url": (host if "://" in host else f"https://{host}") if host else API_URL,
        "headers": {
            "Authorization": f"Key {key}",
            "Content-Type": "application/json",
            "User-Agent": f"airflow-provider-imagera/{__version__}",
        },
        "timeout": httpx.Timeout(HOLD_SECONDS + 40, connect=15),
    }


def _body(input: dict[str, Any]) -> str:
    """Always the same bytes for the same input, or a repeated start would count as a different one."""
    return json.dumps(input, sort_keys=True, ensure_ascii=False)


def _tag(text: str) -> str:
    """Tags take lowercase letters, digits and _ . : - and at most 64 of them. The first is a letter or a digit."""
    return re.sub(r"[^a-z0-9_.:-]+", "-", text.lower()).lstrip("_.:-")[:64]
