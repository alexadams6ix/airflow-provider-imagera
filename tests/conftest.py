"""An Airflow of its own for the tests, and a web server that answers like api.imagera.ai. No key, no cost."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

HOME = tempfile.mkdtemp(prefix="airflow-")
os.environ.update(
    AIRFLOW_HOME=HOME,
    AIRFLOW__CORE__LOAD_EXAMPLES="False",
    AIRFLOW__CORE__UNIT_TEST_MODE="False",
    AIRFLOW__CORE__DAGS_FOLDER=os.path.join(os.path.dirname(__file__), "dags"),
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=f"sqlite:///{HOME}/airflow.db",
)
KEY = "not-a-real-key"


class FakeApi:
    """Keeps every request, and every run under its idempotency key."""

    def __init__(self) -> None:
        self.reset()
        api = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args) -> None: ...

            def answer(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                code, said, headers = api.reply(self.command, self.path, dict(self.headers), body)
                raw = said if isinstance(said, bytes) else json.dumps(said).encode()
                self.send_response(code)
                for name, value in {"Content-Length": str(len(raw)), **headers}.items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(raw)

            do_GET = do_POST = do_PUT = answer

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def reset(self) -> None:
        self.seen: list[tuple] = []
        self.runs: dict[str, dict] = {}
        self.plan: list[list[str]] = []  # what the next runs go through; else they are done at once
        self.usd, self.held_usd = 0.01, None
        self.faults: list[tuple] = []  # answers given before the real ones
        self.file_faults: list[tuple] = []
        self.result: dict = {}  # laid over the answer of a finished run

    def starts(self) -> list[tuple]:
        return [r for r in self.seen if r[0] == "POST" and r[1].startswith("/v1/queue/")]

    def reply(self, method, path, headers, body):
        self.seen.append((method, path, headers, body))
        if path.startswith("/files/"):
            return self.file_faults.pop(0) if self.file_faults else (200, b"PNG of a boat", {})
        if headers.get("Authorization") != f"Key {KEY}":
            return 401, {"detail": "This key is not known.", "code": "unauthorized", "retryable": False}, {}
        if self.faults:
            return self.faults.pop(0)
        if path.startswith("/v1/requests"):
            return 200, {"data": []}, {}
        if path.startswith("/v1/estimate/"):
            return 200, {"usd": self.usd, **({"held_usd": self.held_usd} if self.held_usd else {})}, {}
        if method == "POST":
            return self.start(headers["Idempotency-Key"], path.rsplit("/", 1)[1], body)
        run = next(r for r in self.runs.values() if r["id"] == path.split("/")[4])
        if path.endswith("/cancel"):
            run["left"] = ["CANCELLED"]
            return 200, {}, {}
        if path.endswith("/status"):
            now = run["left"].pop(0) if len(run["left"]) > 1 else run["left"][0]
            why = {"error": {"code": "provider_error", "message": "The provider gave up."}} if now == "FAILED" else {}
            return 200, {"request_id": run["id"], "status": now, **why}, {}
        file = {"url": f"{self.url}/files/boat.png?signed=1", "file_name": "boat.png", "content_type": "image/png"}
        made = {"images": [file], "cost": {"usd": self.usd, "status": "settled"}}
        made = {"request_id": run["id"], "status": "COMPLETED", "model": run["model"], **made, **self.result}
        return 200, made, {}

    def start(self, key, model, body):
        if key in self.runs:
            run = self.runs[key]
            if run["body"] != body:
                return 422, {"detail": "This key was used with another body.", "code": "invalid_request"}, {}
            return 202, {"request_id": run["id"], "status": run["first"]}, {"Idempotency-Replayed": "true"}
        left = self.plan.pop(0) if self.plan else ["COMPLETED"]
        run = {
            "id": f"req_{len(self.runs) + 1}",
            "model": model,
            "body": body,
            "first": left[0],
            "left": left[1:] or left,
        }
        self.runs[key] = run
        return 202, {"request_id": run["id"], "status": run["first"]}, {}


@pytest.fixture(scope="session")
def server():
    api = FakeApi()
    os.environ["AIRFLOW_CONN_IMAGERA_DEFAULT"] = json.dumps({"conn_type": "imagera", "password": KEY, "host": api.url})
    os.environ["AIRFLOW_CONN_WRONG_KEY"] = json.dumps({"conn_type": "imagera", "password": "no", "host": api.url})
    subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, capture_output=True)
    return api


@pytest.fixture
def api(server):
    server.reset()
    return server
