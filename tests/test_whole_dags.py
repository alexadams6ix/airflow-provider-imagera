"""Whole DAGs, run by ``airflow dags test`` in a process of its own."""

from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest


@pytest.fixture
def run_dag(api, tmp_path):
    def run(name):
        environment = {**os.environ, "TEST_OUT": str(tmp_path)}
        command = [sys.executable, "-m", "airflow", "dags", "test", name, "2026-01-01"]
        done = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=120)
        result = tmp_path / f"{name}.json"
        assert result.exists(), (done.stdout + done.stderr)[-6000:]
        return json.loads(result.read_text())

    return run


@pytest.mark.parametrize("name", ["in_the_worker", "in_the_triggerer"])
def test_a_dag_waits_for_the_run_and_saves_the_file(run_dag, api, tmp_path, name):
    api.plan = [["IN_QUEUE", "IN_PROGRESS", "IN_PROGRESS", "COMPLETED"]]
    result = run_dag(name)
    assert (result["request_id"], result["model"], result["usd"]) == ("req_1", "z-image", 0.01)
    (file,) = result["files"]
    assert (file["kind"], file["type"]) == ("image", "image/png")
    saved = tmp_path / "pictures" / "req_1-1.png"
    assert file["saved_to"].endswith(str(saved)) and saved.read_bytes() == b"PNG of a boat"
    ((_, _, headers, body),) = api.starts()
    assert body == {"prompt": f"a paper boat, {name}"}
    assert headers["Imagera-Tags"] == f"airflow,dag:{name},task:draw"


def test_one_run_for_each_row(run_dag, api):
    assert len(run_dag("one_for_each")) == 2
    assert sorted(body["prompt"] for *_, body in api.starts()) == ["a blue shoe", "a red shoe"]


def test_a_sensor_takes_over(run_dag, api):
    api.plan = [["IN_QUEUE", "IN_PROGRESS", "COMPLETED"]]
    assert run_dag("start_and_wait_later")["files"][0]["kind"] == "image"
