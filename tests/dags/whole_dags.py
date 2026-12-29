"""The DAGs that test_whole_dags.py runs. Each one writes what arrived through XCom into a file."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone

try:
    from airflow.sdk import DAG, task
except ImportError:
    from airflow.decorators import task
    from airflow.models import DAG

from imagera_provider.operator import ImageraRunOperator
from imagera_provider.sensor import ImageraRunSensor

BOAT = {"prompt": "a paper boat"}
OUT = os.environ.get("TEST_OUT", "/tmp")


@task
def keep(name: str, value) -> None:
    with open(f"{OUT}/{name}.json", "w") as out:
        json.dump(value if isinstance(value, dict) else list(value), out)


def new_dag(name: str) -> DAG:
    return DAG(name, start_date=datetime(2026, 1, 1, tzinfo=timezone.utc), schedule=None)


for name, deferrable in (("in_the_worker", False), ("in_the_triggerer", True)):
    with new_dag(name) as dag:
        made = ImageraRunOperator(
            task_id="draw",
            model="z-image",
            input={"prompt": "a paper boat, {{ dag.dag_id }}"},
            max_usd="{{ 0.05 }}",
            save_to=f"{OUT}/pictures",
            deferrable=deferrable,
            poll_interval=0.1,
        )
        keep(name, made.output)
    globals()[name] = dag

with new_dag("one_for_each") as one_for_each:
    rows = [{"prompt": "a red shoe"}, {"prompt": "a blue shoe"}]
    many = ImageraRunOperator.partial(task_id="draw", model="z-image").expand(input=rows)
    keep("one_for_each", many.output)

with new_dag("start_and_wait_later") as start_and_wait_later:
    start = ImageraRunOperator(task_id="start", model="z-image", input=BOAT, wait_for_completion=False)
    done = ImageraRunSensor(
        task_id="done", request_id=start.output["request_id"], mode="poke", poke_interval=0.1, timeout=20
    )
    keep("start_and_wait_later", done.output)
