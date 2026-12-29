"""One picture per product, and a short clip. Needs a connection ``imagera_default`` with an API key."""

from __future__ import annotations

from datetime import datetime, timezone

try:
    from airflow.sdk import dag, task
except ImportError:
    from airflow.decorators import dag, task

from imagera_provider.operator import ImageraRunOperator


@dag(schedule=None, start_date=datetime(2027, 1, 1, tzinfo=timezone.utc), catchup=False, tags=["imagera"])
def example_imagera():
    @task
    def products() -> list[dict[str, str]]:
        # Yours would come from a database or a shop.
        names = ["a red canvas shoe", "a green enamel mug"]
        return [{"prompt": f"{name} on a linen table, soft morning light", "aspect_ratio": "1:1"} for name in names]

    pictures = ImageraRunOperator.partial(task_id="pictures", model="z-image", max_usd=0.05, retries=2).expand(
        input=products()
    )

    clip = ImageraRunOperator(
        task_id="clip",
        model="seedance-2-0-mini",
        input={"prompt": "A slow dolly shot along a shelf of enamel mugs", "duration": "5", "resolution": "720p"},
        max_usd=1.5,
        deferrable=True,
        retries=2,
    )

    @task
    def report(pictures, clip) -> None:
        for run in [*pictures, clip]:
            for file in run["files"]:
                print(file["kind"], file["url"], run["usd"])

    report(pictures.output, clip.output)


example_imagera()
