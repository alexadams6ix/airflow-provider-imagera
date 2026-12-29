"""ImageraRunOperator: runs one model."""

from __future__ import annotations

import re
import shutil
import tempfile
from collections.abc import Sequence
from datetime import timedelta
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import httpx

from imagera_provider._compat import BaseOperator, ObjectStoragePath, deferrable_by_default
from imagera_provider.hook import FINISHED, HOLD_SECONDS, ImageraError, ImageraHook, ImageraRefused
from imagera_provider.trigger import ImageraRunTrigger

if TYPE_CHECKING:
    from airflow.utils.context import Context


class ImageraRunOperator(BaseOperator):
    """Runs an Imagera model and returns links to the files it made.

    A retried or cleared task finds the run it started before, for 24 hours, and is not charged twice. Only a failed or
    cancelled run is started anew, and those cost nothing.

    :param model: The model's id, for example ``z-image``. List: https://platform.imagera.ai/models
    :param input: The model's inputs, for example ``{"prompt": "a paper boat"}``.
    :param max_usd: The most this run may cost. The price is asked first. Above the limit the task fails, and nothing is
        started.
    :param save_to: A folder for the files, on the worker or in object storage: ``/data/pictures``,
        ``s3://aws_default@bucket/pictures``. Each file's place is then in ``saved_to``.
    :param wait_for_completion: False returns at once with ``request_id`` and ``status``, for an ``ImageraRunSensor``.
    :param deferrable: Wait in the triggerer and free the worker.
    :param poll_interval: Seconds between two looks at the run.
    :param run_timeout: How long to wait for the run.
    :param imagera_conn_id: The connection with the API key.
    """

    template_fields: Sequence[str] = ("model", "input", "max_usd", "save_to")
    template_fields_renderers = {"input": "json"}
    ui_color = "#ffe3d3"

    def __init__(
        self,
        *,
        model: str,
        input: dict[str, Any],
        max_usd: float | str | None = None,
        save_to: str | None = None,
        wait_for_completion: bool = True,
        deferrable: bool | None = None,
        poll_interval: float = 10,
        run_timeout: timedelta = timedelta(hours=1),
        imagera_conn_id: str = ImageraHook.default_conn_name,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.model = model
        self.input = input
        self.max_usd = max_usd
        self._limited = max_usd is not None  # a template can still turn into nothing
        self.save_to = save_to
        self.wait_for_completion = wait_for_completion
        self.deferrable = deferrable_by_default() if deferrable is None else deferrable
        self.poll_interval = poll_interval
        self.run_timeout = run_timeout
        self.imagera_conn_id = imagera_conn_id
        self._request_id: str | None = None

    def execute(self, context: Context) -> dict[str, Any]:
        hook = ImageraHook(self.imagera_conn_id)
        ti = context["ti"]
        if self._limited:
            self._check_price(hook, self._limit(), again=getattr(ti, "try_number", 1) > 1)
        run = hook.start(
            self.model,
            self.input,
            same_as=f"{ti.dag_id}|{ti.run_id}|{ti.task_id}|{ti.map_index}",
            tags=("airflow", f"dag:{ti.dag_id}", f"task:{ti.task_id}"),
            # Held open only where this worker would wait anyway.
            hold_seconds=HOLD_SECONDS if self.wait_for_completion and not self.deferrable else 0,
        )
        self._request_id = run["request_id"]
        ti.xcom_push(key="request_id", value=run["request_id"])  # so that ``task.output["request_id"]`` works
        self.log.info("Run %s of %s: %s", run["request_id"], self.model, run["status"])
        if not self.wait_for_completion:
            return run
        if run["status"] not in FINISHED:
            if self.deferrable:
                self.defer(
                    trigger=ImageraRunTrigger(run["request_id"], self.imagera_conn_id, self.poll_interval),
                    method_name="execute_complete",
                    timeout=self.run_timeout,
                )
            hook.wait(run["request_id"], timeout=self.run_timeout.total_seconds(), poll_interval=self.poll_interval)
        return self._finish(hook, run["request_id"])

    def execute_complete(self, context: Context, event: dict[str, Any]) -> dict[str, Any]:
        """Goes on here when the trigger has seen the run end."""
        if event.get("error"):
            raise (ImageraRefused if event.get("refused") else ImageraError)(event["error"])
        return self._finish(ImageraHook(self.imagera_conn_id), event["request_id"])

    def on_kill(self) -> None:
        if self._request_id:
            ImageraHook(self.imagera_conn_id).cancel(self._request_id)

    def _limit(self) -> float:
        try:
            return float(self.max_usd)
        except (TypeError, ValueError):
            raise ImageraRefused(f"max_usd is {self.max_usd!r}, not a number. Nothing was started.") from None

    def _check_price(self, hook: ImageraHook, limit: float, *, again: bool) -> None:
        price = hook.price(self.model, self.input)
        if price.most <= limit:
            return
        backup = f", up to ${price.most:.4f} if a backup server has to finish it" if price.most > price.usd else ""
        # The price can rise between two tries, and Airflow forgets what an earlier one has noted.
        earlier = " If an earlier try has paid for this run, a higher max_usd finds it, for 24 hours." if again else ""
        raise ImageraRefused(
            f"This run of {self.model} costs ${price.usd:.4f}{backup}. max_usd is ${limit:.4f}. Nothing was started."
            + earlier
        )

    def _finish(self, hook: ImageraHook, request_id: str) -> dict[str, Any]:
        result = hook.result(request_id)
        self.log.info("Made %s file(s) for $%s", len(result["files"]), result["usd"])
        if self.save_to:
            for number, file in enumerate(result["files"], 1):
                file["saved_to"] = _save(file, self.save_to, f"{request_id}-{number}")
        return result


def _save(file: dict[str, Any], folder: str, name: str) -> str:
    """Copies one file. The name comes from the run, so a second try writes over the first."""
    target = ObjectStoragePath(folder)
    target.mkdir(parents=True, exist_ok=True)
    target = target / (re.sub(r"[^A-Za-z0-9_-]+", "-", name) + _ending(file))
    fault = ""
    # First to the worker as a whole, so that a line that drops leaves no half file in the folder.
    with tempfile.TemporaryFile() as copy:
        try:
            with httpx.stream("GET", file["url"], follow_redirects=True, timeout=120) as reply:
                reply.raise_for_status()
                for part in reply.iter_bytes():
                    copy.write(part)
        except httpx.HTTPStatusError as error:
            fault = f"HTTP {error.response.status_code}"
        except httpx.HTTPError as error:
            fault = type(error).__name__
        if fault:  # not in the words of httpx: they hold the link, and whoever has the link has the file
            raise ImageraError(f"The run is done, but {file['file_name'] or 'its file'} could not be copied: {fault}")
        copy.seek(0)
        with target.open("wb") as out:
            shutil.copyfileobj(copy, out, 1024 * 1024)
    return str(target)


def _ending(file: dict[str, Any]) -> str:
    for name in (urlsplit(file["url"]).path, file["file_name"] or ""):
        if re.fullmatch(r"\.[A-Za-z0-9]{1,9}", ending := PurePosixPath(name).suffix):
            return ending
    return ""
