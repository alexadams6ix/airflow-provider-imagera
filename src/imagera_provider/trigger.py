"""ImageraRunTrigger: waits for a run in the triggerer, so that no worker is kept busy."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import quote

import httpx

from imagera_provider._compat import BaseTrigger, TriggerEvent, connection_in_trigger
from imagera_provider.hook import FINISHED, ImageraRefused, client_options, problem_of

_MOST_FAULTS = 10


class ImageraRunTrigger(BaseTrigger):
    def __init__(self, request_id: str, imagera_conn_id: str, poll_interval: float) -> None:
        super().__init__()
        self.request_id = request_id
        self.imagera_conn_id = imagera_conn_id
        self.poll_interval = poll_interval

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return "imagera_provider.trigger.ImageraRunTrigger", {
            "request_id": self.request_id,
            "imagera_conn_id": self.imagera_conn_id,
            "poll_interval": self.poll_interval,
        }

    async def run(self) -> AsyncIterator[TriggerEvent]:
        try:
            error, refused = await self._ended()
        except ImageraRefused as refusal:
            error, refused = str(refusal), True
        except Exception as fault:
            error, refused = f"{type(fault).__name__}: {fault}", False
        yield TriggerEvent({"request_id": self.request_id, "error": error, "refused": refused})

    async def on_kill(self) -> None:
        """Airflow 3.4 and newer call this when somebody ends or clears the waiting task."""
        async with httpx.AsyncClient(**client_options(await connection_in_trigger(self.imagera_conn_id))) as client:
            await client.put(f"/v1/queue/requests/{quote(self.request_id, safe='')}/cancel")

    async def _ended(self) -> tuple[str | None, bool]:
        """None when the run has ended, or why it can no longer be followed, and whether a retry is useless."""
        faults = 0
        async with httpx.AsyncClient(**client_options(await connection_in_trigger(self.imagera_conn_id))) as client:
            while True:
                pause = self.poll_interval
                try:
                    reply = await client.get(f"/v1/queue/requests/{quote(self.request_id, safe='')}/status")
                    if reply.is_success:
                        faults = 0
                        if reply.json()["status"] in FINISHED:
                            return None, False
                    else:
                        problem = problem_of(reply)
                        faults += reply.status_code != 429  # many tasks looking at once are no fault
                        if not problem.again or faults >= _MOST_FAULTS:
                            return problem.text, not problem.again
                        pause = max(pause, problem.pause)
                except (httpx.TransportError, ValueError, KeyError) as error:
                    faults += 1
                    if faults >= _MOST_FAULTS:
                        return f"No answer from the Imagera API: {type(error).__name__}: {error}", False
                await asyncio.sleep(pause)
