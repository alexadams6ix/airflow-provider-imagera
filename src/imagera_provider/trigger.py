"""ImageraRunTrigger: waits for a run in the triggerer, so that no worker is kept busy."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import quote

import httpx

from imagera_provider._compat import BaseTrigger, TriggerEvent, connection_in_trigger
from imagera_provider.hook import FINISHED, client_options, problem_of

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
            yield TriggerEvent({"request_id": self.request_id, "error": await self._ended()})
        except Exception as error:
            yield TriggerEvent({"request_id": self.request_id, "error": f"{type(error).__name__}: {error}"})

    async def _ended(self) -> str | None:
        """None when the run has ended, or why it can no longer be followed."""
        faults = 0
        async with httpx.AsyncClient(**client_options(await connection_in_trigger(self.imagera_conn_id))) as client:
            while True:
                pause = self.poll_interval
                try:
                    reply = await client.get(f"/v1/queue/requests/{quote(self.request_id, safe='')}/status")
                    if reply.is_success:
                        faults = 0
                        if reply.json()["status"] in FINISHED:
                            return None
                    else:
                        problem = problem_of(reply)
                        faults += 1
                        if not problem.again or faults >= _MOST_FAULTS:
                            return problem.text
                        pause = max(pause, problem.pause)
                except httpx.TransportError as error:
                    faults += 1
                    if faults >= _MOST_FAULTS:
                        return f"No answer from the Imagera API: {error}"
                await asyncio.sleep(pause)
