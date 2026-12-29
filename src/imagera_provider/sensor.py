"""ImageraRunSensor: waits for a run that was started elsewhere."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from imagera_provider._compat import BaseSensorOperator, PokeReturnValue
from imagera_provider.hook import FINISHED, ImageraHook

if TYPE_CHECKING:
    from airflow.utils.context import Context


class ImageraRunSensor(BaseSensorOperator):
    """Waits until a run has ended and returns its files. It leaves the worker between two looks.

    :param request_id: The run, for example ``start.output["request_id"]`` of an ``ImageraRunOperator`` with
        ``wait_for_completion=False``.
    :param imagera_conn_id: The connection with the API key.
    """

    template_fields: Sequence[str] = ("request_id",)
    ui_color = "#ffe3d3"

    def __init__(self, *, request_id: str, imagera_conn_id: str = ImageraHook.default_conn_name, **kwargs: Any) -> None:
        super().__init__(**{"mode": "reschedule", "poke_interval": 30, **kwargs})
        self.request_id = request_id
        self.imagera_conn_id = imagera_conn_id

    def poke(self, context: Context) -> PokeReturnValue:
        hook = ImageraHook(self.imagera_conn_id)
        if hook.status(self.request_id)["status"] not in FINISHED:
            return PokeReturnValue(is_done=False)
        return PokeReturnValue(is_done=True, xcom_value=hook.result(self.request_id))
