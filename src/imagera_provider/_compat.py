"""The names that moved between Airflow 2.10 and 3.4, from wherever this version keeps them."""

from __future__ import annotations

from typing import Any

from airflow.triggers.base import BaseTrigger, TriggerEvent

try:
    from airflow.sdk import BaseHook
except ImportError:
    from airflow.hooks.base import BaseHook

try:
    from airflow.sdk import BaseOperator, ObjectStoragePath
except ImportError:
    from airflow.io.path import ObjectStoragePath
    from airflow.models import BaseOperator

try:
    from airflow.sdk.bases.sensor import BaseSensorOperator, PokeReturnValue
except ImportError:
    from airflow.sensors.base import BaseSensorOperator, PokeReturnValue

try:
    from airflow.sdk.exceptions import AirflowException, AirflowFailException
except ImportError:
    from airflow.exceptions import AirflowException, AirflowFailException

try:
    from airflow.sdk.configuration import conf
except ImportError:
    from airflow.configuration import conf

__all__ = [
    "AirflowException",
    "AirflowFailException",
    "BaseHook",
    "BaseOperator",
    "BaseSensorOperator",
    "BaseTrigger",
    "ObjectStoragePath",
    "PokeReturnValue",
    "TriggerEvent",
    "connection_in_trigger",
    "deferrable_by_default",
]


def deferrable_by_default() -> bool:
    return conf.getboolean("operators", "default_deferrable", fallback=False)


async def connection_in_trigger(conn_id: str) -> Any:
    """A connection read from the triggerer's event loop, which must not be blocked."""
    if hasattr(BaseHook, "aget_connection"):
        return await BaseHook.aget_connection(conn_id)
    from asgiref.sync import sync_to_async

    return await sync_to_async(BaseHook.get_connection)(conn_id)
