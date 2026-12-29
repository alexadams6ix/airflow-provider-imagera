"""Imagera's image, video, audio and 3D models for Apache Airflow."""

from __future__ import annotations

from typing import Any

__version__ = "0.1.0"

CONNECTION_FORM = {
    "hidden-fields": ["host", "schema", "login", "port", "extra"],
    "relabeling": {"password": "API key"},
    "placeholders": {"password": "ima_sk_..."},
}


def get_provider_info() -> dict[str, Any]:
    """What Airflow reads through the ``apache_airflow_provider`` entry point."""
    return {
        "package-name": "airflow-provider-imagera",
        "name": "Imagera",
        "description": "Make images, videos, audio and 3D models with the Imagera API.",
        "versions": [__version__],
        "connection-types": [
            {
                "connection-type": "imagera",
                "hook-class-name": "imagera_provider.hook.ImageraHook",
                "hook-name": "Imagera",
                "ui-field-behaviour": CONNECTION_FORM,
            },
        ],
    }
