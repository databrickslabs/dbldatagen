"""Stable environment identity recorded with Databricks benchmark results."""

# Spark is duck-typed so this module remains importable in non-Spark unit tests.
# ruff: noqa: ANN401

from __future__ import annotations

import platform
from importlib.metadata import PackageNotFoundError, version
from typing import Any


PACKAGES = ("pyspark", "numpy", "pandas", "scikit-learn", "pyarrow")
SESSION_CONF = {
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.ansi.enabled": "true",
    "spark.sql.execution.arrow.pyspark.enabled": "true",
}


def configure_session(spark: Any) -> dict[str, str]:
    """Applies and returns the result-affecting SQL session settings."""
    for key, value in SESSION_CONF.items():
        spark.conf.set(key, value)
    return {key: str(spark.conf.get(key)) for key in SESSION_CONF}


def fingerprint(spark: Any) -> dict[str, Any]:
    """Returns package, runtime, and Spark identity reported by the cluster."""
    packages = {}
    for package in PACKAGES:
        try:
            packages[package] = version(package)
        except PackageNotFoundError:
            packages[package] = "missing"
    return {
        "backend": "databricks",
        "python": platform.python_version(),
        "spark": str(spark.version),
        "session_conf": configure_session(spark),
        **packages,
    }

