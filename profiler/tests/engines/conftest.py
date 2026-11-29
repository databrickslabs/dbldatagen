"""Spark fixtures for engine tests."""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession


def pytest_configure(config: pytest.Config) -> None:
    """Registers the Spark marker."""
    config.addinivalue_line("markers", "spark: requires a local Spark session")


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Provides the active cluster session, or an untuned local fallback."""
    session = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    session.conf.set("spark.sql.session.timeZone", "UTC")
    yield session
