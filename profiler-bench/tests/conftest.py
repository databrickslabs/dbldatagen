import gc
import os
import shutil
import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from profiler_bench.catalog.real import REAL_CACHE_ENV
from profiler_bench.catalog.store import CACHE_ENV


@pytest.fixture(autouse=True)
def release_databricks_test_state() -> Iterator[None]:
    """Releases per-test Python and Spark state on the long-lived bundle cluster."""
    yield
    if not os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        return
    session = SparkSession.getActiveSession()
    if session is not None:
        for query in session.streams.active:
            query.stop()
        session.streams.resetTerminated()
        session.catalog.clearCache()
        for table in session.catalog.listTables():
            if table.isTemporary:
                session.catalog.dropTempView(table.name)
    gc.collect()


@pytest.fixture
def local_tmp_path() -> Iterator[Path]:
    """Returns a driver-local POSIX path for tests that require seek or file locks."""
    local_disk = Path("/local_disk0")
    path = Path(tempfile.mkdtemp(prefix="profiler-bench-test-", dir=local_disk if local_disk.is_dir() else None))
    try:
        yield path
    finally:
        shutil.rmtree(path, ignore_errors=True)


@pytest.fixture(scope="session", autouse=True)
def catalog_cache(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    """Points the catalog cache at a per-run temporary directory."""
    root = tmp_path_factory.mktemp("catalog")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv(CACHE_ENV, str(root))
        patch.setenv(REAL_CACHE_ENV, str(root / "real"))
        yield root


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Returns the cluster session, with an untuned fallback for local users."""
    session = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    session.conf.set("spark.sql.session.timeZone", "UTC")
    return session


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers", "network: exports real data from a Databricks SQL warehouse (opt in: -m network)"
    )


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        decimal_conversion = pytest.mark.filterwarnings(
            "ignore:The conversion of DecimalType columns is inefficient.*:UserWarning"
        )
        for item in items:
            item.add_marker(decimal_conversion)
    if "network" in (config.getoption("markexpr") or ""):
        return
    skip = pytest.mark.skip(reason="needs a Databricks SQL warehouse; opt in with -m network")
    for item in items:
        if "network" in item.keywords:
            item.add_marker(skip)
