"""Run both Spark test suites on the bundle cluster session."""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import uuid
from pathlib import Path

import pytest
from IPython import get_ipython
from pyspark.sql import SparkSession


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--profiler-wheel", required=True)
    parser.add_argument("--harness-wheel", required=True)
    parser.add_argument("--repo-root", type=Path, required=True)
    parser.add_argument("--package", choices=("profiler", "profiler-bench"), required=True)
    args = parser.parse_args(argv)
    os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
    sys.dont_write_bytecode = True
    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    for query in spark.streams.active:
        query.stop()
    spark.streams.resetTerminated()
    spark.catalog.clearCache()
    for table in spark.catalog.listTables():
        if table.isTemporary:
            spark.catalog.dropTempView(table.name)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    os.chdir(args.repo_root / args.package)
    base_temp = Path("/Volumes/gh_workspace_001/profiler_bench/runs/_pytest") / f"{args.package}-{uuid.uuid4().hex}"
    base_temp.parent.mkdir(parents=True, exist_ok=True)
    print(f"phase=pytest-start package={args.package}", flush=True)
    try:
        result = int(pytest.main(["-p", "no:cacheprovider", "--basetemp", str(base_temp), "tests"]))
        print(f"phase=pytest-done package={args.package} result={result}", flush=True)
        return result
    finally:
        for query in spark.streams.active:
            query.stop()
        spark.streams.resetTerminated()
        spark.catalog.clearCache()
        for table in spark.catalog.listTables():
            if table.isTemporary:
                spark.catalog.dropTempView(table.name)
        shutil.rmtree(base_temp, ignore_errors=True)


if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise RuntimeError(f"pytest failed with exit code {exit_code}")
    shell = get_ipython()
    dbutils = shell.user_ns.get("dbutils") if shell is not None else None
    if dbutils is not None:
        dbutils.notebook.exit("0")
