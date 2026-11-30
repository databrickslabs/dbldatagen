"""Run both Spark test suites on the bundle cluster session."""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

import pytest
from IPython import get_ipython
from pyspark.sql import SparkSession


TASK_SITE_ENV = "PROFILER_BENCH_TASK_SITE"


def _activate_task_environment(*wheels: str) -> Path:
    root = Path("/local_disk0/profiler-bench-task-envs")
    root.mkdir(parents=True, exist_ok=True)
    environment = Path(tempfile.mkdtemp(prefix="tests-", dir=root))
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--target", str(environment), "--no-deps", *wheels],
        check=True,
    )
    sys.path.insert(0, str(environment))
    os.environ[TASK_SITE_ENV] = str(environment)
    return environment


def main(argv: list[str] | None = None) -> int:
    effective_argv = list(sys.argv[1:] if argv is None else argv)
    parser = argparse.ArgumentParser()
    parser.add_argument("--profiler-wheel", required=True)
    parser.add_argument("--profiler-wheel-sha256", required=True)
    parser.add_argument("--harness-wheel", required=True)
    parser.add_argument("--harness-wheel-sha256", required=True)
    parser.add_argument("--repo-root", type=Path, required=True)
    parser.add_argument("--package", choices=("profiler", "profiler-bench"), required=True)
    parser.add_argument("--pytest-targets", default="tests")
    parser.add_argument("--pytest-filter")
    parser.add_argument("--pytest-ignore")
    args = parser.parse_args(effective_argv)
    task_environment = _activate_task_environment(args.profiler_wheel, args.harness_wheel)
    from profiler_bench.databricks.task import _verify_task_wheels, _verify_wheel_hashes  # noqa: PLC0415

    _verify_wheel_hashes(
        args.profiler_wheel, args.profiler_wheel_sha256, args.harness_wheel, args.harness_wheel_sha256
    )
    _verify_task_wheels(args.profiler_wheel, args.harness_wheel)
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
        junit_path = base_temp.parent / f"{base_temp.name}.xml"
        pytest_args = [
            "-p",
            "no:cacheprovider",
            "-vv",
            "-rf",
            "--durations=20",
            f"--junitxml={junit_path}",
            "--basetemp",
            str(base_temp),
        ]
        if args.package == "profiler-bench":
            pytest_args.extend(
                [
                    "-o",
                    "filterwarnings="
                    "error\n"
                    "ignore::ImportWarning\n"
                    "ignore:module 'sre_parse' is deprecated:DeprecationWarning\n"
                    r"ignore:the load_module\(\) method is deprecated.*:DeprecationWarning",
                ]
            )
        targets = [target for target in args.pytest_targets.split("|") if target]
        if args.pytest_filter:
            pytest_args.extend(["-k", args.pytest_filter])
        if args.pytest_ignore:
            pytest_args.append(f"--ignore={args.pytest_ignore}")
        result = int(pytest.main([*pytest_args, *targets]))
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
        shutil.rmtree(task_environment, ignore_errors=True)


if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise RuntimeError(f"pytest failed with exit code {exit_code}")
    shell = get_ipython()
    dbutils = shell.user_ns.get("dbutils") if shell is not None else None
    if dbutils is not None:
        dbutils.notebook.exit("0")
