"""Run both Spark test suites on the bundle cluster session."""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import uuid
import venv
from pathlib import Path

import pytest
from IPython import get_ipython
from pyspark.sql import SparkSession


TASK_ENV_MARKER = "PROFILER_BENCH_TASK_ENV"


def _run_in_task_environment(argv: list[str], *wheels: str) -> int | None:
    if os.environ.get(TASK_ENV_MARKER) == "1":
        return None
    root = Path("/local_disk0/profiler-bench-task-envs")
    root.mkdir(parents=True, exist_ok=True)
    environment = Path(tempfile.mkdtemp(prefix="tests-", dir=root))
    try:
        venv.EnvBuilder(with_pip=True, system_site_packages=True).create(environment)
        python = environment / "bin" / "python"
        subprocess.run(
            [str(python), "-m", "pip", "install", "--no-deps", "--force-reinstall", *wheels],
            check=True,
        )
        child_env = os.environ.copy()
        child_env[TASK_ENV_MARKER] = "1"
        child_env["PYTHONPATH"] = os.pathsep.join(
            entry for entry in child_env.get("PYTHONPATH", "").split(os.pathsep) if "cluster_libraries" not in entry
        )
        return subprocess.run([str(python), str(Path(__file__).resolve()), *argv], env=child_env, check=False).returncode
    finally:
        shutil.rmtree(environment, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    effective_argv = list(sys.argv[1:] if argv is None else argv)
    parser = argparse.ArgumentParser()
    parser.add_argument("--profiler-wheel", required=True)
    parser.add_argument("--harness-wheel", required=True)
    parser.add_argument("--repo-root", type=Path, required=True)
    parser.add_argument("--package", choices=("profiler", "profiler-bench"), required=True)
    parser.add_argument("--pytest-targets", default="tests")
    parser.add_argument("--pytest-filter")
    parser.add_argument("--pytest-ignore")
    args = parser.parse_args(effective_argv)
    child_result = _run_in_task_environment(effective_argv, args.profiler_wheel, args.harness_wheel)
    if child_result is not None:
        return child_result
    from profiler_bench.databricks.task import _verify_task_wheels  # noqa: PLC0415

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


if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise RuntimeError(f"pytest failed with exit code {exit_code}")
    shell = get_ipython()
    dbutils = shell.user_ns.get("dbutils") if shell is not None else None
    if dbutils is not None:
        dbutils.notebook.exit("0")
