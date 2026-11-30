"""Minimal bundle shim that dispatches into the immutable harness wheel."""

# Imports from the harness wheel intentionally follow task-scoped activation.
# ruff: noqa: PLC0415

from __future__ import annotations

import argparse
import hashlib
import importlib
import os
import subprocess
import sys
import tempfile
from pathlib import Path


TASK_SITE_ENV = "PROFILER_BENCH_TASK_SITE"


def _sha256(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _argument(argv: list[str], name: str) -> str:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument(name, required=True)
    known, _ = parser.parse_known_args(argv)
    return str(getattr(known, name.removeprefix("--").replace("-", "_")))


def _profiler_wheel(argv: list[str]) -> tuple[str, str]:
    command = argv[0] if argv else ""
    if command == "run-fidelity-cell":
        role = _argument(argv, "--cell").split("|", 1)[0]
        prefix = "baseline" if role == "baseline" else "candidate"
        return _argument(argv, f"--{prefix}-profiler-wheel"), _argument(
            argv, f"--{prefix}-profiler-wheel-sha256"
        )
    if command == "run-speed-position":
        experiment_id = _argument(argv, "--experiment-id")
        position = int(_argument(argv, "--position"))
        from profiler_bench.databricks.task import speed_order  # imported after activation in main

        role = speed_order(experiment_id)[position]
        return _argument(argv, f"--{role}-profiler-wheel"), _argument(argv, f"--{role}-profiler-wheel-sha256")
    return _argument(argv, "--profiler-wheel"), _argument(argv, "--profiler-wheel-sha256")


def _activate(wheels: list[str]) -> Path:
    root = Path("/local_disk0/profiler-bench-task-envs")
    root.mkdir(parents=True, exist_ok=True)
    environment = Path(tempfile.mkdtemp(prefix="task-", dir=root))
    subprocess.run([sys.executable, "-m", "pip", "install", "--target", str(environment), "--no-deps", *wheels], check=True)
    sys.path.insert(0, str(environment))
    os.environ[TASK_SITE_ENV] = str(environment)
    importlib.invalidate_caches()
    return environment


def main(argv: list[str] | None = None) -> int:
    effective = list(sys.argv[1:] if argv is None else argv)
    harness_wheel = _argument(effective, "--harness-wheel")
    harness_sha = _argument(effective, "--harness-wheel-sha256")
    # Speed role resolution lives in the wheel. Install the harness first, then resolve
    # and install the selected profiler into the same task-scoped target.
    environment = _activate([harness_wheel])
    if _sha256(harness_wheel) != harness_sha:
        raise RuntimeError("harness wheel SHA-256 does not match the submitted job identity")
    profiler_wheel, profiler_sha = _profiler_wheel(effective)
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--target", str(environment), "--no-deps", profiler_wheel], check=True
    )
    if _sha256(profiler_wheel) != profiler_sha:
        raise RuntimeError("profiler wheel SHA-256 does not match the submitted job identity")
    wheel_shim = importlib.import_module("profiler_bench.databricks.bundle_entry")
    if _sha256(__file__) != _sha256(str(wheel_shim.__file__)):
        raise RuntimeError("bundle shim differs from the immutable harness wheel")
    from profiler_bench.databricks.task import main as task_main

    return task_main(effective)


if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise RuntimeError(f"bundle task failed with exit code {exit_code}")
