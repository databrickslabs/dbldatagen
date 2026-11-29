"""Run both Spark test suites on the bundle cluster session."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--profiler-wheel", required=True)
    parser.add_argument("--harness-wheel", required=True)
    parser.add_argument("--repo-root", type=Path, required=True)
    args = parser.parse_args(argv)
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--disable-pip-version-check", "--no-deps", "--force-reinstall", args.profiler_wheel, args.harness_wheel],
        check=True,
    )
    environment = dict(os.environ)
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    for package in ("profiler", "profiler-bench"):
        command = [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "tests"]
        print(f"phase=pytest-start package={package} command={' '.join(command)}", flush=True)
        result = subprocess.run(command, cwd=args.repo_root / package, check=False, env=environment)
        if result.returncode:
            return result.returncode
        print(f"phase=pytest-done package={package}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
