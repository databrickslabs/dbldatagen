"""Local bundle launcher: build, upload, deploy, run, poll, and download."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import re
import subprocess
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, cast


CLI = "/opt/homebrew/bin/databricks"
PROFILE = "gh-workspace-001"
TARGET = "gh-workspace-001"
VOLUME_ROOT = "/Volumes/gh_workspace_001/profiler_bench"
TERMINAL = {"TERMINATED", "SKIPPED", "INTERNAL_ERROR", "BLOCKED"}


def _environment() -> dict[str, str]:
    env = dict(os.environ)
    env.pop("DATABRICKS_WORKSPACE_ID", None)
    return env


def _run(command: list[str], *, cwd: Path | None = None, output: bool = False) -> dict[str, Any] | None:
    completed = subprocess.run(command, cwd=cwd, env=_environment(), check=True, capture_output=output, text=True)
    return cast(dict[str, Any], json.loads(completed.stdout)) if output else None


def build_wheels(worktree: Path, destination: Path) -> dict[str, Path]:
    """Builds profiler and harness wheels with the caller's pinned uv."""
    destination.mkdir(parents=True, exist_ok=True)
    built: dict[str, Path] = {}
    for role, package in (("profiler", "profiler"), ("harness", "profiler-bench")):
        out = destination / role
        out.mkdir()
        _run(["uv", "build", "--wheel", "--out-dir", str(out), str(worktree / package)])
        wheels = list(out.glob("*.whl"))
        if len(wheels) != 1:
            raise RuntimeError(f"expected one {role} wheel, got {wheels}")
        built[role] = wheels[0]
    return built


def _upload(local: Path, remote: str) -> str:
    parent = remote.rsplit("/", 1)[0]
    _run([CLI, "fs", "mkdir", f"dbfs:{parent}", "--profile", PROFILE])
    _run([CLI, "fs", "cp", str(local), f"dbfs:{remote}", "--overwrite", "--profile", PROFILE])
    return remote


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def ensure_new_experiment(experiment_id: str) -> None:
    """Refuses to mix a new run with artifacts already stored under this identity."""
    completed = subprocess.run(
        [CLI, "fs", "ls", f"dbfs:{VOLUME_ROOT}/runs/{experiment_id}", "--profile", PROFILE],
        env=_environment(),
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode == 0:
        raise FileExistsError(f"experiment already exists: {experiment_id}")


def deploy(bundle_root: Path, variables: dict[str, str]) -> None:
    flags = [flag for name, value in variables.items() for flag in ("--var", f"{name}={value}")]
    _run([CLI, "bundle", "validate", "-t", TARGET, "--profile", PROFILE, *flags], cwd=bundle_root)
    _run([CLI, "bundle", "deploy", "-t", TARGET, "--profile", PROFILE, *flags], cwd=bundle_root)


def start(bundle_root: Path, job: str, parameters: dict[str, str]) -> int:
    stream = io.StringIO()
    csv.writer(stream, lineterminator="").writerow(f"{name}={value}" for name, value in parameters.items())
    pairs = stream.getvalue()
    completed = subprocess.run(
        [CLI, "bundle", "run", "-t", TARGET, "--profile", PROFILE, job, "--no-wait", "--params", pairs],
        cwd=bundle_root, env=_environment(), check=True, capture_output=True, text=True,
    )
    output = completed.stdout + completed.stderr
    url_match = re.search(r"Run URL:\s*(https?://\S+)", output)
    match = re.search(r"/runs?/(\d+)", output)
    if match is None:
        raise RuntimeError(f"bundle run did not report a run id: {output}")
    run_id = int(match.group(1))
    print(output.strip(), flush=True)
    if url_match is not None:
        print(f"run_url={url_match.group(1)}", flush=True)
    return run_id


def poll(run_id: int, timeout_s: float) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    transient_since: float | None = None
    while time.monotonic() < deadline:
        try:
            payload = _run([CLI, "jobs", "get-run", str(run_id), "--profile", PROFILE, "--output", "json"], output=True)
            assert payload is not None
            transient_since = None
        except subprocess.CalledProcessError:
            transient_since = transient_since or time.monotonic()
            if time.monotonic() - transient_since > 120:
                raise
            time.sleep(15)
            continue
        state = payload.get("state") or {}
        print(f"run_id={run_id} lifecycle={state.get('life_cycle_state')} result={state.get('result_state')}", flush=True)
        if state.get("life_cycle_state") in TERMINAL:
            if state.get("result_state") != "SUCCESS":
                raise RuntimeError(f"Databricks run {run_id} failed: {state}")
            return payload
        time.sleep(15)
    _run([CLI, "jobs", "cancel-run", str(run_id), "--profile", PROFILE])
    raise TimeoutError(f"Databricks run {run_id} exceeded {timeout_s}s and was cancelled")


def download(experiment_id: str, destination: Path) -> None:
    destination.mkdir(parents=True, exist_ok=True)
    _run([CLI, "fs", "cp", f"dbfs:{VOLUME_ROOT}/runs/{experiment_id}", str(destination), "--recursive", "--overwrite", "--profile", PROFILE])


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="profiler-bench-databricks")
    parser.add_argument("job", choices=("benchmark", "tests"))
    parser.add_argument("--baseline-worktree", type=Path, default=Path.cwd())
    parser.add_argument("--candidate-worktree", type=Path, default=Path.cwd())
    parser.add_argument("--experiment-id", default=None)
    parser.add_argument("--proposal-type", default="accuracy")
    parser.add_argument("--datasets", default="")
    parser.add_argument("--suite", choices=("synthetic", "real", "all"), default="synthetic")
    parser.add_argument("--tier", default="xs")
    parser.add_argument("--seeds", default="0")
    parser.add_argument("--timeout", type=float, default=10800)
    parser.add_argument("--output", type=Path, default=Path("databricks-results"))
    return parser.parse_args()


def main() -> int:
    args = _arguments()
    args.experiment_id = args.experiment_id or f"smoke-{time.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    if args.job == "benchmark":
        ensure_new_experiment(args.experiment_id)
    bundle_root = Path(__file__).resolve().parents[3]
    with tempfile.TemporaryDirectory(prefix="profiler-bench-wheels-") as temporary:
        temporary_path = Path(temporary)
        baseline = build_wheels(args.baseline_worktree.resolve(), temporary_path / "baseline")
        candidate = build_wheels(args.candidate_worktree.resolve(), temporary_path / "candidate")
        remote_root = f"{VOLUME_ROOT}/wheels/{args.experiment_id}"
        baseline_profiler = _upload(baseline["profiler"], f"{remote_root}/baseline/{baseline['profiler'].name}")
        candidate_profiler = _upload(candidate["profiler"], f"{remote_root}/candidate/{candidate['profiler'].name}")
        harness = _upload(baseline["harness"], f"{remote_root}/harness/{baseline['harness'].name}")
        baseline_sha = _sha256(baseline["profiler"])
        candidate_sha = _sha256(candidate["profiler"])
        harness_sha = _sha256(baseline["harness"])
        deploy(
            bundle_root,
            {
                "baseline_profiler_wheel": baseline_profiler,
                "candidate_profiler_wheel": candidate_profiler,
                "harness_wheel": harness,
                "baseline_profiler_wheel_sha256": baseline_sha,
                "candidate_profiler_wheel_sha256": candidate_sha,
                "harness_wheel_sha256": harness_sha,
            },
        )
        parameters = (
            {
                "profiler_wheel": candidate_profiler,
                "profiler_wheel_sha256": candidate_sha,
                "harness_wheel": harness,
                "harness_wheel_sha256": harness_sha,
            }
            if args.job == "tests"
            else {
                "experiment_id": args.experiment_id,
                "baseline_profiler_wheel": baseline_profiler,
                "candidate_profiler_wheel": candidate_profiler,
                "harness_wheel": harness,
                "baseline_profiler_wheel_sha256": baseline_sha,
                "candidate_profiler_wheel_sha256": candidate_sha,
                "harness_wheel_sha256": harness_sha,
                "proposal_type": args.proposal_type,
                "datasets": args.datasets,
                "suite": args.suite,
                "tier": args.tier,
                "seeds": args.seeds,
            }
        )
        run_id = start(bundle_root, args.job, parameters)
        poll(run_id, args.timeout)
        if args.job == "benchmark":
            download(args.experiment_id, args.output / args.experiment_id)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
