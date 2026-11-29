"""In-process speed sampling on the active Spark session."""

# Role-specific profiler imports must happen after sys.path is switched.
# ruff: noqa: ANN401, PLC0415

from __future__ import annotations

import gc
import json
import resource
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from profiler_bench.runner.identity import BuildIdentity, profile_content_hash
from profiler_bench.runner.policy import DEFAULT_POLICY


def rotate_order(sample_index: int, case_index: int = 0) -> tuple[str, str]:
    return ("baseline", "candidate") if (sample_index + case_index) % 2 == 0 else ("candidate", "baseline")


def run_speed_samples(
    *, baseline: BuildIdentity, candidate: BuildIdentity, datasets: Sequence[str], tiers: Sequence[str],
    policy: dict[str, Any], samples_dir: Path, dataset_seed: int = 0, cache_dir: Path | None = None,
    speed_n: Mapping[str, int] | None = None,
    cached_baseline: Mapping[tuple[str, str], Sequence[dict[str, Any]]] | None = None,
    **_unused: Any,
) -> list[dict[str, Any]]:
    """Runs warmup and timed samples serially on the active Spark session."""
    counts = speed_n if speed_n is not None else policy.get("speed_samples", {})
    cached = cached_baseline or {}
    builds = {"baseline": baseline, "candidate": candidate}
    records: list[dict[str, Any]] = []
    case_index = 0
    for dataset in datasets:
        for tier in tiers:
            reused = cached.get((dataset, tier))
            for sample_index in range(int(counts[tier])):
                order = rotate_order(sample_index, case_index)
                for role in order:
                    if role == "baseline" and reused is not None:
                        record = dict(reused[sample_index])
                    else:
                        record = _one_sample(
                            build=builds[role], role=role, dataset=dataset, tier=tier,
                            sample_index=sample_index, order=order, policy=policy,
                            samples_dir=samples_dir, dataset_seed=dataset_seed, cache_dir=cache_dir,
                        )
                    _write_record(samples_dir, record)
                    records.append(record)
            case_index += 1
    return records


def _one_sample(
    *, build: BuildIdentity, role: str, dataset: str, tier: str, sample_index: int,
    order: tuple[str, str], policy: dict[str, Any], samples_dir: Path,
    dataset_seed: int, cache_dir: Path | None, **_unused: Any,
) -> dict[str, Any]:
    payload = _profile_once(build, dataset, tier, dataset_seed, policy, cache_dir)
    record = {
        "kind": "speed", "role": role, "dataset": dataset, "tier": tier,
        "sample_index": sample_index, "order": list(order), "build_commit": build.commit,
        "build_profiler_src_hash": build.profiler_src_hash, "policy_file": str(DEFAULT_POLICY.name), **payload,
    }
    _write_record(samples_dir, record)
    return record


def _profile_once(
    build: BuildIdentity, dataset: str, tier: str, dataset_seed: int, policy: dict[str, Any], cache_dir: Path | None
) -> dict[str, Any]:
    from pyspark.sql import SparkSession

    _prepare_profiler_import(Path(build.worktree))
    from dbldatagen_profiler.engines.spark.engine import profile_tables
    from dbldatagen_profiler.model import dump_profile, load_profile
    from profiler_bench.catalog import REAL_DATASETS, load
    from profiler_bench.catalog.real import load_part

    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    if dataset in REAL_DATASETS:
        tables = load_part(REAL_DATASETS[dataset], tier, "profiled", spark, cache_dir)
    else:
        tables = load(dataset, tier, seed=dataset_seed, spark=spark, sample_seed=dataset_seed)
    for frame in tables.values():
        frame.count()
    profile_tables(tables)
    gc.collect()
    cpu_before, wall_before = time.process_time(), time.perf_counter()
    profile = profile_tables(tables)
    wall_s, cpu_s = time.perf_counter() - wall_before, time.process_time() - cpu_before
    profile_obj = json.loads(dump_profile(profile))
    load_profile(profile_obj, strict=False)
    peak = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    return {
        "ok": True, "wall_s": wall_s, "cpu_s": cpu_s,
        "peak_rss_bytes": peak if sys.platform == "darwin" else peak * 1024,
        "jvm_rss_bytes": None, "profile": profile_obj, "profile_hash": profile_content_hash(profile_obj),
        "profiler_module_file": str(sys.modules["dbldatagen_profiler"].__file__),
        "not_measured": policy.get("not_measured", []),
    }


def _prepare_profiler_import(worktree: Path) -> None:
    profiler_src = str(worktree / "profiler" / "src")
    if not Path(profiler_src).is_dir():
        raise FileNotFoundError(f"missing profiler/src under {worktree}")
    for name in list(sys.modules):
        if name == "dbldatagen_profiler" or name.startswith("dbldatagen_profiler."):
            del sys.modules[name]
    sys.path = [profiler_src, *[path for path in sys.path if path != profiler_src]]


def _write_record(samples_dir: Path, record: dict[str, Any]) -> None:
    samples_dir.mkdir(parents=True, exist_ok=True)
    out = samples_dir / f"speed-{record['role']}-{record['dataset']}-{record['tier']}-{record['sample_index']}.json"
    out.write_text(json.dumps(record, sort_keys=True, default=str))


def check_profile_determinism(records: Sequence[dict[str, Any]]) -> dict[str, Any]:
    groups: dict[tuple[str, str, str], set[str]] = {}
    for record in records:
        if record.get("kind") == "speed" and record.get("ok") and record.get("profile_hash"):
            key = (str(record["role"]), str(record["dataset"]), str(record["tier"]))
            groups.setdefault(key, set()).add(str(record["profile_hash"]))
    flags = {f"{r}/{d}/{t}": sorted(h) for (r, d, t), h in groups.items() if len(h) > 1}
    return {"deterministic": not flags, "divergent": flags}
