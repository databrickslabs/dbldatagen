"""Cluster-side entry point for the benchmark bundle."""

# Imports intentionally follow wheel installation in this directly executed task.
# ruff: noqa: PLC0415, ANN401, PLR0915

from __future__ import annotations

import argparse
import gc
import hashlib
import importlib
import importlib.metadata
import json
import os
import resource
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import pyarrow.parquet as pq


TASK_SITE_ENV = "PROFILER_BENCH_TASK_SITE"


def _sha256(path: str) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _activate_task_environment(*wheels: str) -> Path:
    """Installs wheels into an isolated target while retaining the live Spark process."""
    root = Path("/local_disk0/profiler-bench-task-envs")
    root.mkdir(parents=True, exist_ok=True)
    environment = Path(tempfile.mkdtemp(prefix="task-", dir=root))
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--target", str(environment), "--no-deps", *wheels],
        check=True,
    )
    sys.path.insert(0, str(environment))
    os.environ[TASK_SITE_ENV] = str(environment)
    importlib.invalidate_caches()
    return environment


def _verify_task_wheels(profiler_wheel: str, harness_wheel: str) -> None:
    """Fails if either package resolves outside this task's scoped environment."""
    importlib.invalidate_caches()
    expected = {
        "dbldatagen-profiler": ("dbldatagen_profiler", profiler_wheel),
        "dbldatagen-profiler-bench": ("profiler_bench", harness_wheel),
    }
    environment_text = os.environ.get(TASK_SITE_ENV)
    if not environment_text:
        raise RuntimeError("task package target was not activated")
    environment = Path(environment_text).resolve()
    for distribution_name, (module_name, wheel) in expected.items():
        module = importlib.import_module(module_name)
        module_file = getattr(module, "__file__", None)
        if module_file is None:
            raise RuntimeError(f"{distribution_name} has no module file")
        module_path = Path(module_file).resolve()
        distribution = importlib.metadata.distribution(distribution_name)
        distribution_path = Path(distribution.locate_file("")).resolve()
        direct = json.loads(distribution.read_text("direct_url.json") or "{}")
        installed_from = Path(unquote(urlparse(str(direct.get("url", ""))).path)).name
        if not module_path.is_relative_to(environment) or not distribution_path.is_relative_to(environment):
            raise RuntimeError(
                f"{distribution_name} escaped task environment {environment}: "
                f"module={module_path} distribution={distribution_path}"
            )
        if installed_from != Path(wheel).name:
            raise RuntimeError(f"{distribution_name} came from {installed_from!r}, expected {Path(wheel).name!r}")
        print(
            f"phase=wheel-verified package={distribution_name} module={module_path} "
            f"wheel_sha256={_sha256(wheel)}",
            flush=True,
        )


def _verify_wheel_hashes(
    profiler_wheel: str, profiler_wheel_sha256: str, harness_wheel: str, harness_wheel_sha256: str
) -> None:
    actual = {profiler_wheel: _sha256(profiler_wheel), harness_wheel: _sha256(harness_wheel)}
    expected = {profiler_wheel: profiler_wheel_sha256, harness_wheel: harness_wheel_sha256}
    mismatches = {path: (expected[path], digest) for path, digest in actual.items() if digest != expected[path]}
    if mismatches:
        raise RuntimeError(f"wheel SHA-256 mismatch: {mismatches}")


def speed_order(experiment_id: str) -> list[str]:
    """Returns a stable, balanced A/B order for one experiment."""
    return (
        ["baseline", "candidate"]
        if int(hashlib.sha256(experiment_id.encode()).hexdigest(), 16) % 2 == 0
        else ["candidate", "baseline"]
    )


def _assert_speed_isolated(spark: Any) -> None:
    """Refuses a timing sample while another job run uses this cluster."""
    from databricks.sdk import WorkspaceClient

    cluster_id = str(spark.conf.get("spark.databricks.clusterUsageTags.clusterId"))
    current_run_id = int(spark.conf.get("spark.databricks.job.runId"))
    conflicts: list[int] = []
    for run in WorkspaceClient().jobs.list_runs(active_only=True, expand_tasks=True):
        tasks = run.tasks or []
        task_run_ids = {int(task.run_id) for task in tasks if task.run_id is not None}
        if run.run_id == current_run_id or current_run_id in task_run_ids:
            continue
        task_clusters = {
            task.cluster_instance.cluster_id
            for task in tasks
            if task.cluster_instance is not None and task.cluster_instance.cluster_id is not None
        }
        if cluster_id in task_clusters:
            conflicts.append(int(run.run_id or 0))
    if conflicts:
        raise RuntimeError(f"speed timing requires exclusive cluster use; active conflicting runs={sorted(conflicts)}")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run-build")
    run.add_argument("--role", choices=("baseline", "candidate"), required=True)
    run.add_argument("--experiment-id", required=True)
    run.add_argument("--profiler-wheel", required=True)
    run.add_argument("--profiler-wheel-sha256", required=True)
    run.add_argument("--harness-wheel", required=True)
    run.add_argument("--harness-wheel-sha256", required=True)
    run.add_argument("--proposal-type", required=True)
    run.add_argument("--datasets", default="")
    run.add_argument("--suite", choices=("synthetic", "real", "all"), required=True)
    run.add_argument("--tier", required=True)
    run.add_argument("--seeds", required=True)
    fidelity = sub.add_parser("run-fidelity-cell")
    fidelity.add_argument("--cell", required=True)
    fidelity.add_argument("--experiment-id", required=True)
    fidelity.add_argument("--baseline-profiler-wheel", required=True)
    fidelity.add_argument("--baseline-profiler-wheel-sha256", required=True)
    fidelity.add_argument("--candidate-profiler-wheel", required=True)
    fidelity.add_argument("--candidate-profiler-wheel-sha256", required=True)
    fidelity.add_argument("--harness-wheel", required=True)
    fidelity.add_argument("--harness-wheel-sha256", required=True)
    fidelity.add_argument("--selected-datasets", default="")
    fidelity.add_argument("--suite", choices=("synthetic", "real", "all"), required=True)
    fidelity.add_argument("--tier", required=True)
    fidelity.add_argument("--selected-seeds", required=True)
    evaluate = sub.add_parser("evaluate")
    evaluate.add_argument("--experiment-id", required=True)
    evaluate.add_argument("--profiler-wheel", required=True)
    evaluate.add_argument("--profiler-wheel-sha256", required=True)
    evaluate.add_argument("--harness-wheel", required=True)
    evaluate.add_argument("--harness-wheel-sha256", required=True)
    speed = sub.add_parser("run-speed-position")
    speed.add_argument("--position", choices=("0", "1"), required=True)
    speed.add_argument("--experiment-id", required=True)
    speed.add_argument("--baseline-profiler-wheel", required=True)
    speed.add_argument("--baseline-profiler-wheel-sha256", required=True)
    speed.add_argument("--candidate-profiler-wheel", required=True)
    speed.add_argument("--candidate-profiler-wheel-sha256", required=True)
    speed.add_argument("--harness-wheel", required=True)
    speed.add_argument("--harness-wheel-sha256", required=True)
    speed.add_argument("--proposal-type", required=True)
    speed.add_argument("--datasets", default="")
    speed.add_argument("--suite", choices=("synthetic", "real", "all"), required=True)
    speed.add_argument("--tier", required=True)
    speed.add_argument("--seeds", required=True)
    return parser


def _spark() -> Any:
    from pyspark.sql import SparkSession

    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _clear_session(spark: Any) -> None:
    for query in spark.streams.active:
        query.stop()
    spark.streams.resetTerminated()
    spark.catalog.clearCache()
    for table in spark.catalog.listTables():
        if table.isTemporary:
            spark.catalog.dropTempView(table.name)


def _datasets(suite: str, selected: str) -> list[str]:
    from profiler_bench.catalog import DATASETS, REAL_DATASETS

    available = {
        "synthetic": sorted(DATASETS),
        "real": sorted(REAL_DATASETS),
        "all": sorted([*DATASETS, *REAL_DATASETS]),
    }[suite]
    requested = [item for item in selected.split(",") if item] or available
    unknown = sorted(set(requested) - set(available))
    if unknown:
        raise ValueError(f"datasets outside suite {suite}: {unknown}")
    return requested


def _profile(
    dataset: str,
    tier: str,
    dataset_seed: int,
    spark: Any,
    cache: Path,
    *,
    warmup: bool = True,
    check_real_hash: bool = True,
) -> dict[str, Any]:
    from dbldatagen_profiler.engines.spark.engine import profile_tables
    from dbldatagen_profiler.model import dump_profile, load_profile
    from profiler_bench.catalog import REAL_DATASETS, load
    from profiler_bench.catalog.real import load_part
    from profiler_bench.runner.identity import profile_content_hash

    load_wall = time.perf_counter()
    load_cpu = time.process_time()
    tables = (
        load_part(REAL_DATASETS[dataset], tier, "profiled", spark, cache, check_hash=check_real_hash)
        if dataset in REAL_DATASETS
        else load(dataset, tier, seed=dataset_seed, spark=spark, sample_seed=dataset_seed)
    )
    load_timing = {
        "phase": "data_generation_or_load",
        "execution": "spark",
        "wall_s": time.perf_counter() - load_wall,
        "driver_cpu_s": time.process_time() - load_cpu,
    }
    timings = [load_timing]
    if warmup:
        warmup_wall = time.perf_counter()
        warmup_cpu = time.process_time()
        for frame in tables.values():
            frame.count()
        print(f"phase=warmup dataset={dataset}", flush=True)
        profile_tables(tables)
        timings.append(
            {
                "phase": "profile_warmup",
                "execution": "spark",
                "wall_s": time.perf_counter() - warmup_wall,
                "driver_cpu_s": time.process_time() - warmup_cpu,
            }
        )
        gc.collect()
    cpu_before = time.process_time()
    wall_before = time.perf_counter()
    profile = profile_tables(tables)
    wall_s = time.perf_counter() - wall_before
    cpu_s = time.process_time() - cpu_before
    profile_obj = json.loads(dump_profile(profile))
    load_profile(profile_obj, strict=False)
    peak = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) * 1024
    return {
        "profile": profile_obj,
        "profile_hash": profile_content_hash(profile_obj),
        "wall_s": wall_s,
        "cpu_s": cpu_s,
        "peak_rss_bytes": peak,
        "timings": [
            *timings,
            {"phase": "profile", "execution": "spark", "wall_s": wall_s, "driver_cpu_s": cpu_s},
        ],
    }


def _stage_real(dataset: str, tier: str, spark: Any, cache: Path) -> None:
    """Stages a workspace dataset into the frozen real-data split used by the scorer."""
    from profiler_bench.catalog import REAL_DATASETS
    from profiler_bench.catalog.hashing import table_hash
    from profiler_bench.catalog.real import WAREHOUSE_ENV, _write, instance_dir, materialize_part

    spec = REAL_DATASETS[dataset]
    # Bundle jobs always use the active cluster session; never fall back to SQL export.
    os.environ.pop(WAREHOUSE_ENV, None)
    full = instance_dir(spec, "full", cache)
    if not (full / "meta.json").is_file():
        scratch = Path(tempfile.mkdtemp(prefix="real-export-", dir=cache))
        try:
            tables = {}
            for table in spec.tables:
                print(f"phase=real-read dataset={dataset} table={table.name}", flush=True)
                target = scratch / table.name
                # UC Arrow collection can hang through SocketAuthServer. Spark writes
                # driver-local parquet and pyarrow reads those files without a socket collect.
                spark.table(table.source).write.mode("overwrite").parquet(str(target.resolve()))
                tables[table.name] = pq.read_table(target)
            actual_hashes = {name: table_hash(table) for name, table in tables.items()}
            if actual_hashes != dict(spec.hashes):
                raise ValueError(
                    f"active Spark export hash mismatch for {dataset}: "
                    f"expected={dict(spec.hashes)} actual={actual_hashes}"
                )
            _write(full, tables, spec.manifest("full", tables))
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
    for part in ("profiled", "ceiling", "holdout"):
        print(f"phase=real-split dataset={dataset} part={part} tier={tier}", flush=True)
        materialize_part(spec, tier, part, cache)


def _real_cache_path(dataset: str, tier: str, harness_hash: str) -> Path:
    """Returns a cross-run cache keyed by the frozen source and split policy."""
    from profiler_bench.catalog import REAL_DATASETS
    from profiler_bench.catalog.real import REAL_SUBSET_CAP, REAL_SUBSET_METHOD, SPLIT
    from profiler_bench.databricks.io import REAL_CACHE_ROOT

    spec = REAL_DATASETS[dataset]
    identity = {
        "dataset": dataset,
        "hashes": dict(sorted(spec.hashes.items())),
        "harness_hash": harness_hash,
        "split": SPLIT,
        "tier": tier,
        "subset_cap": REAL_SUBSET_CAP if tier == "s" else None,
        "subset_method": REAL_SUBSET_METHOD if tier == "s" else None,
    }
    digest = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    return REAL_CACHE_ROOT / dataset / f"{tier}-{digest}"


def _shared_profile_root(root: Path, role: str, dataset: str, profiler_wheel_sha256: str) -> Path:
    """Separates reusable profiles by the exact build that produced them."""
    return root / "shared" / role / profiler_wheel_sha256 / dataset


def _run_build(args: argparse.Namespace) -> int:
    import dbldatagen_profiler
    import profiler_bench
    from profiler_bench.databricks.environment import fingerprint
    from profiler_bench.databricks.io import atomic_json, experiment_root
    from profiler_bench.runner.fidelity_run import score_one_seed
    from profiler_bench.runner.identity import identify_harness
    from profiler_bench.runner.policy import DEFAULT_POLICY, effective_speed_samples, load_policy
    from profiler_bench.runner.scorer import try_real_scorer

    spark = _spark()
    environment = fingerprint(spark)
    policy = load_policy(DEFAULT_POLICY)
    policy.pop("spark", None)
    policy["fidelity_tier"] = args.tier
    seeds = [int(seed) for seed in args.seeds.split(",") if seed != ""]
    policy["fidelity_seeds"] = len(seeds)
    datasets = _datasets(args.suite, args.datasets)
    from profiler_bench.catalog import REAL_DATASETS

    synthetic_datasets = [dataset for dataset in datasets if dataset not in REAL_DATASETS]
    real_datasets = [dataset for dataset in datasets if dataset in REAL_DATASETS]
    root = experiment_root(args.experiment_id)
    samples = root / "samples"
    cache = root / "cache"
    cache.mkdir(parents=True, exist_ok=True)
    os.environ["PROFILER_BENCH_CACHE"] = str(cache)
    harness = identify_harness(policy=policy)
    scorer = try_real_scorer(
        cache_dir=cache,
        harness_hash=harness.harness_hash,
        metrics_config_hash=harness.metrics_config_hash,
        real_root=cache,
    )
    if scorer is None:
        raise RuntimeError("real scorer is unavailable")
    speed_n = int(effective_speed_samples(policy, args.proposal_type).get(args.tier, 0))
    records: list[dict[str, Any]] = []
    started = time.time()
    _assert_speed_isolated(spark)
    for dataset in datasets:
        print(f"phase=dataset-start role={args.role} dataset={dataset}", flush=True)
        if dataset in REAL_DATASETS:
            _stage_real(dataset, args.tier, spark, cache)
        representative = None
        for sample_index in range(speed_n):
            measured = _profile(dataset, args.tier, int(policy.get("dataset_seed", 0)), spark, cache)
            representative = measured["profile"]
            order = speed_order(args.experiment_id)
            record = {
                "kind": "speed",
                "role": args.role,
                "dataset": dataset,
                "tier": args.tier,
                "sample_index": sample_index,
                "order": order,
                "ok": True,
                **measured,
            }
            atomic_json(samples / f"speed-{args.role}-{dataset}-{args.tier}-{sample_index}.json", record)
            records.append(record)
            print(f"phase=speed-done role={args.role} dataset={dataset} sample={sample_index}", flush=True)
        if representative is None:
            raise RuntimeError(f"tier {args.tier} has no speed sample for {dataset}")
        for seed in seeds:
            record = score_one_seed(
                role=args.role,
                dataset=dataset,
                tier=args.tier,
                seed=seed,
                profile=representative,
                scorer=scorer,
                dataset_seed=int(policy.get("dataset_seed", 0)),
            )
            record["environment"] = environment
            atomic_json(samples / f"fidelity-{args.role}-{dataset}-{args.tier}-seed-{seed}.json", record)
            records.append(record)
            print(f"phase=fidelity-done role={args.role} dataset={dataset} seed={seed} ok={record['ok']}", flush=True)
    role_meta = {
        "role": args.role,
        "elapsed_s": time.time() - started,
        "environment": environment,
        "profiler": {
            "wheel": args.profiler_wheel,
            "wheel_sha256": _sha256(args.profiler_wheel),
            "module_file": str(Path(dbldatagen_profiler.__file__).resolve()),
        },
        "harness": {
            "wheel": args.harness_wheel,
            "wheel_sha256": _sha256(args.harness_wheel),
            "module_file": str(Path(profiler_bench.__file__).resolve()),
            **harness.to_dict(),
        },
        "record_count": len(records),
    }
    atomic_json(root / f"{args.role}.json", role_meta)
    if args.role == "baseline":
        atomic_json(root / "proposal.json", {"type": args.proposal_type, "targets": synthetic_datasets})
        atomic_json(
            root / "run.json",
            {
                "experiment_id": args.experiment_id,
                "control": False,
                "suite": args.suite,
                "datasets": synthetic_datasets,
                "real_datasets": real_datasets,
                "real_speed_tiers": [args.tier] if real_datasets else [],
                "fidelity_tier": args.tier,
                "speed_tiers": [args.tier],
                "speed_samples_effective": {args.tier: speed_n},
                "policy": policy,
                "proposal_type": args.proposal_type,
                "environment": environment,
                "baseline": role_meta["profiler"],
                "harness": role_meta["harness"],
                "not_measured": policy.get("not_measured", []),
                "cluster_spec": {
                    "spark_version": "18.x-scala2.13",
                    "node_type_id": "Standard_E16ds_v5",
                    "worker_count": int(spark.conf.get("spark.databricks.clusterUsageTags.clusterWorkers", "2")),
                    "spark.sql.shuffle.partitions": spark.conf.get("spark.sql.shuffle.partitions"),
                },
            },
        )
    else:
        atomic_json(root / "candidate.json", role_meta)
    baseline_path = root / "baseline.json"
    candidate_path = root / "candidate.json"
    if baseline_path.is_file() and candidate_path.is_file():
        run_path = root / "run.json"
        run = json.loads(run_path.read_text())
        candidate_meta = json.loads(candidate_path.read_text())
        run["candidate"] = candidate_meta["profiler"]
        run["control"] = run["baseline"]["wheel_sha256"] == candidate_meta["profiler"]["wheel_sha256"]
        run["speed_order"] = speed_order(args.experiment_id)
        atomic_json(run_path, run)
    return 0


def _run_fidelity_cell(args: argparse.Namespace) -> int:
    from profiler_bench.catalog import DATASETS, REAL_DATASETS
    from profiler_bench.databricks.environment import fingerprint
    from profiler_bench.databricks.io import atomic_json, experiment_root
    from profiler_bench.runner.fidelity_run import score_one_seed
    from profiler_bench.runner.identity import identify_harness
    from profiler_bench.runner.locking import directory_lock
    from profiler_bench.runner.policy import DEFAULT_POLICY, load_policy
    from profiler_bench.runner.scorer import try_real_scorer

    args.role, args.dataset, seed_text = args.cell.split("|", 2)
    args.seed = int(seed_text)
    if args.role not in {"baseline", "candidate"}:
        raise ValueError(f"unknown fidelity role: {args.role}")
    spark = _spark()
    policy = load_policy(DEFAULT_POLICY)
    policy.pop("spark", None)
    policy["fidelity_tier"] = args.tier
    seeds = [int(seed) for seed in args.selected_seeds.split(",") if seed]
    policy["fidelity_seeds"] = len(seeds)
    dataset = args.dataset
    available = {
        "synthetic": set(DATASETS),
        "real": set(REAL_DATASETS),
        "all": {*DATASETS, *REAL_DATASETS},
    }[args.suite]
    selected = {item for item in args.selected_datasets.split(",") if item}
    if dataset not in available or (selected and dataset not in selected) or args.seed not in seeds:
        print(f"phase=dataset-skip role={args.role} dataset={dataset} suite={args.suite}", flush=True)
        return 0
    root = experiment_root(args.experiment_id)
    cache = root / "cache" / args.role
    harness = identify_harness(policy=policy)
    real_cache = (
        _real_cache_path(dataset, args.tier, harness.harness_hash)
        if dataset in REAL_DATASETS
        else root / "cache" / "real"
    )
    cache.mkdir(parents=True, exist_ok=True)
    real_cache.mkdir(parents=True, exist_ok=True)
    os.environ["PROFILER_BENCH_CACHE"] = str(cache)
    scorer = try_real_scorer(
        cache_dir=root / "cache",
        harness_hash=harness.harness_hash,
        metrics_config_hash=harness.metrics_config_hash,
        real_root=real_cache,
        real_check_hash=False,
    )
    if scorer is None:
        raise RuntimeError("real scorer is unavailable")
    print(f"phase=dataset-start role={args.role} dataset={dataset} seed={args.seed}", flush=True)
    if dataset in REAL_DATASETS:
        staged_path = real_cache / "READY.json"
        with directory_lock(real_cache.with_name(real_cache.name + ".lock")):
            if not staged_path.is_file():
                _stage_real(dataset, args.tier, spark, real_cache)
                atomic_json(
                    staged_path,
                    {"dataset": dataset, "tier": args.tier, "source": "active_spark", "cache": str(real_cache)},
                )
    profiler_wheel = args.baseline_profiler_wheel if args.role == "baseline" else args.candidate_profiler_wheel
    shared = _shared_profile_root(root, args.role, dataset, _sha256(profiler_wheel))
    profile_path = shared / "profile.json"
    lock_path = shared / "profile.lock"
    shared.mkdir(parents=True, exist_ok=True)
    wait_wall = time.perf_counter()
    wait_cpu = time.process_time()
    with directory_lock(lock_path):
        wait_timing = {
            "phase": "shared_profile_lock_wait",
            "execution": "driver_io",
            "wall_s": time.perf_counter() - wait_wall,
            "driver_cpu_s": time.process_time() - wait_cpu,
        }
        if profile_path.is_file():
            measured = {
                "profile": json.loads(profile_path.read_text()),
                "timings": [
                    wait_timing,
                    {
                        "phase": "shared_profile_cache_hit",
                        "execution": "driver_io",
                        "wall_s": 0.0,
                        "driver_cpu_s": 0.0,
                    },
                ],
            }
        else:
            measured = _profile(
                dataset,
                args.tier,
                int(policy.get("dataset_seed", 0)),
                spark,
                real_cache if dataset in REAL_DATASETS else cache,
                warmup=False,
                check_real_hash=False,
            )
            atomic_json(profile_path, measured["profile"])
            measured["timings"].insert(0, wait_timing)
    record = score_one_seed(
        role=args.role,
        dataset=dataset,
        tier=args.tier,
        seed=args.seed,
        profile=measured["profile"],
        scorer=scorer,
        dataset_seed=int(policy.get("dataset_seed", 0)),
    )
    record["environment"] = fingerprint(spark)
    record["timings"] = [*measured["timings"], *record.get("timings", [])]
    sample_path = root / "samples" / f"fidelity-{args.role}-{dataset}-{args.tier}-seed-{args.seed}.json"
    write_wall = time.perf_counter()
    write_cpu = time.process_time()
    atomic_json(sample_path, record)
    record["timings"].append(
        {
            "phase": "result_write",
            "execution": "driver_io",
            "wall_s": time.perf_counter() - write_wall,
            "driver_cpu_s": time.process_time() - write_cpu,
        }
    )
    atomic_json(sample_path, record)
    print(f"phase=fidelity-done role={args.role} dataset={dataset} seed={args.seed} ok={record['ok']}", flush=True)
    return 0


def _evaluate(args: argparse.Namespace) -> int:
    from profiler_bench.catalog import REAL_DATASETS
    from profiler_bench.databricks.io import atomic_json, experiment_root
    from profiler_bench.evaluate.evaluate import evaluate_experiment

    root = experiment_root(args.experiment_id)
    run_path = root / "run.json"
    proposal_path = root / "proposal.json"
    run = json.loads(run_path.read_text())
    datasets = [str(dataset) for dataset in run.get("datasets", [])]
    real = [dataset for dataset in datasets if dataset in REAL_DATASETS]
    if real:
        run["datasets"] = [dataset for dataset in datasets if dataset not in REAL_DATASETS]
        run["real_datasets"] = sorted({*run.get("real_datasets", []), *real})
        run["real_speed_tiers"] = run.get("real_speed_tiers") or list(run.get("speed_tiers", []))
        atomic_json(run_path, run)
        proposal = json.loads(proposal_path.read_text())
        proposal["targets"] = [target for target in proposal.get("targets", []) if target not in REAL_DATASETS]
        atomic_json(proposal_path, proposal)
    print(f"phase=evaluate-start experiment={args.experiment_id}", flush=True)
    evaluate_experiment(root)
    print(f"phase=evaluate-done experiment={args.experiment_id}", flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    effective_argv = list(sys.argv[1:] if argv is None else argv)
    args = _parser().parse_args(effective_argv)
    if args.command == "run-fidelity-cell":
        args.role, _, _ = args.cell.split("|", 2)
    elif args.command == "run-speed-position":
        args.role = speed_order(args.experiment_id)[int(args.position)]
    profiler_wheel = (
        args.profiler_wheel
        if args.command not in {"run-fidelity-cell", "run-speed-position"}
        else (args.baseline_profiler_wheel if args.role == "baseline" else args.candidate_profiler_wheel)
    )
    profiler_wheel_sha256 = (
        args.profiler_wheel_sha256
        if args.command not in {"run-fidelity-cell", "run-speed-position"}
        else (
            args.baseline_profiler_wheel_sha256
            if args.role == "baseline"
            else args.candidate_profiler_wheel_sha256
        )
    )
    args.profiler_wheel = profiler_wheel
    task_environment = None
    if not os.environ.get(TASK_SITE_ENV):
        task_environment = _activate_task_environment(profiler_wheel, args.harness_wheel)
    _verify_wheel_hashes(profiler_wheel, profiler_wheel_sha256, args.harness_wheel, args.harness_wheel_sha256)
    _verify_task_wheels(profiler_wheel, args.harness_wheel)
    spark = _spark()
    from profiler_bench.databricks.environment import configure_session

    configure_session(spark)
    _clear_session(spark)
    try:
        if args.command in {"run-build", "run-speed-position"}:
            return _run_build(args)
        if args.command == "run-fidelity-cell":
            return _run_fidelity_cell(args)
        return _evaluate(args)
    finally:
        _clear_session(spark)
        if task_environment is not None:
            shutil.rmtree(task_environment, ignore_errors=True)


if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise RuntimeError(f"bundle task failed with exit code {exit_code}")
