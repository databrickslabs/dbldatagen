"""Parquet materialization, logical content hashing, and loading of catalog datasets."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession

from profiler_bench.catalog.datasets import DATASETS
from profiler_bench.catalog.hashing import table_hash
from profiler_bench.catalog.manifest import Manifest
from profiler_bench.catalog.registry import DEFAULT_TIER, Dataset, generate


CACHE_ENV = "PROFILER_BENCH_CACHE"
DEFAULT_CACHE = Path(__file__).resolve().parents[3] / ".cache" / "catalog"
MANIFEST_FILE = "manifest.json"
META_FILE = "meta.json"


@dataclass(frozen=True)
class Materialized:
    """A dataset instance written to the cache.

    Attributes:
        path: Directory holding one parquet directory per table, the manifest, and the metadata.
        content_hash: SHA-256 over both seeds, the logical table hashes, and the manifest.
        table_hashes: Logical hash of each table (see `profiler_bench.catalog.hashing`).
        manifest: Ground-truth manifest; it depends only on the structure seed and the tier.
        structure_seed: Seed of the generating parameters and vocabularies.
        sample_seed: Seed of the rows.
    """

    path: Path
    content_hash: str
    table_hashes: dict[str, str]
    manifest: Manifest
    structure_seed: int
    sample_seed: int

    def table_path(self, table: str) -> Path:
        """Returns the parquet directory of `table`; it holds `Table.files` part files."""
        return self.path / f"{table}.parquet"

    def read_table(self, table: str) -> pa.Table:
        """Returns `table` as one Arrow table, its part files concatenated in storage order."""
        return pq.read_table(self.table_path(table), partitioning=None)


def cache_dir() -> Path:
    """Returns the cache root: `$PROFILER_BENCH_CACHE`, or `profiler-bench/.cache/catalog`."""
    return Path(os.environ.get(CACHE_ENV, DEFAULT_CACHE))


def spark_fs_path(path: Path | str) -> str:
    """Returns a local-file URI so Databricks Spark does not resolve the path in DBFS."""
    resolved = Path(path).resolve()
    if resolved.is_relative_to("/Volumes"):
        return str(resolved)
    return resolved.as_uri()


def get(name: str) -> Dataset:
    """Returns the catalog entry called `name`.

    Raises:
        KeyError: If no dataset has that name.
    """
    if name not in DATASETS:
        raise KeyError(f"unknown dataset {name!r}; expected one of {sorted(DATASETS)}")
    return DATASETS[name]


def instance_dir(name: str, tier: str, seed: int, root: Path | None = None, sample_seed: int | None = None) -> Path:
    """Returns the cache directory of one dataset instance, keyed by both seeds and the generator fingerprint."""
    sample = seed if sample_seed is None else sample_seed
    return (root or cache_dir()) / name / tier / f"seed-{seed}" / f"sample-{sample}" / get(name).fingerprint(tier)


def materialize(
    name: str,
    tier: str = DEFAULT_TIER,
    seed: int = 0,
    root: Path | None = None,
    check_hash: bool = True,
    sample_seed: int | None = None,
) -> Materialized:
    """Writes a dataset instance to the cache unless it is already there, and returns it.

    A cached instance is regenerated when its manifest or metadata cannot be read, when its content hash
    no longer matches the recorded table hashes and manifest, or (with `check_hash`) when its parquet
    files no longer match the recorded table hashes.

    Args:
        name: Dataset name.
        tier: Scale tier name.
        seed: Structure seed (generating parameters and vocabularies); also the sample seed when
            `sample_seed` is None.
        root: Cache root; defaults to `cache_dir()`.
        check_hash: Whether to recompute the logical hashes of a cached instance before using it.
            Turning this off saves a full read of the data, which matters at the `m` tier.
        sample_seed: Seed of the rows; defaults to `seed`.
    """
    sample = seed if sample_seed is None else sample_seed
    target = instance_dir(name, tier, seed, root, sample)
    if (target / META_FILE).exists():
        if is_intact(target, check_hash):
            return read_instance(target)
        shutil.rmtree(target)
    tables, truth = generate(get(name), tier, seed, sample)
    target.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(dir=target.parent, prefix=".tmp-"))
    try:
        write_instance(staging, tables, truth, sample)
        staging.rename(target)
    except OSError:
        shutil.rmtree(staging, ignore_errors=True)
        if not (target / META_FILE).exists():
            raise
    return read_instance(target)


def is_intact(path: Path, check_files: bool) -> bool:
    """Returns whether a cached instance reads back with its content hash and, with `check_files`, its table hashes."""
    try:
        cached = read_instance(path)
    except (OSError, ValueError, KeyError):
        return False
    seeds = (cached.structure_seed, cached.sample_seed)
    if content_hash(cached.table_hashes, path / MANIFEST_FILE, *seeds) != cached.content_hash:
        return False
    return not check_files or file_hashes(cached) == cached.table_hashes


def file_hashes(instance: Materialized) -> dict[str, str]:
    """Returns the logical hash of each table as read back from its parquet files."""
    return {t.name: table_hash(instance.read_table(t.name)) for t in instance.manifest.tables}


def write_instance(
    path: Path,
    tables: dict[str, pa.Table],
    truth: Manifest,
    sample_seed: int,
    extra_meta: dict[str, object] | None = None,
) -> None:
    """Writes `tables` as `Table.files` parquet parts each, with the manifest and the hash metadata, under `path`."""
    for spec in truth.tables:
        table, directory = tables[spec.name], path / f"{spec.name}.parquet"
        directory.mkdir()
        bounds = np.linspace(0, table.num_rows, spec.files + 1).astype(int)
        for part, (start, stop) in enumerate(pairwise(bounds)):
            pq.write_table(
                table.slice(start, stop - start),
                directory / f"part-{part:05d}.parquet",
                compression="zstd",
                coerce_timestamps="us",
                allow_truncated_timestamps=False,
            )
    (path / MANIFEST_FILE).write_text(truth.model_dump_json(indent=2) + "\n", encoding="utf-8")
    hashes = {name: table_hash(tables[name]) for name in sorted(tables)}
    seeds = {"structure_seed": truth.structure_seed, "sample_seed": sample_seed}
    meta = {"content_hash": content_hash(hashes, path / MANIFEST_FILE, *seeds.values()), **seeds, "tables": hashes}
    if extra_meta:
        meta.update(extra_meta)
    (path / META_FILE).write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    written = file_hashes(read_instance(path))
    if written != hashes:
        raise RuntimeError(f"logical hashes changed on write: {sorted(t for t in hashes if hashes[t] != written[t])}")


def read_instance(path: Path) -> Materialized:
    """Returns the cached instance at `path`."""
    meta = json.loads((path / META_FILE).read_text(encoding="utf-8"))
    truth = Manifest.model_validate_json((path / MANIFEST_FILE).read_text(encoding="utf-8"))
    return Materialized(
        path, meta["content_hash"], meta["tables"], truth, int(meta["structure_seed"]), int(meta["sample_seed"])
    )


def content_hash(table_hashes: dict[str, str], manifest_path: Path, structure_seed: int, sample_seed: int) -> str:
    """Returns the SHA-256 over both seeds, the sorted logical table hashes, and the manifest file."""
    digest = hashlib.sha256()
    digest.update(f"structure_seed={structure_seed}\nsample_seed={sample_seed}\n".encode())
    for table_name in sorted(table_hashes):
        digest.update(f"{table_name}={table_hashes[table_name]}\n".encode())
    digest.update(manifest_path.read_bytes())
    return digest.hexdigest()


def load(
    name: str,
    tier: str = DEFAULT_TIER,
    seed: int = 0,
    spark: SparkSession | None = None,
    check_hash: bool = True,
    sample_seed: int | None = None,
) -> dict[str, DataFrame]:
    """Returns the tables of a dataset instance as Spark DataFrames, materializing it first if needed.

    Args:
        name: Dataset name.
        tier: Scale tier name.
        seed: Structure seed (generating parameters and vocabularies); also the sample seed when
            `sample_seed` is None.
        spark: Spark session; defaults to the active session.
        check_hash: Whether to verify the cached files against their logical hashes, regenerating on
            mismatch; pass False to skip the full read at the `m` tier.
        sample_seed: Seed of the rows; defaults to `seed`. Instances with the same structure seed and
            different sample seeds are independent samples from the same distribution.

    Raises:
        RuntimeError: If no session is given and none is active.
    """
    session = spark or SparkSession.getActiveSession()
    if session is None:
        raise RuntimeError("load needs a SparkSession")
    instance = materialize(name, tier, seed, check_hash=check_hash, sample_seed=sample_seed)
    return {
        t.name: session.read.option("datetimeRebaseMode", "CORRECTED").parquet(
            spark_fs_path(instance.table_path(t.name))
        )
        for t in instance.manifest.tables
    }
