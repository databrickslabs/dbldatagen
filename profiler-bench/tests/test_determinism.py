import hashlib
import inspect
import itertools
import json
import os
import struct
import subprocess
import sys
from decimal import Decimal
from importlib.metadata import version
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import SparkSession

from profiler_bench.catalog import DATASETS, gen, generate, manifest, materialize, registry
from profiler_bench.catalog.gen import rng_factory
from profiler_bench.catalog.hashing import little_endian, table_hash
from profiler_bench.catalog.store import content_hash


@pytest.mark.parametrize("name", sorted(DATASETS))
def test_same_seed_gives_identical_content_hash(name: str, tmp_path: Path) -> None:
    first = materialize(name, "xs", 7, tmp_path / "a")
    second = materialize(name, "xs", 7, tmp_path / "b")
    assert first.content_hash == second.content_hash
    assert first.table_hashes == second.table_hashes
    assert first.manifest == second.manifest


@pytest.mark.parametrize("name", sorted(DATASETS))
def test_different_seeds_give_different_data(name: str) -> None:
    first, _ = generate(DATASETS[name], "xs", 0)
    second, _ = generate(DATASETS[name], "xs", 1)
    assert any(table_hash(first[t]) != table_hash(second[t]) for t in first if first[t].num_rows)


_HASHES = """
import json, sys
from profiler_bench.catalog import DATASETS, materialize
print(json.dumps({n: materialize(n, sys.argv[1], 0).table_hashes for n in DATASETS}))
"""


def _hashes_in_subprocess(tier: str, cache: Path, hash_seed: str) -> dict[str, dict[str, str]]:
    env = {**os.environ, "PYTHONHASHSEED": hash_seed, "PROFILER_BENCH_CACHE": str(cache)}
    out = subprocess.run([sys.executable, "-c", _HASHES, tier], env=env, check=True, capture_output=True, text=True)
    result: dict[str, dict[str, str]] = json.loads(out.stdout)
    return result


def test_logical_hash_is_independent_of_process_and_spark_layout(spark: SparkSession, tmp_path: Path) -> None:
    first = _hashes_in_subprocess("xs", tmp_path / "a", "0")
    second = _hashes_in_subprocess("xs", tmp_path / "b", "4242")
    assert first == second
    settings = {
        "spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS",
        "spark.sql.parquet.datetimeRebaseModeInWrite": "CORRECTED",
    }
    previous = {key: spark.conf.get(key, None) for key in settings}
    for key, value in settings.items():
        spark.conf.set(key, value)
    layouts = itertools.cycle([(7, "gzip"), (1, "snappy"), (3, "uncompressed")])
    try:
        for name in DATASETS:
            instance = materialize(name, "xs", 0, tmp_path / "a")
            for table, (partitions, codec) in zip(instance.manifest.tables, layouts, strict=False):
                # Spark does not preserve every extreme-value representation in the edge-case table.
                if name == "edge":
                    continue
                out = tmp_path / "spark" / name / table.name
                source = spark.read.parquet(str(instance.table_path(table.name)))
                source.repartition(partitions).write.option("compression", codec).parquet(str(out))
                assert table_hash(pq.read_table(out, partitioning=None)) == first[name][table.name], (name, table.name)
    finally:
        for key, old in previous.items():
            if old is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, old)


def test_tiers_s_and_m_write_multiple_files(tmp_path: Path) -> None:
    instance = materialize("numeric", "s", 0, tmp_path)
    parts = sorted(instance.table_path("measurements").glob("*.parquet"))
    assert len(parts) == instance.manifest.table("measurements").files == registry.TIER_FILES["s"] > 1
    assert table_hash(instance.read_table("measurements")) == instance.table_hashes["measurements"]


def test_cached_instance_is_regenerated_when_its_files_change(tmp_path: Path) -> None:
    first = materialize("numeric", "xs", 0, tmp_path)
    (part,) = first.table_path("measurements").glob("*.parquet")
    table = pq.read_table(part, partitioning=None)
    pq.write_table(table.slice(1), part)
    assert materialize("numeric", "xs", 0, tmp_path, check_hash=False).table_hashes == first.table_hashes
    assert pq.read_table(part, partitioning=None).num_rows == table.num_rows - 1
    second = materialize("numeric", "xs", 0, tmp_path)
    assert second.content_hash == first.content_hash
    assert second.read_table("measurements").num_rows == table.num_rows


def test_materialize_reuses_the_cached_instance(tmp_path: Path) -> None:
    first = materialize("numeric", "xs", 0, tmp_path)
    (part,) = first.table_path("measurements").glob("*.parquet")
    mtime = part.stat().st_mtime_ns
    second = materialize("numeric", "xs", 0, tmp_path)
    assert second.path == first.path
    assert part.stat().st_mtime_ns == mtime


def test_cache_path_includes_the_generator_fingerprint(tmp_path: Path) -> None:
    instance = materialize("temporal", "xs", 0, tmp_path)
    assert instance.path == tmp_path / "temporal" / "xs" / "seed-0" / "sample-0" / DATASETS["temporal"].fingerprint()


def test_fingerprint_includes_library_versions(monkeypatch: pytest.MonkeyPatch) -> None:
    before = DATASETS["numeric"].fingerprint()
    monkeypatch.setattr(registry, "version", lambda package: "0.0.0" if package == "pyarrow" else "1")
    assert DATASETS["numeric"].fingerprint() != before
    assert set(registry.FINGERPRINT_PACKAGES) == {"numpy", "pandas", "pyarrow", "pyspark"}


def test_xs_s_m_fingerprints_match_base_commit() -> None:
    """Adding tier `r` must not invalidate existing xs/s/m catalog and baseline caches."""
    base = registry._registry_fingerprint_bytes()
    assert hashlib.sha256(base).hexdigest() == "b070e80bec8f69541dc44363984bd1b7f5de44dde82874a321d9841ed79082da"

    def expected(dataset: registry.Dataset) -> str:
        digest = hashlib.sha256()
        for source in [inspect.getsourcefile(dataset.build), gen.__file__, manifest.__file__]:
            digest.update(Path(str(source)).read_bytes())
        digest.update(base)
        for package in registry.FINGERPRINT_PACKAGES:
            digest.update(f"{package}=={version(package)}\n".encode())
        return digest.hexdigest()[:16]

    for dataset in DATASETS.values():
        want = expected(dataset)
        for tier in ("xs", "s", "m"):
            assert dataset.fingerprint(tier) == want
        assert dataset.fingerprint("r") != want


def test_streams_are_independent_of_request_order() -> None:
    rng = rng_factory(0, "d")
    a_first = rng("a").random(3)
    rng("b").random(3)
    assert (rng("a").random(3) == a_first).all()
    assert not (rng("b").random(3) == a_first).all()


@pytest.mark.parametrize("check_hash", [True, False])
def test_edited_manifest_is_detected_and_regenerated(tmp_path: Path, check_hash: bool) -> None:
    first = materialize("numeric", "xs", 0, tmp_path)
    manifest_path = first.path / "manifest.json"
    original = manifest_path.read_text(encoding="utf-8")
    edited = json.loads(original)
    edited["tables"][0]["columns"][1]["null_rate"] = 0.5
    manifest_path.write_text(json.dumps(edited, indent=2) + "\n", encoding="utf-8")
    second = materialize("numeric", "xs", 0, tmp_path, check_hash=check_hash)
    assert manifest_path.read_text(encoding="utf-8") == original
    assert second.manifest == first.manifest
    assert second.content_hash == first.content_hash


def test_unreadable_manifest_is_regenerated(tmp_path: Path) -> None:
    first = materialize("numeric", "xs", 0, tmp_path)
    (first.path / "manifest.json").write_text("{not json", encoding="utf-8")
    assert materialize("numeric", "xs", 0, tmp_path).manifest == first.manifest


@pytest.mark.parametrize(("dtype", "code"), [("i2", "h"), ("i4", "i"), ("i8", "q"), ("f4", "f"), ("f8", "d")])
def test_hash_bytes_are_little_endian_regardless_of_input_order(dtype: str, code: str) -> None:
    values = np.array([1, -2, 3, 1000], dtype=f"<{dtype}")
    big = values.astype(f">{dtype}")
    expected = struct.pack(f"<{len(values)}{code}", *values.tolist())
    assert little_endian(big) == little_endian(values) == expected


GOLDEN_TABLE_HASH = "b7cd735307c96ab60d4fd136d636ee4e6231bb947140a8425d08183aae0cf4bb"


def _golden_table() -> pa.Table:
    return pa.table(
        {
            "i": pa.array([3, None, -(2**40)], pa.int64()),
            "f": pa.array([1.5, float("nan"), None], pa.float32()),
            "d": pa.array([Decimal("1.25"), None, Decimal("-3.00")], pa.decimal128(10, 2)),
            "s": pa.array(["a", None, "ccc"]),
            "t": pa.array([0, 1_000_000, None], pa.int64()).cast(pa.timestamp("us", tz="UTC")),
            "l": pa.array([[1, 2], None, []], pa.list_(pa.int32())),
        }
    )


def test_table_hash_is_pinned_across_hosts() -> None:
    assert table_hash(_golden_table()) == GOLDEN_TABLE_HASH


@pytest.mark.parametrize("name", sorted(DATASETS))
def test_manifest_depends_only_on_the_structure_seed(name: str) -> None:
    first_rows, first = generate(DATASETS[name], "xs", 0, sample_seed=1)
    second_rows, second = generate(DATASETS[name], "xs", 0, sample_seed=2)
    assert first == second
    assert first.model_dump_json() == second.model_dump_json()
    assert all(table_hash(first_rows[t]) != table_hash(second_rows[t]) for t in first_rows if first_rows[t].num_rows)


def test_structure_seed_changes_the_declared_structure() -> None:
    _, first = generate(DATASETS["nested"], "xs", 0, sample_seed=1)
    _, second = generate(DATASETS["nested"], "xs", 1, sample_seed=1)
    assert first.table("wide").columns != second.table("wide").columns


def test_seed_alone_sets_both_seeds(tmp_path: Path) -> None:
    alias = materialize("strings", "xs", 3, tmp_path)
    explicit = materialize("strings", "xs", 3, tmp_path, sample_seed=3)
    other = materialize("strings", "xs", 3, tmp_path, sample_seed=4)
    assert (alias.structure_seed, alias.sample_seed) == (3, 3)
    assert alias.path == explicit.path
    assert alias.content_hash == explicit.content_hash
    assert other.path != alias.path
    assert other.manifest == alias.manifest
    assert other.content_hash != alias.content_hash
    assert other.path == tmp_path / "strings" / "xs" / "seed-3" / "sample-4" / DATASETS["strings"].fingerprint()


def test_content_hash_covers_both_seeds(tmp_path: Path) -> None:
    instance = materialize("temporal", "xs", 0, tmp_path, sample_seed=1)
    manifest_path = instance.path / "manifest.json"
    assert content_hash(instance.table_hashes, manifest_path, 0, 1) == instance.content_hash
    assert content_hash(instance.table_hashes, manifest_path, 0, 2) != instance.content_hash
    assert content_hash(instance.table_hashes, manifest_path, 1, 1) != instance.content_hash
