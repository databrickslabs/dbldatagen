"""Databricks task isolation and immutable build identity."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from profiler_bench.databricks.task import _shared_profile_root, _verify_wheel_hashes, speed_order


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_wheel_hashes_reject_overwritten_same_name(tmp_path: Path) -> None:
    profiler = tmp_path / "profiler.whl"
    harness = tmp_path / "harness.whl"
    profiler.write_bytes(b"first build")
    harness.write_bytes(b"frozen harness")
    submitted_profiler = _digest(profiler)
    submitted_harness = _digest(harness)
    profiler.write_bytes(b"different build under the same filename")

    with pytest.raises(RuntimeError, match="SHA-256 mismatch"):
        _verify_wheel_hashes(str(profiler), submitted_profiler, str(harness), submitted_harness)


def test_shared_profiles_are_keyed_by_build_hash(tmp_path: Path) -> None:
    first = _shared_profile_root(tmp_path, "baseline", "numeric", "a" * 64)
    second = _shared_profile_root(tmp_path, "baseline", "numeric", "b" * 64)

    assert first != second
    assert first.parts[-2:] == ("a" * 64, "numeric")


def test_speed_order_is_stable_and_can_reverse() -> None:
    assert speed_order("experiment-a") == speed_order("experiment-a")
    orders = {tuple(speed_order(f"experiment-{index}")) for index in range(20)}
    assert orders == {("baseline", "candidate"), ("candidate", "baseline")}
