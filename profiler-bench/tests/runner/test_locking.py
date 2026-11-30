"""Cross-process-compatible directory locks serialize shared cache work."""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path

import pytest

from profiler_bench.runner import locking
from profiler_bench.runner.locking import directory_lock


def test_directory_lock_waits_for_owner(tmp_path: Path) -> None:
    lock = tmp_path / "shared.lock"
    owner_ready = threading.Event()
    release_owner = threading.Event()
    order: list[str] = []

    def owner() -> None:
        with directory_lock(lock):
            order.append("owner")
            owner_ready.set()
            assert release_owner.wait(timeout=2)

    def waiter() -> None:
        assert owner_ready.wait(timeout=2)
        with directory_lock(lock, timeout_s=2):
            order.append("waiter")

    owner_thread = threading.Thread(target=owner)
    waiter_thread = threading.Thread(target=waiter)
    owner_thread.start()
    waiter_thread.start()
    assert owner_ready.wait(timeout=2)
    assert order == ["owner"]
    release_owner.set()
    owner_thread.join(timeout=2)
    waiter_thread.join(timeout=2)
    assert not owner_thread.is_alive()
    assert not waiter_thread.is_alive()
    assert order == ["owner", "waiter"]
    assert not lock.exists()


def test_directory_lock_reclaims_stale_owner(tmp_path: Path) -> None:
    lock = tmp_path / "stale.lock"
    lock.mkdir()
    old = time.time() - 10
    os.utime(lock, (old, old))
    with directory_lock(lock, timeout_s=1, stale_after_s=1):
        assert lock.is_dir()
    assert not lock.exists()


def test_directory_lock_heartbeats_owner(tmp_path: Path) -> None:
    lock = tmp_path / "heartbeat.lock"
    with directory_lock(lock, stale_after_s=0.1, heartbeat_s=0.02):
        first = json.loads((lock / "owner.json").read_text())
        deadline = time.monotonic() + 1.0
        second = first
        while second["heartbeat_epoch_s"] <= first["heartbeat_epoch_s"] and time.monotonic() < deadline:
            time.sleep(0.02)
            second = json.loads((lock / "owner.json").read_text())
        assert second["id"] == first["id"]
        assert second["heartbeat_epoch_s"] > first["heartbeat_epoch_s"]


def test_directory_lock_propagates_heartbeat_failure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    original = locking._heartbeat
    calls = 0

    def fail_after_acquire(path: Path, owner: dict[str, object]) -> None:
        nonlocal calls
        calls += 1
        if calls > 1:
            raise OSError("volume unavailable")
        original(path, owner)

    monkeypatch.setattr(locking, "_heartbeat", fail_after_acquire)
    with pytest.raises(RuntimeError, match="lease heartbeat failed"), directory_lock(
        tmp_path / "failed.lock", heartbeat_s=0.01
    ):
        time.sleep(0.04)
