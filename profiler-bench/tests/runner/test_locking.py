"""Cross-process-compatible directory locks serialize shared cache work."""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path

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
