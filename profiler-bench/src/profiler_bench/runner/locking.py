"""Filesystem locks that also work across processes on Unity Catalog Volumes."""

from __future__ import annotations

import shutil
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def directory_lock(path: Path, timeout_s: float = 3600.0, stale_after_s: float = 3600.0) -> Iterator[None]:
    """Acquires a cross-process lock using an atomic directory creation."""
    deadline = time.monotonic() + timeout_s
    path.parent.mkdir(parents=True, exist_ok=True)
    while True:
        try:
            path.mkdir()
            break
        except FileExistsError:
            try:
                stale = time.time() - path.stat().st_mtime >= stale_after_s
            except FileNotFoundError:
                continue
            if stale:
                shutil.rmtree(path, ignore_errors=True)
                continue
            if time.monotonic() >= deadline:
                raise TimeoutError(f"timed out waiting for shared lock {path}") from None
            time.sleep(0.5)
    try:
        yield
    finally:
        shutil.rmtree(path, ignore_errors=True)
