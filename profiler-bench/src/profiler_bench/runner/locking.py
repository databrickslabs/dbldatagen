"""Filesystem locks that also work across processes on Unity Catalog Volumes."""

# The lock lifecycle is intentionally kept in one context manager.
# ruff: noqa: PLR0915

from __future__ import annotations

import json
import os
import shutil
import socket
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast


OWNER_FILE = "owner.json"


def _read_owner(path: Path) -> dict[str, Any]:
    try:
        return cast(dict[str, Any], json.loads((path / OWNER_FILE).read_text()))
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return {}


def _heartbeat(path: Path, owner: dict[str, Any]) -> None:
    owner["heartbeat_epoch_s"] = time.time()
    temporary = path / f".{OWNER_FILE}.{owner['id']}.tmp"
    temporary.write_text(json.dumps(owner, sort_keys=True) + "\n")
    os.replace(temporary, path / OWNER_FILE)


@contextmanager
def directory_lock(
    path: Path,
    timeout_s: float = 3600.0,
    stale_after_s: float = 3600.0,
    heartbeat_s: float = 15.0,
    log_every_s: float = 30.0,
) -> Iterator[None]:
    """Acquires an atomic directory lease with an observable owner and heartbeat."""
    deadline = time.monotonic() + timeout_s
    next_log = time.monotonic()
    path.parent.mkdir(parents=True, exist_ok=True)
    while True:
        try:
            path.mkdir()
            break
        except FileExistsError:
            try:
                holder = _read_owner(path)
                heartbeat = float(holder.get("heartbeat_epoch_s", path.stat().st_mtime))
                age_s = max(0.0, time.time() - heartbeat)
            except FileNotFoundError:
                continue
            if age_s >= stale_after_s:
                print(
                    f"phase=wait-lock action=reclaim path={path} age_s={age_s:.1f} holder={json.dumps(holder, sort_keys=True)}",
                    flush=True,
                )
                shutil.rmtree(path, ignore_errors=True)
                continue
            now = time.monotonic()
            if now >= next_log:
                print(
                    f"phase=wait-lock action=wait path={path} age_s={age_s:.1f} holder={json.dumps(holder, sort_keys=True)}",
                    flush=True,
                )
                next_log = now + log_every_s
            if now >= deadline:
                raise TimeoutError(
                    f"timed out after {timeout_s:.1f}s waiting for shared lock {path}; "
                    f"holder={json.dumps(holder, sort_keys=True)} age_s={age_s:.1f}"
                ) from None
            time.sleep(0.5)
    owner: dict[str, Any] = {
        "id": uuid.uuid4().hex,
        "host": socket.gethostname(),
        "pid": os.getpid(),
        "acquired_epoch_s": time.time(),
    }
    _heartbeat(path, owner)
    stopped = threading.Event()
    heartbeat_errors: list[OSError] = []

    def renew() -> None:
        while not stopped.wait(heartbeat_s):
            try:
                _heartbeat(path, owner)
            except OSError as error:
                heartbeat_errors.append(error)
                stopped.set()
                return

    heartbeat_thread = threading.Thread(target=renew, name=f"lease-{path.name}", daemon=True)
    heartbeat_thread.start()
    body_error = False
    try:
        yield
    except BaseException:
        body_error = True
        raise
    finally:
        stopped.set()
        heartbeat_thread.join(timeout=max(heartbeat_s, 1.0) + 1.0)
        if _read_owner(path).get("id") == owner["id"]:
            shutil.rmtree(path, ignore_errors=True)
        if heartbeat_errors and not body_error:
            raise RuntimeError(f"lease heartbeat failed for {path}") from heartbeat_errors[0]
