"""Atomic JSON and Unity Catalog Volume result handling."""

# JSON payloads are intentionally heterogeneous.
# ruff: noqa: ANN401

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any


RUNS_ROOT = Path("/Volumes/gh_workspace_001/profiler_bench/runs")
REAL_CACHE_ROOT = RUNS_ROOT / "_real_cache"


def experiment_root(experiment_id: str) -> Path:
    if not experiment_id or "/" in experiment_id or experiment_id in {".", ".."}:
        raise ValueError("experiment_id must be one safe path component")
    return RUNS_ROOT / experiment_id


def atomic_json(path: Path, payload: Any) -> None:
    """Writes JSON with an atomic replace on the Volume."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    temporary.write_text(json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n")
    os.replace(temporary, path)

