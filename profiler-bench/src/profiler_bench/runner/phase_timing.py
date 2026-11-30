"""Task-local phase timing shared by scorer internals."""

from __future__ import annotations

import time
from collections.abc import Callable
from contextvars import ContextVar
from typing import Any, TypeVar


T = TypeVar("T")


ACTIVE_TIMINGS: ContextVar[list[dict[str, Any]] | None] = ContextVar("active_fidelity_timings", default=None)


def timed(name: str, execution: str, function: Callable[[], T]) -> T:
    wall = time.perf_counter()
    cpu = time.process_time()
    result = function()
    timings = ACTIVE_TIMINGS.get()
    if timings is not None:
        timings.append(
            {
                "phase": name,
                "execution": execution,
                "wall_s": time.perf_counter() - wall,
                "driver_cpu_s": time.process_time() - cpu,
            }
        )
    return result
