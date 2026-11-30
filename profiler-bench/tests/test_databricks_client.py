"""Databricks bundle launcher argument encoding."""

from __future__ import annotations

from pathlib import Path
from subprocess import CompletedProcess

import pytest

from profiler_bench.databricks import client


def test_start_quotes_comma_separated_parameter(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    captured: list[str] = []

    def run(command: list[str], **_: object) -> CompletedProcess[str]:
        captured.extend(command)
        return CompletedProcess(command, 0, stdout="Run URL: https://example.test/jobs/1/runs/42\n", stderr="")

    monkeypatch.setattr(client.subprocess, "run", run)
    assert client.start(tmp_path, "benchmark", {"tier": "s", "seeds": "0,1,2,3,4"}) == 42
    assert captured[captured.index("--params") + 1] == 'tier=s,"seeds=0,1,2,3,4"'
