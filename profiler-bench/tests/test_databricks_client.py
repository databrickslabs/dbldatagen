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


def test_existing_experiment_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        client.subprocess,
        "run",
        lambda *_args, **_kwargs: CompletedProcess([], 0, stdout="run.json\n", stderr=""),
    )

    with pytest.raises(FileExistsError, match="already exists"):
        client.ensure_new_experiment("smoke")


def test_missing_experiment_is_available(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        client.subprocess,
        "run",
        lambda *_args, **_kwargs: CompletedProcess([], 1, stdout="", stderr="not found"),
    )

    client.ensure_new_experiment("new-run")
