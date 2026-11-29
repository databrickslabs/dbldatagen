"""Frozen P1.4 sampler comparison for profiles without relationship conditioning."""

from __future__ import annotations

from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from dbldatagen_profiler.engines.spark import profile_tables
from dbldatagen_profiler.model import Relationship, TableProfile
from profiler_bench.catalog import DATASETS, load
from profiler_bench.sampler import core
from profiler_bench.sampler.report import ReportBuilder


@pytest.mark.parametrize("name", sorted(DATASETS))
def test_unconditioned_sampler_is_byte_identical_to_frozen_p14(
    name: str, spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = profile_tables(load(name, "xs", 0, spark), detect_pii=False)
    assert all(relationship.conditioning is None for relationship in profile.relationships or [])
    current = core.sample(profile, spark, seed=41)

    monkeypatch.setattr(core, "_apply_relationships", _frozen_p14_apply_relationships)
    frozen = core.sample(profile, spark, seed=41)

    assert current.report == frozen.report
    assert {table: _bytes(frame) for table, frame in current.tables.items()} == {
        table: _bytes(frame) for table, frame in frozen.tables.items()
    }


def _bytes(frame: DataFrame) -> bytes:
    rows = frame.orderBy("__row_id").collect()
    return (frame.schema.json() + "\n" + "\n".join(repr(row) for row in rows)).encode()


def _frozen_p14_apply_relationships(
    table: TableProfile,
    columns: dict[str, list[Any]],
    parent_values: dict[str, dict[str, list[Any]]],
    table_profiles: dict[str, TableProfile],
    relationships: list[Relationship],
    seed: int,
    report: ReportBuilder,
) -> None:
    """Exact relationship implementation from the P1.4 sampler at 24267e9."""
    del table_profiles
    for relationship in relationships:
        if relationship.child_table != table.name or relationship.parent_table not in parent_values:
            continue
        rng = core._rng(seed, table.name, "fk", ",".join(relationship.child_columns))
        parents = list(
            dict.fromkeys(
                zip(
                    *(parent_values[relationship.parent_table][name] for name in relationship.parent_columns),
                    strict=True,
                )
            )
        )
        non_null = [
            index
            for index, values in enumerate(zip(*(columns[name] for name in relationship.child_columns), strict=True))
            if all(value is not None for value in values)
        ]
        covered = min(len(non_null), round(len(non_null) * relationship.coverage))
        positions = rng.permutation(non_null).tolist()
        covered_positions = positions[:covered]
        uncovered_positions = positions[covered:]
        indexes, fanout_used = core._fanout_indexes(covered, len(parents), relationship, rng)
        if not parents:
            for child_name in relationship.child_columns:
                report.add(f"{table.name}.{child_name}", "unmet", "relationship.parent_key")
            continue
        for child_index, child_name in enumerate(relationship.child_columns):
            for position, parent in zip(covered_positions, indexes, strict=True):
                columns[child_name][position] = parents[parent][child_index]
            path = f"{table.name}.{child_name}"
            report.add(path, "used", "relationship.coverage", "relationship.parent_key")
            if relationship.fan_out:
                report.add(path, "used" if fanout_used else "ignored", "relationship.fan_out")
                if fanout_used:
                    report.add(path, "approximated", "relationship.fan_out.discretized")
        core._exclude_parent_keys(table, columns, relationship, parents, uncovered_positions)
