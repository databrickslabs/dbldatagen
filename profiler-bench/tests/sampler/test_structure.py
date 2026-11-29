from __future__ import annotations

import math
from decimal import Decimal

import numpy as np
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dbldatagen_profiler.model import (
    ComparisonConstraint,
    ConditionedFanOutStats,
    ConditionedValue,
    ConditioningCell,
    DependenceMethod,
    Dependency,
    DistinctCount,
    EnumerationConstraint,
    ExpressionConstraint,
    FanOutStats,
    KeyCandidate,
    LogicalType,
    NumericStats,
    Quantile,
    RangeConstraint,
    Relationship,
    RelationshipConditioning,
    StringStats,
    TableProfile,
    ValueFrequency,
)
from profiler_bench.sampler import core, sample

from .profiles import column, profile


def test_composite_primary_and_unique_keys_are_unique(spark: SparkSession) -> None:
    table = TableProfile(
        name="t",
        row_count=1_000,
        columns=[
            column("tenant", LogicalType.INT32, distinct_count=DistinctCount(value=5, exact=True)),
            column("id", LogicalType.INT64, distinct_count=DistinctCount(value=50, exact=True)),
            column("region", LogicalType.STRING, distinct_count=DistinctCount(value=3, exact=True)),
            column("code", LogicalType.STRING, distinct_count=DistinctCount(value=30, exact=True)),
        ],
        primary_key=KeyCandidate(columns=["tenant", "id"], confidence=1),
        unique_keys=[KeyCandidate(columns=["region", "code"], confidence=1)],
    )
    frame = sample(profile(table), spark, seed=20).tables["t"]

    assert frame.select("tenant", "id").distinct().count() == 1_000
    assert frame.select("region", "code").distinct().count() == 1_000


def test_fk_integrity_partial_coverage_and_fanout(spark: SparkSession) -> None:
    parent = TableProfile(
        name="parent",
        row_count=100,
        columns=[column("id", LogicalType.INT64)],
        primary_key=KeyCandidate(columns=["id"], confidence=1),
    )
    child = TableProfile(name="child", row_count=1_000, columns=[column("parent_id", LogicalType.INT64)])
    relationship = Relationship(
        child_table="child",
        child_columns=["parent_id"],
        parent_table="parent",
        parent_columns=["id"],
        coverage=0.8,
        fan_out=FanOutStats(
            min=0,
            max=20,
            mean=8,
            stddev=2,
            quantiles=[Quantile(q=0.5, value=8)],
        ),
    )
    configured = profile(parent, child).model_copy(update={"relationships": [relationship]})
    result = sample(configured, spark, seed=21)
    parents = result.tables["parent"]
    children = result.tables["child"]
    matched = children.join(parents, children.parent_id == parents.id, "inner")
    fanout = matched.groupBy("id").count()
    counts = [row["count"] for row in parents.join(fanout, "id", "left").fillna(0, ["count"]).collect()]

    assert matched.count() / children.count() == pytest.approx(0.8, abs=0.001)
    assert children.join(parents, children.parent_id == parents.id, "left_anti").count() == 200
    assert float(np.mean(counts)) == pytest.approx(8, abs=0.01)
    assert float(np.median(counts)) == pytest.approx(8, abs=2)


def test_parent_conditioning_controls_fanout_and_child_category(spark: SparkSession) -> None:
    category = StringStats(
        top_values=[ValueFrequency(value="A", frequency=0.5), ValueFrequency(value="B", frequency=0.5)]
    )
    kind = StringStats(
        top_values=[
            ValueFrequency(value="x", frequency=0.4),
            ValueFrequency(value="y", frequency=0.4),
            ValueFrequency(value="z", frequency=0.2),
        ]
    )
    parent = TableProfile(
        name="parent",
        row_count=100,
        columns=[column("id", LogicalType.INT64), column("segment", LogicalType.STRING, string=category)],
        primary_key=KeyCandidate(columns=["id"], confidence=1),
    )
    child = TableProfile(
        name="child",
        row_count=500,
        columns=[column("parent_id", LogicalType.INT64), column("kind", LogicalType.STRING, string=kind)],
        check_constraints=[
            EnumerationConstraint(column="kind", values=["x", "y"], min_value_count=10, satisfied_fraction=1)
        ],
    )
    cells = [
        ConditioningCell(
            parent_value="A",
            parent_count=50,
            fan_out=ConditionedFanOutStats(mean=8, contributing_parents=50),
            child_values=[
                ConditionedValue(value="x", count=200, parent_count=50),
                ConditionedValue(value="z", count=200, parent_count=50),
            ],
        ),
        ConditioningCell(
            parent_value="B",
            parent_count=50,
            fan_out=ConditionedFanOutStats(mean=2, contributing_parents=50),
            child_values=[ConditionedValue(value="y", count=100, parent_count=50)],
        ),
    ]
    relationship = Relationship(
        child_table="child",
        child_columns=["parent_id"],
        parent_table="parent",
        parent_columns=["id"],
        coverage=1,
        conditioning=RelationshipConditioning(parent_column="segment", child_column="kind", cells=cells),
    )
    configured = profile(parent, child).model_copy(update={"relationships": [relationship]})

    result = sample(configured, spark, seed=28)
    children = result.tables["child"]
    parents = result.tables["parent"]
    joined = children.join(parents, F.col("parent_id") == F.col("id"))
    counts = {(row.segment, row.kind): row["count"] for row in joined.groupBy("segment", "kind").count().collect()}

    assert set(counts) == {("A", "x"), ("B", "y")}
    assert counts[("A", "x")] > counts[("B", "y")]
    assert children.join(parents, children.parent_id == parents.id, "left_anti").count() == 0
    report = result.report.columns["child.parent_id"]
    assert "relationship.conditioning.fan_out" in report.used
    assert "relationship.conditioning.fan_out.discretized" in report.approximated
    assert "relationship.conditioning.child_values" in result.report.columns["child.kind"].used


def test_conditioning_bins_convert_exact_types_and_ignore_nulls() -> None:
    int_column = column(
        "bucket", LogicalType.INT64, numeric=NumericStats(histogram={"edges": ["0", "10", "20"], "counts": [10, 10]})
    )
    decimal_column = column(
        "amount",
        LogicalType.DECIMAL,
        precision=6,
        scale=2,
        numeric=NumericStats(histogram={"edges": ["0.00", "1.50", "3.00"], "counts": [10, 10]}),
    )
    int_cells = [
        ConditioningCell(
            parent_bin={"lower": "10", "upper": "20"},
            parent_count=10,
            fan_out={"mean": 1, "contributing_parents": 10},
        )
    ]
    decimal_cells = [
        ConditioningCell(
            parent_bin={"lower": "1.50", "upper": "3.00"},
            parent_count=10,
            fan_out={"mean": 1, "contributing_parents": 10},
        )
    ]

    assert core._conditioning_cell(15, int_cells, int_column, 20) is int_cells[0]
    assert core._conditioning_cell(20, int_cells, int_column, 20) is int_cells[0]
    assert core._conditioning_cell(Decimal("2.25"), decimal_cells, decimal_column, Decimal("3.00")) is decimal_cells[0]
    assert core._conditioning_cell(None, int_cells, int_column, 20) is None


def test_conditioning_unmatched_fallback_is_deterministic_and_preserves_child_nulls(
    spark: SparkSession,
) -> None:
    categories = StringStats(
        top_values=[ValueFrequency(value="A", frequency=0.5), ValueFrequency(value="B", frequency=0.5)]
    )
    kinds = StringStats(top_values=[ValueFrequency(value="x", frequency=0.5), ValueFrequency(value="y", frequency=0.5)])
    parent = TableProfile(
        name="parent",
        row_count=100,
        columns=[column("id", LogicalType.INT64), column("segment", LogicalType.STRING, string=categories)],
        primary_key=KeyCandidate(columns=["id"], confidence=1),
    )
    child = TableProfile(
        name="child",
        row_count=500,
        columns=[
            column("parent_id", LogicalType.INT64),
            column("kind", LogicalType.STRING, nullable=True, null_fraction=0.2, string=kinds),
        ],
        check_constraints=[
            EnumerationConstraint(column="kind", values=["x", "y"], min_value_count=10, satisfied_fraction=1)
        ],
    )
    relationship = Relationship(
        child_table="child",
        child_columns=["parent_id"],
        parent_table="parent",
        parent_columns=["id"],
        coverage=1,
        fan_out=FanOutStats(min=0, max=20, mean=1, stddev=100),
        conditioning=RelationshipConditioning(
            parent_column="segment",
            child_column="kind",
            cells=[
                ConditioningCell(
                    parent_value="A",
                    parent_count=50,
                    fan_out=ConditionedFanOutStats(mean=8, contributing_parents=50),
                    child_values=[ConditionedValue(value="x", count=200, parent_count=50)],
                )
            ],
        ),
    )
    configured = profile(parent, child).model_copy(update={"relationships": [relationship]})

    first = sample(configured, spark, seed=29)
    second = sample(configured, spark, seed=29)
    rows = first.tables["child"].orderBy("__row_id").collect()

    assert rows == second.tables["child"].orderBy("__row_id").collect()
    assert sum(row.kind is None for row in rows) == 100
    assert {row.kind for row in rows if row.kind is not None} <= {"x", "y"}
    assert "relationship.fan_out" in first.report.columns["child.parent_id"].used


def test_unmatched_conditioning_without_global_fanout_uses_average_weight() -> None:
    cell = ConditioningCell(
        parent_value="A", parent_count=10, fan_out=ConditionedFanOutStats(mean=0, contributing_parents=0)
    )
    relationship = Relationship(
        child_table="child",
        child_columns=["parent_id"],
        parent_table="parent",
        parent_columns=["id"],
        coverage=1,
        conditioning=RelationshipConditioning(parent_column="segment", cells=[cell]),
    )

    indexes, conditioned_used, fallback_used = core._conditioned_fanout_indexes(
        20, [cell, None], relationship, np.random.default_rng(30)
    )

    assert set(indexes) == {1}
    assert conditioned_used is True
    assert fallback_used is False


def test_negative_global_fanout_fallback_draw_is_clipped() -> None:
    cell = ConditioningCell(
        parent_value="A", parent_count=10, fan_out=ConditionedFanOutStats(mean=1, contributing_parents=1)
    )
    relationship = Relationship(
        child_table="child",
        child_columns=["parent_id"],
        parent_table="parent",
        parent_columns=["id"],
        coverage=1,
        fan_out=FanOutStats(min=0, max=100, mean=0, stddev=100),
        conditioning=RelationshipConditioning(parent_column="segment", cells=[cell]),
    )

    indexes, conditioned_used, fallback_used = core._conditioned_fanout_indexes(
        20, [cell, None, None], relationship, np.random.default_rng(0)
    )

    assert len(indexes) == 20
    assert conditioned_used is True
    assert fallback_used is True


def test_range_enumeration_and_comparison_constraints_hold(spark: SparkSession) -> None:
    table = TableProfile(
        name="t",
        row_count=2_000,
        columns=[
            column("a", LogicalType.INT32, numeric=NumericStats(min=-100, max=100)),
            column("b", LogicalType.INT32, numeric=NumericStats(min=-100, max=100)),
            column("kind", LogicalType.STRING),
        ],
        check_constraints=[
            RangeConstraint(column="a", min=10, max=20, satisfied_fraction=1),
            EnumerationConstraint(column="kind", values=["x", "y", "z"], min_value_count=10, satisfied_fraction=1),
            ComparisonConstraint(left="a", operator="<=", right="b", satisfied_fraction=1),
        ],
    )
    frame = sample(profile(table), spark, seed=22).tables["t"]

    assert frame.filter("a < 10 OR a > 20").count() == 0
    assert frame.filter("kind NOT IN ('x', 'y', 'z')").count() == 0
    assert frame.filter("a > b").count() == 0


def test_infeasible_expression_is_reported_not_raised(spark: SparkSession) -> None:
    table = TableProfile(
        name="t",
        row_count=100,
        columns=[column("x", LogicalType.INT32, numeric=NumericStats(min=1, max=2))],
        check_constraints=[ExpressionConstraint(expression="x < 0", satisfied_fraction=0)],
    )

    result = sample(profile(table), spark, seed=23)

    assert result.tables["t"].count() == 100
    assert result.report.unmet_constraints == {"t": ("x < 0",)}
    assert "check_constraints.expression" in result.report.columns["t.x"].unmet


@pytest.mark.parametrize(
    ("method", "target", "tolerance"),
    [(DependenceMethod.PEARSON, 0.65, 0.04), (DependenceMethod.SPEARMAN, -0.55, 0.04)],
)
def test_numeric_copula_recovers_target(
    spark: SparkSession, method: DependenceMethod, target: float, tolerance: float
) -> None:
    stats = NumericStats(min=-5, max=5, mean=0, stddev=1)
    table = TableProfile(
        name="t",
        row_count=5_000,
        columns=[column("x", LogicalType.FLOAT64, numeric=stats), column("y", LogicalType.FLOAT64, numeric=stats)],
        dependencies=[Dependency(columns=("x", "y"), method=method, value=target)],
    )
    values = sample(profile(table), spark, seed=24).tables["t"].collect()
    x = np.asarray([row.x for row in values])
    y = np.asarray([row.y for row in values])
    if method == DependenceMethod.SPEARMAN:
        x = np.argsort(np.argsort(x))
        y = np.argsort(np.argsort(y))

    assert float(np.corrcoef(x, y)[0, 1]) == pytest.approx(target, abs=tolerance)


def test_inconsistent_correlation_matrix_is_repaired_and_reported(spark: SparkSession) -> None:
    stats = NumericStats(min=-5, max=5, mean=0, stddev=1)
    table = TableProfile(
        name="t",
        row_count=1_000,
        columns=[column(name, LogicalType.FLOAT64, numeric=stats) for name in ("x", "y", "z")],
        dependencies=[
            Dependency(columns=("x", "y"), method=DependenceMethod.PEARSON, value=0.9),
            Dependency(columns=("x", "z"), method=DependenceMethod.PEARSON, value=0.9),
            Dependency(columns=("y", "z"), method=DependenceMethod.PEARSON, value=-0.9),
        ],
    )

    result = sample(profile(table), spark, seed=25)

    assert result.tables["t"].count() == 1_000
    assert all("dependencies.nearest_psd" in result.report.columns[f"t.{name}"].approximated for name in "xyz")


def _cramers_v(left: list[str], right: list[str]) -> float:
    left_values = sorted(set(left))
    right_values = sorted(set(right))
    observed = np.asarray(
        [[sum(a == x and b == y for a, b in zip(left, right, strict=True)) for y in right_values] for x in left_values],
        dtype=float,
    )
    expected = observed.sum(axis=1, keepdims=True) @ observed.sum(axis=0, keepdims=True) / observed.sum()
    return math.sqrt(float((((observed - expected) ** 2 / expected).sum()) / observed.sum()))


def test_cramers_v_target_is_approximated(spark: SparkSession) -> None:
    categorical = StringStats(
        top_values=[ValueFrequency(value="a", frequency=0.5), ValueFrequency(value="b", frequency=0.5)]
    )
    table = TableProfile(
        name="t",
        row_count=6_000,
        columns=[
            column("left", LogicalType.STRING, string=categorical),
            column("right", LogicalType.STRING, string=categorical),
        ],
        dependencies=[Dependency(columns=("left", "right"), method=DependenceMethod.CRAMERS_V, value=0.6)],
    )
    rows = sample(profile(table), spark, seed=26).tables["t"].collect()

    assert _cramers_v([row.left for row in rows], [row.right for row in rows]) == pytest.approx(0.6, abs=0.06)


def test_report_classifies_used_ignored_and_unmet_fields(spark: SparkSession) -> None:
    stats = NumericStats(
        min=-10,
        max=10,
        mean=0,
        stddev=2,
        quantiles=[Quantile(q=0.5, value=0)],
    )
    table = TableProfile(
        name="t",
        row_count=200,
        columns=[column("x", LogicalType.FLOAT64, numeric=stats), column("kind", LogicalType.STRING)],
        dependencies=[Dependency(columns=("x", "kind"), method=DependenceMethod.CORRELATION_RATIO, value=0.2)],
        check_constraints=[ExpressionConstraint(expression="x > 100", satisfied_fraction=0)],
    )

    report = sample(profile(table), spark, seed=27).report

    assert "numeric.quantiles" in report.columns["t.x"].used
    assert {"numeric.min", "numeric.max", "dependencies.correlation_ratio"} <= set(report.columns["t.x"].ignored)
    assert "source_type" in report.columns["t.x"].ignored
    assert "nullable" in report.columns["t.x"].used
    assert "dependencies.correlation_ratio" in report.columns["t.kind"].ignored
    assert "check_constraints.expression" in report.columns["t.x"].unmet
    assert report.unmet_constraints == {"t": ("x > 100",)}
