"""Tests for key/FK discovery and parent-conditioned fan-out in the Spark engine."""

import math
from collections.abc import Callable
from itertools import pairwise

import pytest
from pyspark.sql import DataFrame, SparkSession

from dbldatagen_profiler.engines.spark import engine as spark_engine
from dbldatagen_profiler.engines.spark import profile_tables
from dbldatagen_profiler.engines.spark.conditioning import condition_relationships, f_survival
from dbldatagen_profiler.model import (
    PrivacyPolicy,
    Profile,
    StringStats,
    TableProfile,
    ValueFrequency,
)


pytestmark = [pytest.mark.spark, pytest.mark.filterwarnings("ignore::pytest.PytestUnraisableExceptionWarning")]

K = 5


def _customers(spark: SparkSession) -> DataFrame:
    rows = [(i, 1 + i % 3, ["gold", "silver", "bronze"][i % 3]) for i in range(60)]
    return spark.createDataFrame(rows, "customer_id long, tier int, segment string")


def _orders(spark: SparkSession) -> DataFrame:
    rows = []
    order_id = 0
    for customer in range(60):
        tier = 1 + customer % 3
        for _ in range(tier * 2):
            rows.append((order_id, customer, tier % 4, "open" if tier == 1 else "closed"))
            order_id += 1
    return spark.createDataFrame(rows, "order_id long, customer_id long, quantity int, status string")


def _profile(spark: SparkSession, **tables: DataFrame) -> Profile:
    return profile_tables(tables, privacy=PrivacyPolicy(min_value_count=K), detect_pii=False)


def test_generic_and_unrelated_names_are_not_claimed(spark: SparkSession) -> None:
    profile = _profile(
        spark,
        left=spark.createDataFrame([(i,) for i in range(20)], "id long"),
        right=spark.createDataFrame([(i, i % 3) for i in range(10)], "id long, quantity long"),
        customers=_customers(spark),
    )

    assert {table.name: table.primary_key is not None for table in profile.tables} == {
        "left": True,
        "right": True,
        "customers": True,
    }
    assert profile.relationships is None


def test_fk_needs_exact_inclusion(spark: SparkSession) -> None:
    orphan = spark.createDataFrame([(0, 999)], "order_id long, customer_id long")
    profile = _profile(
        spark,
        customers=_customers(spark),
        orders=_orders(spark).unionByName(
            orphan.selectExpr("order_id + 1000 AS order_id", "customer_id", "1 AS quantity", "'open' AS status")
        ),
    )

    assert profile.relationships is None


def test_conditions_fan_out_on_published_histogram_bins(spark: SparkSession) -> None:
    profile = _profile(spark, customers=_customers(spark), orders=_orders(spark))

    (relationship,) = profile.relationships or []
    assert (relationship.child_table, relationship.child_columns) == ("orders", ["customer_id"])
    conditioning = relationship.conditioning
    assert conditioning is not None
    assert conditioning.parent_column == "tier"
    assert conditioning.child_column is None
    customers = next(table for table in profile.tables if table.name == "customers")
    tier = next(column for column in customers.columns if column.name == "tier")
    assert tier.numeric is not None and tier.numeric.histogram is not None
    edges = tier.numeric.histogram.edges
    assert {(cell.parent_bin.lower, cell.parent_bin.upper) for cell in conditioning.cells if cell.parent_bin} <= set(
        pairwise(edges)
    )
    means = sorted(cell.fan_out.mean for cell in conditioning.cells)
    assert means == [2.0, 4.0, 6.0]
    assert all(cell.parent_count >= K for cell in conditioning.cells)
    assert all(cell.fan_out.contributing_parents == cell.parent_count for cell in conditioning.cells)
    assert all(cell.fan_out.stddev == 0.0 for cell in conditioning.cells)
    key = next(column for column in customers.columns if column.name == "customer_id")
    assert key.numeric is not None and key.numeric.min is None and key.numeric.histogram is None


def test_conditioning_is_deterministic(spark: SparkSession) -> None:
    first, second = (_profile(spark, customers=_customers(spark), orders=_orders(spark)) for _ in range(2))

    assert [r.model_dump() for r in first.relationships or []] == [r.model_dump() for r in second.relationships or []]


def test_dominated_and_sparse_cells_are_dropped(spark: SparkSession) -> None:
    customers = spark.createDataFrame([(i, 1 + i % 3) for i in range(30)], "customer_id long, tier int")
    dominated = [0] * 30 + [3, 6, 9, 12, 15, 18, 21, 24, 27]
    even = [c for c in range(1, 30, 3) for _ in range(6)]
    sparse = [c for c in (2, 5, 8) for _ in range(2)]
    orders = spark.createDataFrame(list(enumerate(dominated + even + sparse)), "order_id long, customer_id long")

    profile = _profile(spark, customers=customers, orders=orders)

    (relationship,) = profile.relationships or []
    conditioning = relationship.conditioning
    assert conditioning is not None
    (cell,) = conditioning.cells
    assert cell.parent_bin is not None and str(cell.parent_bin.lower) == "2"
    assert cell.parent_count == 10
    assert cell.fan_out.mean == 6.0
    assert cell.fan_out.contributing_parents == 10
    assert cell.fan_out.stddev == 0.0


def _with_top_values(table: TableProfile, column: str, values: list[str]) -> TableProfile:
    columns = [
        (
            item.model_copy(
                update={
                    "string": StringStats(
                        top_values=[ValueFrequency(value=value, frequency=1 / len(values)) for value in values]
                    )
                }
            )
            if item.name == column
            else item
        )
        for item in table.columns
    ]
    return table.model_copy(update={"columns": columns})


def test_child_values_are_k_safe_in_rows_and_parents(spark: SparkSession) -> None:
    customers, orders = _customers(spark), _orders(spark)
    base = _profile(spark, customers=customers, orders=orders)
    tables = {table.name: table for table in base.tables}
    published = [
        _with_top_values(tables["customers"], "segment", ["bronze", "gold", "silver"]),
        _with_top_values(tables["orders"], "status", ["closed", "open"]),
    ]
    stripped = [r.model_copy(update={"conditioning": None}) for r in base.relationships or []]

    (relationship,) = condition_relationships(
        {"customers": customers, "orders": orders}, published, stripped, PrivacyPolicy(min_value_count=K)
    )

    conditioning = relationship.conditioning
    assert conditioning is not None
    assert conditioning.child_column == "status"
    for cell in conditioning.cells:
        assert cell.child_values
        assert all(item.count >= K and K <= item.parent_count <= cell.parent_count for item in cell.child_values)
    Profile.model_validate(
        base.model_copy(update={"tables": published, "relationships": [relationship]}).model_dump(),
        context={"strict": True},
    )


def test_child_values_dropped_when_cells_are_below_k(spark: SparkSession) -> None:
    customers, orders = _customers(spark), _orders(spark)
    base = _profile(spark, customers=customers, orders=orders)
    tables = {table.name: table for table in base.tables}
    published = [tables["customers"], _with_top_values(tables["orders"], "status", ["closed", "open"])]
    relationship = (base.relationships or [])[0].model_copy(update={"conditioning": None})

    (result,) = condition_relationships(
        {"customers": customers, "orders": orders}, published, [relationship], PrivacyPolicy(min_value_count=200)
    )

    assert result.conditioning is None


def test_heavy_parent_with_independent_attribute_is_not_conditioned(spark: SparkSession) -> None:
    customers = spark.createDataFrame([(i, i % 2) for i in range(200)], "customer_id long, tier int")
    fan = {i: 1 + i % 3 for i in range(200)} | {1: 2000}
    owners = [customer for customer, count in fan.items() for _ in range(count)]
    orders = spark.createDataFrame(list(enumerate(owners)), "order_id long, customer_id long")

    profile = _profile(spark, customers=customers, orders=orders)

    (relationship,) = profile.relationships or []
    assert relationship.conditioning is None


@pytest.mark.parametrize(
    ("statistic", "numerator", "denominator", "expected"),
    [
        (10.39, 2, 18, (1 + 2 * 10.39 / 18) ** -9),
        (4.0, 5, 2, 1 - (20 / 22) ** 2.5),
        (3.0, 1, 1, 1 - 2 / math.pi * math.atan(math.sqrt(3))),
        (21.04, 1, 10, 0.001),
        (6.9, 2, 10**6, math.exp(-6.9)),
    ],
)
def test_f_survival_matches_known_values(statistic: float, numerator: int, denominator: int, expected: float) -> None:
    assert f_survival(statistic, numerator, denominator) == pytest.approx(expected, rel=1e-3)


def test_f_critical_values_at_the_significance_level() -> None:
    assert f_survival(10.39, 2, 18) == pytest.approx(0.001, rel=1e-3)
    assert f_survival(21.04, 1, 10) == pytest.approx(0.001, rel=1e-3)
    assert f_survival(0.0, 3, 30) == 1.0


def test_discovery_and_conditioning_batch_spark_actions(spark: SparkSession, monkeypatch: pytest.MonkeyPatch) -> None:
    customers = _customers(spark)
    orders = _orders(spark)
    payments = spark.createDataFrame([(i, i % 60) for i in range(120)], "payment_id long, customer_id long")
    refunds = spark.createDataFrame([(0, 999), (1, 1), (2, 1)], "refund_id long, customer_id long")
    actions = {"count": 0}
    frame_type = type(customers)
    for method in ("collect", "count"):
        original = getattr(frame_type, method)

        def counted(
            self: DataFrame, *args: object, _original: Callable[..., object] = original, **kwargs: object
        ) -> object:
            actions["count"] += 1
            return _original(self, *args, **kwargs)

        monkeypatch.setattr(frame_type, method, counted)
    phases: dict[str, int] = {}
    for module, name in ((spark_engine, "_discover_relationships"), (spark_engine, "condition_relationships")):
        original = getattr(module, name)

        def measured(
            *args: object, _original: Callable[..., object] = original, _name: str = name, **kwargs: object
        ) -> object:
            before = actions["count"]
            result = _original(*args, **kwargs)
            phases[_name] = actions["count"] - before
            return result

        monkeypatch.setattr(module, name, measured)

    profile = _profile(spark, customers=customers, orders=orders, payments=payments, refunds=refunds)

    assert {(r.child_table, r.parent_table) for r in profile.relationships or []} == {
        ("orders", "customers"),
        ("payments", "customers"),
    }
    assert phases == {"_discover_relationships": 1, "condition_relationships": 1}
