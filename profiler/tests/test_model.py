import json
from copy import deepcopy
from datetime import date, datetime, time, timezone
from pathlib import Path
from typing import Any

import pytest
from conftest import EXAMPLES, read_json
from pydantic import ValidationError

from dbldatagen_profiler.model import (
    ColumnProfile,
    LogicalType,
    Profile,
    canonicalize_iso_fraction,
    dump_profile,
    load_profile,
    parse_temporal,
)


def column(**overrides: object) -> dict[str, Any]:
    """Returns a valid column JSON object with `overrides` applied."""
    base = {"name": "c", "logical_type": "int64", "source_type": "bigint", "nullable": True, "null_fraction": 0.0}
    return {**base, **overrides}


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda path: path.name)
def test_example_round_trip(path: Path) -> None:
    profile = load_profile(path.read_text(encoding="utf-8"))
    text = dump_profile(profile)
    assert load_profile(text) == profile
    assert json.loads(text) == json.loads(dump_profile(load_profile(read_json(path))))


def test_minimal_profile_omits_unset_blocks(minimal_profile: dict[str, Any]) -> None:
    profile = load_profile(minimal_profile)
    dumped = json.loads(dump_profile(profile))
    assert set(dumped) == {"spec_version", "created_at", "engine", "privacy", "tables"}
    assert dumped["privacy"] == {
        "min_value_count": 10,
        "extremes": "exact",
        "enumerations": "exact",
        "allow_expression_constraints": False,
    }
    assert dumped["tables"][0]["columns"][0] == minimal_profile["tables"][0]["columns"][0]


def test_quantile_values_keep_their_json_type() -> None:
    stats = {"quantiles": [{"q": 0.5, "value": 4}, {"q": 0.9, "value": 4.5}]}
    parsed = ColumnProfile.model_validate(column(logical_type="float64", source_type="double", numeric=stats))
    assert parsed.numeric is not None and parsed.numeric.quantiles is not None
    assert [type(q.value) for q in parsed.numeric.quantiles] == [int, float]


@pytest.mark.parametrize(
    "overrides",
    [
        {"logical_type": "decimal", "source_type": "decimal(10,2)"},
        {"precision": 10, "scale": 2},
        {"logical_type": "decimal", "precision": 2, "scale": 3},
        {"nullable": False, "null_fraction": 0.1},
        {"null_fraction": 1.5},
        {"logical_type": "array", "children": [column(name="item")]},
        {"logical_type": "map", "children": [column(name="key")]},
        {"logical_type": "struct", "children": []},
        {"logical_type": "struct", "children": [column(), column()]},
        {"children": [column()]},
        {"string": {"length": {"min": 1}}},
        {"logical_type": "string", "numeric": {"min": 1}},
        {"logical_type": "boolean", "boolean": {"true_fraction": 2}},
        {"logical_type": "float64", "numeric": {"histogram": {"edges": [0, 1, 2], "counts": [1]}}},
        {"logical_type": "float64", "numeric": {"histogram": {"edges": [2, 1], "counts": [1]}}},
        {
            "logical_type": "decimal",
            "precision": 4,
            "scale": 1,
            "numeric": {"histogram": {"edges": ["2.0", "1.0"], "counts": [1]}},
        },
        {"collection_length": {"min": 1}},
        {"logical_type": "float64", "numeric": {"histogram": {"edges": [True, 2], "counts": [1]}}},
        {"cardinality": "huge"},
    ],
)
def test_invalid_column_is_rejected(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        ColumnProfile.model_validate(column(**overrides))


@pytest.mark.parametrize(
    "table_overrides",
    [
        {"columns": [column(name="id"), column(name="id")]},
        {"columns": []},
        {"primary_key": {"columns": ["id", "id"], "confidence": 1.0}},
        {"unique_keys": [{"columns": [], "confidence": 1.0}]},
        {"primary_key": {"columns": ["missing"], "confidence": 1.0}},
        {
            "check_constraints": [
                {"kind": "comparison", "left": "id", "operator": "<", "right": "missing", "satisfied_fraction": 1}
            ]
        },
        {"check_constraints": [{"kind": "between", "column": "id", "satisfied_fraction": 1}]},
        {"dependencies": [{"columns": ["id", "id"], "method": "cramers_v", "value": -0.5}]},
        {"dependencies": [{"columns": ["id"], "method": "pearson", "value": 0.5}]},
    ],
)
def test_invalid_table_is_rejected(minimal_profile: dict[str, Any], table_overrides: dict[str, Any]) -> None:
    minimal_profile["tables"][0].update(table_overrides)
    with pytest.raises(ValidationError):
        load_profile(minimal_profile)


def relationship(**overrides: object) -> dict[str, Any]:
    """Returns a valid self-referencing relationship JSON object with `overrides` applied."""
    base = {"child_table": "t", "child_columns": ["id"], "parent_table": "t", "parent_columns": ["id"], "coverage": 1}
    return {**base, **overrides}


@pytest.mark.parametrize(
    "rel",
    [
        relationship(parent_table="missing"),
        relationship(child_columns=["nope"]),
        relationship(parent_columns=["id", "id"]),
        relationship(coverage=1.5),
    ],
)
def test_invalid_relationship_is_rejected(minimal_profile: dict[str, Any], rel: dict[str, Any]) -> None:
    minimal_profile["relationships"] = [rel]
    with pytest.raises(ValidationError):
        load_profile(minimal_profile)


def test_relationship_conditioning_is_k_safe_and_references_published_values(
    minimal_profile: dict[str, Any],
) -> None:
    minimal_profile["spec_version"] = "0.4.0"
    minimal_profile["privacy"] = {"min_value_count": 2}
    minimal_profile["tables"] = [
        {
            "name": "parent",
            "row_count": 4,
            "columns": [
                column(name="id"),
                column(
                    name="segment", logical_type="string", string={"top_values": [{"value": "A", "frequency": 1.0}]}
                ),
            ],
        },
        {
            "name": "child",
            "row_count": 6,
            "columns": [
                column(name="parent_id"),
                column(name="kind", logical_type="string", string={"top_values": [{"value": "x", "frequency": 1.0}]}),
            ],
        },
    ]
    conditioning = {
        "parent_column": "segment",
        "child_column": "kind",
        "cells": [
            {
                "parent_value": "A",
                "parent_count": 4,
                "fan_out": {"mean": 1.5, "stddev": 0.5, "contributing_parents": 4},
                "child_values": [{"value": "x", "count": 6, "parent_count": 4}],
            }
        ],
    }
    minimal_profile["relationships"] = [
        {
            "child_table": "child",
            "child_columns": ["parent_id"],
            "parent_table": "parent",
            "parent_columns": ["id"],
            "coverage": 1,
            "conditioning": conditioning,
        }
    ]

    parsed = load_profile(minimal_profile, strict=True)
    assert parsed.relationships is not None and parsed.relationships[0].conditioning is not None

    mean_only = deepcopy(minimal_profile)
    fan_out = mean_only["relationships"][0]["conditioning"]["cells"][0]["fan_out"]
    fan_out.pop("contributing_parents")
    fan_out.pop("stddev")
    load_profile(mean_only, strict=True)

    for field, value in (("parent_count", 1), ("parent_value", "unpublished")):
        invalid = deepcopy(minimal_profile)
        invalid["relationships"][0]["conditioning"]["cells"][0][field] = value
        with pytest.raises(ValidationError):
            load_profile(invalid, strict=True)


@pytest.mark.parametrize(
    "edit",
    [
        ("child_count", 1),
        ("child_parent_count", 1),
        ("child_value", "unpublished"),
        ("fan_out_extreme", 0),
        ("stddev_without_fan_out_contributors", None),
        ("fan_out_contributors", 1),
        ("too_many_contributors", 5),
        ("duplicate_cell", None),
        ("parent_count_total", 5),
        ("unknown_parent_column", "missing"),
        ("unknown_child_column", "missing"),
    ],
)
def test_invalid_relationship_conditioning_is_rejected(
    minimal_profile: dict[str, Any], edit: tuple[str, object]
) -> None:
    test_relationship_conditioning_is_k_safe_and_references_published_values(minimal_profile)
    cell = minimal_profile["relationships"][0]["conditioning"]["cells"][0]
    name, value = edit
    if name == "child_count":
        cell["child_values"][0]["count"] = value
    elif name == "child_parent_count":
        cell["child_values"][0]["parent_count"] = value
    elif name == "child_value":
        cell["child_values"][0]["value"] = value
    elif name == "fan_out_extreme":
        cell["fan_out"]["min"] = value
    elif name == "stddev_without_fan_out_contributors":
        cell["fan_out"].pop("contributing_parents")
    elif name in {"fan_out_contributors", "too_many_contributors"}:
        cell["fan_out"]["contributing_parents"] = value
    elif name == "duplicate_cell":
        minimal_profile["relationships"][0]["conditioning"]["cells"].append(deepcopy(cell))
    elif name == "parent_count_total":
        cell["parent_count"] = value
    elif name == "unknown_parent_column":
        minimal_profile["relationships"][0]["conditioning"]["parent_column"] = value
    else:
        minimal_profile["relationships"][0]["conditioning"]["child_column"] = value
    with pytest.raises(ValidationError):
        load_profile(minimal_profile, strict=True)


def test_conditioning_rejects_bad_bin_and_unpublished_child_contexts(minimal_profile: dict[str, Any]) -> None:
    test_relationship_conditioning_is_k_safe_and_references_published_values(minimal_profile)
    relationship_data = minimal_profile["relationships"][0]
    relationship_data["conditioning"]["cells"][0] = {
        "parent_bin": {"lower": "0", "upper": "1"},
        "parent_count": 4,
        "fan_out": {"mean": 1.5, "contributing_parents": 4},
    }
    with pytest.raises(ValidationError):
        load_profile(minimal_profile, strict=True)

    for sensitivity in ("free_text", "direct_identifier", "secret"):
        invalid = deepcopy(minimal_profile)
        cell = invalid["relationships"][0]["conditioning"]["cells"][0]
        cell.clear()
        cell.update(
            {
                "parent_value": "A",
                "parent_count": 4,
                "fan_out": {"mean": 1.5, "contributing_parents": 4},
                "child_values": [{"value": "x", "count": 6, "parent_count": 4}],
            }
        )
        invalid["tables"][1]["columns"][1]["semantic"] = {
            "pii_class": "other",
            "sensitivity": sensitivity,
            "confidence": 1,
        }
        with pytest.raises(ValidationError):
            load_profile(invalid, strict=True)

    suppressed = deepcopy(minimal_profile)
    suppressed["privacy"]["enumerations"] = "suppressed"
    with pytest.raises(ValidationError):
        load_profile(suppressed, strict=True)


def test_conditioning_accepts_published_histogram_bins(minimal_profile: dict[str, Any]) -> None:
    test_relationship_conditioning_is_k_safe_and_references_published_values(minimal_profile)
    minimal_profile["tables"][0]["columns"].append(
        column(name="tier", numeric={"histogram": {"edges": ["1", "2", "3"], "counts": [2, 2]}})
    )
    conditioning = minimal_profile["relationships"][0]["conditioning"]
    conditioning["parent_column"] = "tier"
    conditioning["child_column"] = None
    conditioning["cells"] = [
        {"parent_bin": {"lower": "1", "upper": "2"}, "parent_count": 2, "fan_out": {"mean": 1.0}},
        {"parent_bin": {"lower": "2", "upper": "3"}, "parent_count": 2, "fan_out": {"mean": 2.0}},
    ]
    assert load_profile(minimal_profile, strict=True).relationships is not None

    conditioning["cells"][1]["parent_bin"] = {"lower": "1", "upper": "3"}
    with pytest.raises(ValidationError):
        load_profile(minimal_profile, strict=True)


def test_old_profile_versions_still_load(minimal_profile: dict[str, Any]) -> None:
    for version in ("0.2.0", "0.3.0"):
        minimal_profile["spec_version"] = version
        assert load_profile(minimal_profile, strict=True).spec_version == version


def test_duplicate_table_names_are_rejected(minimal_profile: dict[str, Any]) -> None:
    minimal_profile["tables"].append(minimal_profile["tables"][0])
    with pytest.raises(ValidationError):
        load_profile(minimal_profile)


def test_created_at_requires_utc_offset(minimal_profile: dict[str, Any]) -> None:
    minimal_profile["created_at"] = "2026-11-06T12:00:00"
    with pytest.raises(ValidationError):
        Profile.model_validate(minimal_profile)


@pytest.mark.parametrize(
    ("logical_type", "valid", "invalid"),
    [
        ("int64", ["9223372036854775807", "-1", "0"], [9223372036854775807, 1, "1.0", "01", "1e3"]),
        ("uint64", ["18446744073709551615", "0"], [1, "-1", "-0"]),
        ("uint32", [0, 4294967295], [-1, "1"]),
        ("decimal", ["123456789012345678901234567890123456.12", "-0.5", "3", "0.25"], [0.5, 3, "1.", ".5", "NaN"]),
        ("int32", [1, -7], ["1", 1.5, True]),
        ("float64", [1, 1.5], ["1.5", False]),
    ],
)
def test_numeric_literals_follow_logical_type_encoding(
    logical_type: str, valid: list[object], invalid: list[object]
) -> None:
    extra = {"precision": 38, "scale": 2} if logical_type == "decimal" else {}
    for value in valid:
        stats = {"min": value, "max": value, "quantiles": [{"q": 0.5, "value": value}]}
        ColumnProfile.model_validate(column(logical_type=logical_type, numeric=stats, **extra))
    for value in invalid:
        with pytest.raises(ValidationError):
            ColumnProfile.model_validate(column(logical_type=logical_type, numeric={"max": value}, **extra))


def test_decimal_histogram_edges_are_lossless() -> None:
    edges = ["0.10", "12345678901234567890.10", "12345678901234567890.11"]
    histogram = {"edges": edges, "counts": [1, 1]}
    parsed = ColumnProfile.model_validate(
        column(logical_type="decimal", precision=38, scale=2, numeric={"histogram": histogram})
    )
    assert parsed.numeric is not None and parsed.numeric.histogram is not None
    assert parsed.numeric.histogram.edges == edges
    assert parsed.numeric.histogram.sampled is False


@pytest.mark.parametrize(
    ("logical_type", "valid", "invalid"),
    [
        (
            "date",
            ["2026-11-06", "2024-02-29"],
            ["2026-11-06T00:00:00", "11/06/2026", 20261106, "2026-13-45", "2025-02-29"],
        ),
        ("time", ["08:30:00", "08:30:00.123456789"], ["8:30", "08:30:00Z", "24:00:00", "12:61:00"]),
        (
            "timestamp",
            ["2026-11-06T08:30:00Z", "2026-11-06T08:30:00.5-07:00", "2026-11-06T08:30:00+18:00"],
            [
                "2026-11-06T08:30:00",
                "2026-11-06",
                "2026-11-06T08:30:00+18:01",
                "2026-11-06T08:30:00+19:00",
                "2026-02-30T00:00:00Z",
            ],
        ),
        ("timestamp_ntz", ["2026-11-06T08:30:00.000001"], ["2026-11-06T08:30:00Z", "2026-11-06T08:30:00+00:00"]),
    ],
)
def test_temporal_literals_follow_iso_format(logical_type: str, valid: list[object], invalid: list[object]) -> None:
    for value in valid:
        ColumnProfile.model_validate(column(logical_type=logical_type, temporal={"min": value}))
    for value in invalid:
        with pytest.raises(ValidationError):
            ColumnProfile.model_validate(column(logical_type=logical_type, temporal={"min": value}))


@pytest.mark.parametrize(
    ("value", "kind", "expected"),
    [
        ("2024-02-04T16:27:43Z", LogicalType.TIMESTAMP, datetime(2024, 2, 4, 16, 27, 43, tzinfo=timezone.utc)),
        (
            "2024-02-04T16:27:43.7Z",
            LogicalType.TIMESTAMP,
            datetime(2024, 2, 4, 16, 27, 43, 700000, tzinfo=timezone.utc),
        ),
        (
            "2024-02-04T16:27:43.791Z",
            LogicalType.TIMESTAMP,
            datetime(2024, 2, 4, 16, 27, 43, 791000, tzinfo=timezone.utc),
        ),
        (
            "2024-02-04T16:27:43.79144Z",
            LogicalType.TIMESTAMP,
            datetime(2024, 2, 4, 16, 27, 43, 791440, tzinfo=timezone.utc),
        ),
        (
            "2024-02-04T16:27:43.791440Z",
            LogicalType.TIMESTAMP,
            datetime(2024, 2, 4, 16, 27, 43, 791440, tzinfo=timezone.utc),
        ),
        ("2024-02-04T16:27:43", LogicalType.TIMESTAMP_NTZ, datetime(2024, 2, 4, 16, 27, 43)),
        ("2024-02-04T16:27:43.7", LogicalType.TIMESTAMP_NTZ, datetime(2024, 2, 4, 16, 27, 43, 700000)),
        ("2024-02-04T16:27:43.791", LogicalType.TIMESTAMP_NTZ, datetime(2024, 2, 4, 16, 27, 43, 791000)),
        ("2024-02-04T16:27:43.79144", LogicalType.TIMESTAMP_NTZ, datetime(2024, 2, 4, 16, 27, 43, 791440)),
        ("2024-02-04T16:27:43.791440", LogicalType.TIMESTAMP_NTZ, datetime(2024, 2, 4, 16, 27, 43, 791440)),
        ("08:30:00.5", LogicalType.TIME, time(8, 30, 0, 500000)),
        ("2024-02-04", LogicalType.DATE, date(2024, 2, 4)),
    ],
)
def test_parse_temporal_accepts_odd_fraction_lengths(
    value: str, kind: LogicalType, expected: date | time | datetime
) -> None:
    assert parse_temporal(value, kind) == expected


@pytest.mark.parametrize(
    ("raw", "canonical"),
    [
        ("2024-02-04T16:27:43.79144", "2024-02-04T16:27:43.791440"),
        ("2024-02-04T16:27:43.791440", "2024-02-04T16:27:43.791440"),
        ("2024-02-04T16:27:43.000000", "2024-02-04T16:27:43"),
        ("2024-02-04T16:27:43.7Z", "2024-02-04T16:27:43.700000Z"),
        ("2024-02-04T16:27:43", "2024-02-04T16:27:43"),
    ],
)
def test_canonicalize_iso_fraction(raw: str, canonical: str) -> None:
    assert canonicalize_iso_fraction(raw) == canonical


@pytest.mark.parametrize(
    ("constraint", "ok"),
    [
        ({"kind": "range", "column": "id", "min": "0", "max": "99"}, True),
        ({"kind": "range", "column": "id", "min": 0}, False),
        ({"kind": "enumeration", "column": "id", "values": ["1", "2"], "min_value_count": 10}, True),
        ({"kind": "enumeration", "column": "id", "values": [1, 2], "min_value_count": 10}, False),
    ],
)
def test_constraint_literals_follow_column_type(
    minimal_profile: dict[str, Any], constraint: dict[str, Any], ok: bool
) -> None:
    minimal_profile["tables"][0]["check_constraints"] = [{**constraint, "satisfied_fraction": 1.0}]
    if ok:
        load_profile(minimal_profile)
    else:
        with pytest.raises(ValidationError):
            load_profile(minimal_profile)


def test_expression_dialect_defaults_to_spark(minimal_profile: dict[str, Any]) -> None:
    constraint = {"kind": "expression", "expression": "id > 0", "satisfied_fraction": 1.0}
    minimal_profile["tables"][0]["check_constraints"] = [constraint]
    minimal_profile["privacy"] = {"allow_expression_constraints": True}
    table = load_profile(minimal_profile).tables[0]
    assert table.check_constraints is not None
    assert table.check_constraints[0].model_dump()["dialect"] == "spark"


def test_fan_out_quantiles_are_integer_counts(minimal_profile: dict[str, Any]) -> None:
    fan_out = {"min": 0, "max": 3, "mean": 1.0, "quantiles": [{"q": 0.5, "value": 1.5}]}
    minimal_profile["relationships"] = [relationship(fan_out=fan_out)]
    with pytest.raises(ValidationError):
        load_profile(minimal_profile)


@pytest.mark.parametrize(
    ("precision", "scale", "valid", "invalid"),
    [
        (5, 2, ["999.99", "-999.99", "0.5", "0", "12"], ["1000.00", "1.234", "-1000"]),
        (2, 2, ["0.99", "0", "-0.01"], ["1.00", "0.001"]),
        (3, 0, ["999", "-1"], ["1000", "1.5"]),
    ],
)
def test_decimal_literals_fit_precision_and_scale(
    precision: int, scale: int, valid: list[str], invalid: list[str]
) -> None:
    extra = {"logical_type": "decimal", "source_type": f"decimal({precision},{scale})", "precision": precision}
    extra["scale"] = scale
    for value in valid:
        ColumnProfile.model_validate(column(**extra, numeric={"min": value}))
    for value in invalid:
        with pytest.raises(ValidationError):
            ColumnProfile.model_validate(column(**extra, numeric={"min": value}))
