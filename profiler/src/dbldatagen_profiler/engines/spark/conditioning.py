"""Parent-conditioned fan-out for discovered foreign keys.

For each relationship, the engine scores a capped set of parent columns whose values the parent profile already
publishes (string `top_values` or integer histogram bins) and keeps the one with the largest effect that passes a
significance test at the 0.001 level: one-way ANOVA of `log1p(fan-out)` across cells, or a chi-square test of a child
categorical's distinct-parent counts across cells. The log scale and parent counts keep a few heavy parents from
passing as an attribute effect. All statistics come from one Spark aggregate per relationship. Every published cell covers at
least `privacy.min_value_count` parents; child values cover at least that many child rows and distinct parents.
A cell is dropped (its parents fall back to the global fan-out) when fewer than `k` of its parents have children or
one parent holds more than half of its children. `contributing_parents` and `stddev` are published only when at least
`2 * k` parents in the cell have children.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from itertools import pairwise
from math import sqrt
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from dbldatagen_profiler.model import (
    ColumnProfile,
    ConditionedFanOutStats,
    ConditionedValue,
    ConditioningBin,
    ConditioningCell,
    PrivacyPolicy,
    Relationship,
    RelationshipConditioning,
    Sensitivity,
    TableProfile,
    ValueTreatment,
)
from dbldatagen_profiler.model.profile import Scalar


_MAX_PARENT_CANDIDATES = 8
_MAX_CHILD_CANDIDATES = 8
_SIGNIFICANCE_Z = 3.090
_MAX_PARENT_SHARE = 0.5
_MIN_CHILD_COVERAGE = 0.9
_EXCLUDED_SENSITIVITIES = frozenset({Sensitivity.DIRECT_IDENTIFIER, Sensitivity.SECRET, Sensitivity.FREE_TEXT})


@dataclass(frozen=True)
class _Candidate:
    column: ColumnProfile
    selectors: list[str | tuple[Scalar, Scalar]]
    labels: list[str]
    expression: Column


@dataclass
class _Cell:
    parents: int = 0
    children: int = 0
    squares: int = 0
    contributors: int = 0
    largest: int = 0
    logs: float = 0.0
    log_squares: float = 0.0


def condition_relationships(
    frames: Mapping[str, DataFrame],
    tables: list[TableProfile],
    relationships: list[Relationship],
    privacy: PrivacyPolicy,
) -> list[Relationship]:
    """Returns the relationships with `conditioning` added where a published parent attribute is informative.

    Args:
        frames: Source DataFrames keyed by table name.
        tables: Published table profiles (after key literal suppression).
        relationships: Verified relationships.
        privacy: Privacy policy; `min_value_count` is the cell threshold.

    Returns:
        The relationships, each with conditioning when one qualifies.
    """
    by_name = {table.name: table for table in tables}
    return [
        _condition(relationship, frames, by_name[relationship.parent_table], by_name[relationship.child_table], privacy)
        for relationship in relationships
    ]


def _condition(
    relationship: Relationship,
    frames: Mapping[str, DataFrame],
    parent_profile: TableProfile,
    child_profile: TableProfile,
    privacy: PrivacyPolicy,
) -> Relationship:
    parent = frames[relationship.parent_table]
    child = frames[relationship.child_table]
    parents = _candidates(parent, parent_profile, set(relationship.parent_columns), histograms=True)
    parents = parents[:_MAX_PARENT_CANDIDATES]
    if not parents:
        return relationship
    children = (
        _candidates(child, child_profile, set(relationship.child_columns), histograms=False)
        if privacy.enumerations != ValueTreatment.SUPPRESSED
        else []
    )[:_MAX_CHILD_CANDIDATES]
    rows = _aggregate(relationship, parent, child, parents, children)
    conditioning = _choose(rows, parents, children, privacy.min_value_count)
    return relationship.model_copy(update={"conditioning": conditioning}) if conditioning else relationship


def _candidates(frame: DataFrame, profile: TableProfile, keys: set[str], *, histograms: bool) -> list[_Candidate]:
    types = {field.name: field.dataType for field in frame.schema.fields}
    found = []
    for column in profile.columns:
        sensitivity = column.semantic.sensitivity if column.semantic is not None else None
        if column.name in keys or sensitivity in _EXCLUDED_SENSITIVITIES:
            continue
        source = frame[column.name]
        values = [item.value for item in (column.string.top_values or [])] if column.string else []
        histogram = column.numeric.histogram if column.numeric else None
        if values and isinstance(types[column.name], T.StringType):
            expression = F.when(source.isin(values), source)
            found.append(_Candidate(column, list(values), values, expression))
        elif histograms and histogram is not None and _integral(types[column.name]):
            bins = list(pairwise(histogram.edges))
            labels = [str(index) for index in range(len(bins))]
            expression = F.lit(None).cast("string")
            for index in reversed(range(len(bins))):
                lower, upper = int(bins[index][0]), int(bins[index][1])
                inside = (source >= lower) & ((source <= upper) if index == len(bins) - 1 else (source < upper))
                expression = F.when(inside, F.lit(labels[index])).otherwise(expression)
            found.append(_Candidate(column, list(bins), labels, expression))
    found.sort(key=lambda candidate: (len(candidate.labels), candidate.column.name))
    return found


def _integral(data_type: T.DataType) -> bool:
    return isinstance(data_type, (T.ByteType, T.ShortType, T.IntegerType, T.LongType))


def _aggregate(
    relationship: Relationship,
    parent: DataFrame,
    child: DataFrame,
    parents: list[_Candidate],
    children: list[_Candidate],
) -> list[dict[str, Any]]:
    """Runs one grouped aggregate: per-cell fan-out sums plus per-cell child value counts."""
    keys = [f"__k{index}" for index in range(len(relationship.parent_columns))]
    present = F.lit(True)
    for name in relationship.child_columns:
        present = present & child[name].isNotNull()
    linked = child.where(present).select(
        *(child[name].alias(key) for name, key in zip(relationship.child_columns, keys, strict=True)),
        *(candidate.expression.alias(f"__d{index}") for index, candidate in enumerate(children)),
        *(child[candidate.column.name].isNotNull().alias(f"__n{index}") for index, candidate in enumerate(children)),
    )
    cells = F.explode(
        F.array(*(F.struct(F.lit(i).alias("cand"), c.expression.alias("cell")) for i, c in enumerate(parents)))
    )
    parent_cells = parent.select(
        *(parent[name].alias(key) for name, key in zip(relationship.parent_columns, keys, strict=True)),
        cells.alias("pc"),
    ).select(*keys, "pc.cand", "pc.cell")
    fan = linked.groupBy(*keys).agg(F.count(F.lit(1)).alias("fan"))
    parent_rows = (
        parent_cells.join(fan, keys, "left")
        .fillna(0, subset=["fan"])
        .select(
            "cand",
            "cell",
            F.lit(None).cast("int").alias("dcol"),
            F.lit(None).cast("string").alias("dval"),
            F.lit(1).alias("parents"),
            F.col("fan").cast("long").alias("fan"),
            (F.col("fan").cast("long") * F.col("fan").cast("long")).alias("squares"),
            F.when(F.col("fan") > 0, 1).otherwise(0).alias("contributors"),
            F.log1p("fan").alias("logs"),
            (F.log1p("fan") * F.log1p("fan")).alias("log_squares"),
            F.lit(0).cast("long").alias("rows"),
            F.lit(0).alias("hits"),
        )
    )
    frames = [parent_rows]
    if children:
        values = F.explode(
            F.array(
                *(
                    F.struct(F.lit(j).alias("dcol"), F.col(f"__d{j}").alias("dval"), F.col(f"__n{j}").alias("present"))
                    for j in range(len(children))
                )
            )
        )
        child_values = (
            linked.select(*keys, values.alias("cv"))
            .select(*keys, "cv.dcol", "cv.dval", "cv.present")
            .where(F.col("present"))
            .groupBy(*keys, "dcol", "dval")
            .agg(F.count(F.lit(1)).alias("rows"))
        )
        frames.append(
            child_values.join(parent_cells, keys).select(
                "cand",
                "cell",
                "dcol",
                "dval",
                F.lit(0).alias("parents"),
                F.lit(0).cast("long").alias("fan"),
                F.lit(0).cast("long").alias("squares"),
                F.lit(0).alias("contributors"),
                F.lit(0.0).alias("logs"),
                F.lit(0.0).alias("log_squares"),
                F.col("rows").cast("long").alias("rows"),
                F.lit(1).alias("hits"),
            )
        )
    union = frames[0] if len(frames) == 1 else frames[0].unionByName(frames[1])
    grouped = union.groupBy("cand", "cell", "dcol", "dval").agg(
        F.sum("parents").alias("parents"),
        F.sum("fan").alias("fan"),
        F.sum("squares").alias("squares"),
        F.sum("contributors").alias("contributors"),
        F.max("fan").alias("largest"),
        F.sum("logs").alias("logs"),
        F.sum("log_squares").alias("log_squares"),
        F.sum("rows").alias("rows"),
        F.sum("hits").alias("hits"),
    )
    return [row.asDict() for row in grouped.collect()]


def _choose(
    rows: list[dict[str, Any]], parents: list[_Candidate], children: list[_Candidate], k: int
) -> RelationshipConditioning | None:
    """Picks the most informative parent column (ties by candidate order) and builds its k-safe cells."""
    fan: dict[int, dict[str | None, _Cell]] = defaultdict(dict)
    counts: dict[tuple[int, int], dict[str | None, dict[str | None, tuple[int, int]]]] = defaultdict(
        lambda: defaultdict(dict)
    )
    for row in rows:
        if row["dcol"] is None:
            fan[row["cand"]][row["cell"]] = _Cell(
                row["parents"],
                row["fan"],
                row["squares"],
                row["contributors"],
                row["largest"],
                row["logs"],
                row["log_squares"],
            )
        else:
            counts[(row["cand"], row["dcol"])][row["cell"]][row["dval"]] = (row["rows"], row["hits"])
    best: tuple[float, int, int | None] | None = None
    for index in range(len(parents)):
        cells = fan.get(index, {})
        if not any(label is not None and _publishable(cell, k) for label, cell in cells.items()):
            continue
        child_scores = [(_child_effect(counts.get((index, j), {})), j) for j in range(len(children))]
        child_score, child_index = max(child_scores, key=lambda item: (item[0], -item[1]), default=(0.0, None))
        score = max(_fan_out_effect(cells), child_score)
        if score > 0 and (best is None or score > best[0]):
            best = (score, index, child_index if child_score > 0 else None)
    if best is None:
        return None
    _, index, child_index = best
    candidate = parents[index]
    child = children[child_index] if child_index is not None else None
    child_counts = counts.get((index, child_index), {}) if child_index is not None else {}
    published = []
    for selector, label in zip(candidate.selectors, candidate.labels, strict=True):
        cell = fan[index].get(label)
        if cell is None or not _publishable(cell, k):
            continue
        values = _child_values(child_counts.get(label, {}), cell.parents, k) if child else None
        published.append(_cell(candidate, selector, cell, values, k))
    if child is not None and not any(cell.child_values for cell in published):
        child = None
    return RelationshipConditioning(
        parent_column=candidate.column.name,
        child_column=child.column.name if child else None,
        cells=published,
    )


def _fan_out_effect(cells: dict[str | None, _Cell]) -> float:
    """Returns eta squared of `log1p(fan-out)` across cells (residual included) when ANOVA is significant, else 0."""
    groups = [cell for cell in cells.values() if cell.parents]
    parents = sum(cell.parents for cell in groups)
    if len(groups) < 2 or parents <= len(groups):
        return 0.0
    logs = sum(cell.logs for cell in groups)
    total = sum(cell.log_squares for cell in groups) - logs * logs / parents
    between = sum(cell.logs * cell.logs / cell.parents for cell in groups) - logs * logs / parents
    within = total - between
    if between <= 0 or total <= 0:
        return 0.0
    if within > 0:
        statistic = between / (within / (parents - len(groups)))
        if statistic < _chi2_critical(len(groups) - 1):
            return 0.0
    return between / total


def _child_effect(cells: dict[str | None, dict[str | None, tuple[int, int]]]) -> float:
    """Returns Cramer's V squared of child values by cell, on distinct-parent counts, when chi-square is significant."""
    values = sorted({value for counts in cells.values() for value in counts}, key=lambda v: (v is None, v or ""))
    rows = {cell: sum(hits for _, hits in counts.values()) for cell, counts in cells.items()}
    columns = {value: sum(counts.get(value, (0, 0))[1] for counts in cells.values()) for value in values}
    total = sum(rows.values())
    size = min(sum(1 for n in rows.values() if n), sum(1 for n in columns.values() if n))
    if size < 2 or not total:
        return 0.0
    statistic = sum(
        (cells[cell].get(value, (0, 0))[1] - rows[cell] * columns[value] / total) ** 2
        / (rows[cell] * columns[value] / total)
        for cell in cells
        for value in values
        if rows[cell] and columns[value]
    )
    freedom = (sum(1 for n in rows.values() if n) - 1) * (sum(1 for n in columns.values() if n) - 1)
    if statistic < _chi2_critical(freedom):
        return 0.0
    return statistic / (total * (size - 1))


def _chi2_critical(freedom: int) -> float:
    """Returns the Wilson-Hilferty approximation of the chi-square upper 0.001 quantile."""
    scale = 2 / (9 * freedom)
    return float(freedom * (1 - scale + _SIGNIFICANCE_Z * sqrt(scale)) ** 3)


def _child_values(values: dict[str | None, tuple[int, int]], parents: int, k: int) -> list[ConditionedValue] | None:
    """Returns k-safe published child values for a cell when they cover most of the cell's children."""
    total = sum(rows for rows, _ in values.values())
    kept = [
        ConditionedValue(value=value, count=rows, parent_count=hits)
        for value, (rows, hits) in sorted(values.items(), key=lambda item: (item[0] is None, item[0] or ""))
        if value is not None and rows >= k and k <= hits <= parents
    ]
    if not kept or sum(item.count for item in kept) < _MIN_CHILD_COVERAGE * total:
        return None
    return kept


def _publishable(cell: _Cell, k: int) -> bool:
    """Returns whether a cell covers k parents, k of them with children, and no parent dominates its children."""
    return cell.parents >= k and cell.contributors >= k and cell.largest <= _MAX_PARENT_SHARE * cell.children


def _cell(
    candidate: _Candidate,
    selector: str | tuple[Scalar, Scalar],
    cell: _Cell,
    values: list[ConditionedValue] | None,
    k: int,
) -> ConditioningCell:
    mean = cell.children / cell.parents
    detailed = cell.contributors >= 2 * k and cell.parents > 1
    variance = (
        max(0.0, (cell.squares - cell.children * cell.children / cell.parents) / (cell.parents - 1))
        if detailed
        else 0.0
    )
    fan_out = ConditionedFanOutStats(
        mean=mean,
        contributing_parents=cell.contributors if detailed else None,
        stddev=sqrt(variance) if detailed else None,
    )
    if isinstance(selector, tuple):
        return ConditioningCell(
            parent_bin=ConditioningBin(lower=selector[0], upper=selector[1]),
            parent_count=cell.parents,
            fan_out=fan_out,
            child_values=values,
        )
    return ConditioningCell(parent_value=selector, parent_count=cell.parents, fan_out=fan_out, child_values=values)
