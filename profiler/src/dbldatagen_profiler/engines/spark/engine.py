"""Baseline PySpark profiling engine."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from itertools import combinations
from math import isfinite, sqrt
from typing import Any

import pyspark
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from dbldatagen_profiler.engines.spark.conditioning import condition_relationships, key_columns
from dbldatagen_profiler.model import (
    SPEC_VERSION,
    BooleanStats,
    ColumnProfile,
    DependenceMethod,
    Dependency,
    DistinctCount,
    EngineInfo,
    FanOutStats,
    Histogram,
    KeyCandidate,
    LengthStats,
    LogicalType,
    NumericStats,
    PrivacyPolicy,
    Profile,
    Quantile,
    QuasiIdentifierSet,
    Relationship,
    StringStats,
    TableProfile,
    TemporalStats,
    ValueTreatment,
    canonicalize_iso_fraction,
)
from dbldatagen_profiler.model.profile import QUANTILE_INTERVALS
from dbldatagen_profiler.pii.detect import analyze_table
from dbldatagen_profiler.pii.policy import PiiAction, PiiPolicy


# Spark session is forced to UTC; date_format emits a fixed microsecond fraction so Python
# 3.10 consumers never see Spark's cast-to-string odd-length fractions (e.g. ".79144").
_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"


_VALUE = "__profile_value"
_NUMERIC_TYPES = (
    T.ByteType,
    T.ShortType,
    T.IntegerType,
    T.LongType,
    T.FloatType,
    T.DoubleType,
    T.DecimalType,
)
_TEMPORAL_TYPES = (T.DateType, T.TimestampType)

_INTEGER_BITS: dict[type[T.DataType], int] = {T.ByteType: 7, T.ShortType: 15, T.IntegerType: 31, T.LongType: 63}

# A fixed, deterministic grid gives the sampler useful tail and quartile shape without
# making each aggregate sketch unnecessarily large. Spark documents accuracy as an
# inverse relative-error bound; 10,000 therefore targets 1e-4 rank error.
_QUANTILE_GRID = (0.0, 0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99, 1.0)
_TAIL_QUANTILES = frozenset({0.01, 0.05, 0.95, 0.99})
_QUANTILE_ACCURACY = 10_000
_HISTOGRAM_MAX_DISTINCT = 64

# Pearson pairs are selected in increasing schema-index distance, then by the
# left index. This puts adjacent columns first and caps wide-table aggregate
# growth deterministically instead of constructing every possible pair.
_MAX_PEARSON_PAIRS = 64
_MAX_PEARSON_CORRELATION = 0.999

# Keep wide-table aggregate plans small enough for Spark to optimize and codegen
# efficiently. Each chunk is evaluated independently in schema order.
_AGGREGATE_COLUMNS_PER_CHUNK = 25

# Discovery is deliberately name-led and bounded. Exact verification prevents
# documented-but-false identifiers from becoming keys, while the cap prevents
# wide schemas from producing a quadratic number of Spark jobs.
_MAX_KEY_CANDIDATES = 16
_MAX_COMPOSITE_COLUMNS = 2
_UNIQUE_NAME_CANDIDATES = frozenset({"country", "country_code", "email", "session_token", "sku", "uuid", "valid_from"})


def profile_tables(
    tables: Mapping[str, DataFrame],
    *,
    privacy: PrivacyPolicy | None = None,
    detect_pii: bool = True,
    pii_policy: PiiPolicy | None = None,
) -> Profile:
    """Profiles named Spark DataFrames.

    Args:
        tables: DataFrames keyed by their profile table name.
        privacy: Optional privacy policy applied to emitted literals.
        detect_pii: Whether to detect sensitive semantics and quasi-identifiers (default true).

    Returns:
        A validated profile containing every input table.

    Raises:
        ValueError: If no tables are supplied.
    """
    if not tables:
        raise ValueError("at least one table is required")
    if pii_policy is not None:
        references = {f"{table}.{path}" for table, frame in tables.items() for path in _schema_paths(frame.schema)}
        pii_policy.validate_columns(references)
    policy = privacy or PrivacyPolicy()
    with _utc_session_time_zones(tables.values()):
        analyses = {name: analyze_table(frame) for name, frame in tables.items()} if detect_pii else {}
        profiled_tables = [
            _profile_table(name, frame, policy, analyses.get(name), pii_policy) for name, frame in tables.items()
        ]
        keyed_tables = _discover_keys(tables, profiled_tables)
        relationships = _discover_relationships(tables, keyed_tables, policy)
        published = _suppress_key_literals(keyed_tables, relationships)
        relationships = condition_relationships(tables, published, relationships, policy)
        result = Profile(
            spec_version=SPEC_VERSION,
            created_at=datetime.now(timezone.utc),
            engine=EngineInfo(name="pyspark", version=pyspark.__version__),
            privacy=policy,
            tables=published,
            relationships=relationships or None,
        )
        return Profile.model_validate(result.model_dump(), context={"strict": True})


def profile_dataframe(
    name: str,
    df: DataFrame,
    *,
    privacy: PrivacyPolicy | None = None,
    detect_pii: bool = True,
    pii_policy: PiiPolicy | None = None,
) -> Profile:
    """Profiles one Spark DataFrame.

    Args:
        name: Profile table name.
        df: Spark DataFrame to profile.
        privacy: Optional privacy policy applied to emitted literals.
        detect_pii: Whether to detect sensitive semantics and quasi-identifiers (default true).

    Returns:
        A validated single-table profile.
    """
    return profile_tables({name: df}, privacy=privacy, detect_pii=detect_pii, pii_policy=pii_policy)


def _profile_table(
    name: str,
    df: DataFrame,
    privacy: PrivacyPolicy,
    analysis: tuple[dict[str, Any], list[tuple[list[str], float, int]]] | None,
    pii_policy: PiiPolicy | None,
    aggregate_columns_per_chunk: int = _AGGREGATE_COLUMNS_PER_CHUNK,
) -> TableProfile:
    semantics, quasi_sets = analysis or ({}, [])
    pairs = _pearson_pairs(df)
    pearson_expressions: list[Column] = []
    for pair_index, (_, _, left, right) in enumerate(pairs):
        paired = left.isNotNull() & right.isNotNull()
        paired_left = F.when(paired, left)
        paired_right = F.when(paired, right)
        denominator = F.stddev_samp(paired_left) * F.stddev_samp(paired_right)
        pearson_expressions.extend(
            [
                F.count(F.when(paired, 1)).alias(f"p{pair_index}_support"),
                F.when(denominator != 0, F.covar_samp(paired_left, paired_right) / denominator).alias(
                    f"p{pair_index}_correlation"
                ),
            ]
        )
    values = _with_value_counts(
        df,
        [(f"c{index}", df[field.name], field.dataType) for index, field in enumerate(df.schema.fields)],
        _collect_column_aggregates(df, aggregate_columns_per_chunk),
    )
    if pearson_expressions:
        values.update(_collect_aggregate(df, pearson_expressions))
    row_count = int(values["__row_count"])
    columns = [
        _column_from_aggregate(field, values, index, row_count, privacy, nested=False, df=df)
        for index, field in enumerate(df.schema.fields)
    ]
    protected = [
        _protect_column(column, table=name, path=column.name, semantics=semantics, pii_policy=pii_policy)
        for column in columns
    ]
    quasi = [
        QuasiIdentifierSet(columns=names, unique_fraction=unique, k_anonymity=k) for names, unique, k in quasi_sets
    ]
    dependencies = _dependencies_from_aggregate(pairs, values, privacy)
    return TableProfile(
        name=name,
        row_count=row_count,
        columns=protected,
        dependencies=dependencies or None,
        quasi_identifier_sets=quasi or None,
    )


def _collect_column_aggregates(df: DataFrame, columns_per_chunk: int = _AGGREGATE_COLUMNS_PER_CHUNK) -> dict[str, Any]:
    """Collects bounded aggregate plans in schema order, rescanning ``df`` for each chunk.

    The input is deliberately not cached: materializing every table adds memory and
    lifecycle overhead, while measured scans of the catalog's columnar inputs were faster.
    """
    if columns_per_chunk < 1:
        raise ValueError("columns_per_chunk must be positive")

    values: dict[str, Any] = {}
    fields = df.schema.fields
    for start in range(0, len(fields), columns_per_chunk):
        expressions = ([F.count(F.lit(1)).alias("__row_count")] if start == 0 else []) + [
            expression
            for index, field in enumerate(fields[start : start + columns_per_chunk], start=start)
            for expression in _aggregate_expressions(df[field.name], field.dataType, index)
        ]
        values.update(_collect_aggregate(df, expressions))
    if not fields:
        values.update(_collect_aggregate(df, [F.count(F.lit(1)).alias("__row_count")]))
    return values


def _pearson_pairs(df: DataFrame) -> list[tuple[str, str, Column, Column]]:
    """Returns a deterministic, bounded set of finite numeric/temporal pairs.

    Numeric columns use their double representation. Dates use UTC epoch days;
    timestamps, timestamp-without-time-zone, and times use UTC epoch seconds.
    Non-finite inputs are converted to null before support and correlation are
    computed. Pairs are ordered by schema distance and then left schema index.
    """
    eligible = [
        (index, field.name, field.dataType, _pearson_value(df[field.name], field.dataType))
        for index, field in enumerate(df.schema.fields)
        if isinstance(field.dataType, (*_NUMERIC_TYPES, *_temporal_types())) and not _key_like_name(field.name)
    ]
    ordered = sorted(
        (
            (right_index - left_index, left_index, left_name, right_name, left, right)
            for left_index, left_name, left_type, left in eligible
            for right_index, right_name, right_type, right in eligible
            if left_index < right_index
            and not (isinstance(left_type, _temporal_types()) and isinstance(right_type, _temporal_types()))
        ),
        key=lambda pair: (pair[0], pair[1]),
    )
    return [
        (left_name, right_name, left, right)
        for _, _, left_name, right_name, left, right in ordered[:_MAX_PEARSON_PAIRS]
    ]


def _key_like_name(name: str) -> bool:
    """Returns whether a top-level column name conventionally denotes a key."""
    normalized = name.casefold()
    return normalized in {"id", "key"} or normalized.endswith(("_id", "_key"))


def _key_candidate_name(name: str) -> bool:
    """Returns whether a name is strong enough to justify exact key verification."""
    normalized = name.casefold()
    return (
        _key_like_name(name)
        or normalized in _UNIQUE_NAME_CANDIDATES
        or normalized.endswith(("_code", "_no", "_number", "_sk"))
    )


def _single_key_candidate_name(name: str) -> bool:
    """Returns whether a name is credible without a second key column."""
    normalized = name.casefold()
    return (
        _key_like_name(name)
        or normalized in (_UNIQUE_NAME_CANDIDATES - {"valid_from"})
        or normalized.endswith(("_code", "_sk"))
    )


def _discover_keys(tables: Mapping[str, DataFrame], profiles: list[TableProfile]) -> list[TableProfile]:
    """Discovers a bounded set of exact, non-null single and two-column keys."""
    discovered = []
    for table in profiles:
        frame = tables[table.name]
        if table.row_count == 0:
            discovered.append(table)
            continue
        scalar_names = {
            field.name
            for field in frame.schema.fields
            if not isinstance(
                field.dataType, (T.ArrayType, T.MapType, T.StructType, *_variant_types(), *_spatial_types())
            )
        }
        singles = [
            column.name
            for column in table.columns
            if column.name in scalar_names
            and _single_key_candidate_name(column.name)
            and column.null_fraction == 0.0
            and column.distinct_count is not None
            and column.distinct_count.exact
            and column.distinct_count.value == table.row_count
        ]
        singles.sort(key=lambda name: (_key_priority(table.name, [name]), name))
        singles = singles[:_MAX_KEY_CANDIDATES]
        verified: list[list[str]] = [[name] for name in singles]
        pool = [
            field.name
            for field in frame.schema.fields
            if field.name in scalar_names and _key_candidate_name(field.name) and field.name not in singles
        ][:_MAX_KEY_CANDIDATES]
        remaining = 0 if verified else _MAX_KEY_CANDIDATES
        candidates = sorted(combinations(pool, _MAX_COMPOSITE_COLUMNS), key=_composite_priority)[:remaining]
        if candidates:
            expressions = []
            for index, names in enumerate(candidates):
                present = F.lit(True)
                for name in names:
                    present = present & frame[name].isNotNull()
                expressions.extend(
                    [
                        F.count(F.when(present, 1)).alias(f"k{index}_present"),
                        F.countDistinct(F.struct(*(frame[name] for name in names))).alias(f"k{index}_distinct"),
                    ]
                )
            values = _collect_aggregate(frame, expressions)
            verified.extend(
                list(names)
                for index, names in enumerate(candidates)
                if int(values[f"k{index}_present"]) == table.row_count
                and int(values[f"k{index}_distinct"]) == table.row_count
            )
        verified.sort(key=lambda names: (_key_priority(table.name, names), len(names), names))
        primary = KeyCandidate(columns=verified[0], confidence=1.0) if verified else None
        unique = [KeyCandidate(columns=names, confidence=1.0) for names in verified[1:]]
        discovered.append(table.model_copy(update={"primary_key": primary, "unique_keys": unique or None}))
    return discovered


def _key_priority(table_name: str, columns: list[str]) -> tuple[int, int]:
    singular = _singular_name(table_name)
    normalized = [name.casefold() for name in columns]
    preferred = {"id", "key", f"{singular}_id", f"{singular}_key"}
    if len(columns) == 1 and normalized[0] in preferred:
        rank = 0
    elif len(columns) == 1 and normalized[0].endswith(("_code", "_sk")):
        rank = 1
    else:
        rank = 2
    return (rank, 0 if len(columns) == 1 else 1)


def _composite_priority(columns: tuple[str, ...]) -> tuple[int, tuple[str, ...]]:
    discriminator = any(
        name.casefold() == "valid_from" or name.casefold().endswith(("_no", "_number")) for name in columns
    )
    return (0 if discriminator else 1, columns)


def _singular_name(name: str) -> str:
    normalized = name.casefold()
    if normalized.endswith("ies"):
        return f"{normalized[:-3]}y"
    return normalized.removesuffix("s")


def _discover_relationships(
    tables: Mapping[str, DataFrame], profiles: list[TableProfile], privacy: PrivacyPolicy
) -> list[Relationship]:
    """Discovers exact, type-compatible inclusion dependencies to verified keys.

    All name-matched child candidates of one parent key are verified in one Spark job.
    """
    by_name = {table.name: table for table in profiles}
    relationships = []
    for parent_name, parent_frame in tables.items():
        parent_profile = by_name[parent_name]
        parent_types = {field.name: field.dataType for field in parent_frame.schema.fields}
        parent_keys = ([parent_profile.primary_key] if parent_profile.primary_key else []) + (
            parent_profile.unique_keys or []
        )
        for parent_key in parent_keys:
            candidates = []
            for child_name, child_frame in tables.items():
                if child_name == parent_name:
                    continue
                child_types = {field.name: field.dataType for field in child_frame.schema.fields}
                child_columns = _matching_child_columns(by_name[child_name], parent_name, parent_key.columns)
                if child_columns is not None and all(
                    _relationship_types_compatible(child_types[child], parent_types[parent])
                    for child, parent in zip(child_columns, parent_key.columns, strict=True)
                ):
                    candidates.append((child_name, child_columns))
            if candidates:
                relationships.extend(
                    _verify_relationships(
                        tables, candidates, parent_name, parent_key.columns, parent_profile.row_count, privacy
                    )
                )
    relationships.sort(key=lambda rel: (rel.child_table, rel.child_columns, rel.parent_table, rel.parent_columns))
    return relationships


def _matching_child_columns(child: TableProfile, parent_table: str, parent_columns: list[str]) -> list[str] | None:
    """Returns child columns whose names tie them to the parent key, ignoring bare generic names like `id`."""
    names = [column.name for column in child.columns]
    generic = {"id", "key"}
    if all(name in names for name in parent_columns) and not all(name.casefold() in generic for name in parent_columns):
        return list(parent_columns)
    if len(parent_columns) != 1:
        return None
    parent_column = parent_columns[0].casefold()
    singular = _singular_name(parent_table)
    identities = {f"{singular}_id", f"{singular}_key"} | ({parent_column} - generic)
    parts = parent_column.split("_")
    if len(parts) > 2:
        identities.add("_".join(parts[1:]))
    identities.update(identity.replace("address", "addr") for identity in tuple(identities))
    match = next(
        (
            name
            for name in names
            if any(name.casefold() == identity or name.casefold().endswith(f"_{identity}") for identity in identities)
        ),
        None,
    )
    return [match] if match is not None else None


def _relationship_types_compatible(child: T.DataType, parent: T.DataType) -> bool:
    if child == parent:
        return True
    integral = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)
    return isinstance(child, integral) and isinstance(parent, integral)


def _verify_relationships(
    tables: Mapping[str, DataFrame],
    candidates: list[tuple[str, list[str]]],
    parent_name: str,
    parent_columns: list[str],
    parent_count: int,
    privacy: PrivacyPolicy,
) -> list[Relationship]:
    """Verifies every candidate for one parent key in one Spark job; keeps exact, non-empty inclusions.

    The parent key is a verified non-null unique key, so it has `parent_count` distinct values.
    """
    keys = [f"__k{index}" for index in range(len(parent_columns))]
    tagged = []
    for index, (child_name, child_columns) in enumerate(candidates):
        child = tables[child_name]
        present = F.lit(True)
        for name in child_columns:
            present = present & child[name].isNotNull()
        tagged.append(child.where(present).select(F.lit(index).alias("cand"), *key_columns(child, child_columns, keys)))
    union = tagged[0]
    for frame in tagged[1:]:
        union = union.unionByName(frame)
    parent = tables[parent_name].select(*key_columns(tables[parent_name], parent_columns, keys), F.lit(1).alias("hit"))
    matched = F.col("hit").isNotNull()
    rows = (
        union.groupBy("cand", *keys)
        .agg(F.count(F.lit(1)).alias("n"))
        .join(parent, keys, "left")
        .groupBy("cand")
        .agg(
            F.sum("n").alias("rows"),
            F.sum(F.when(~matched, F.col("n"))).alias("unmatched"),
            F.count(F.when(matched, 1)).alias("keys"),
            F.min(F.when(matched, F.col("n"))).alias("min"),
            F.max(F.when(matched, F.col("n"))).alias("max"),
            F.sum(F.when(matched, F.col("n") * F.col("n"))).alias("squares"),
        )
        .collect()
    )
    relationships = []
    for row in sorted(rows, key=lambda item: item["cand"]):
        if not row["rows"] or row["unmatched"]:
            continue
        child_name, child_columns = candidates[row["cand"]]
        fan_out = None
        if parent_count >= privacy.min_value_count:
            children = int(row["rows"])
            variance = (
                (int(row["squares"]) - children * children / parent_count) / (parent_count - 1)
                if parent_count > 1
                else None
            )
            fan_out = FanOutStats(
                min=int(row["min"]) if int(row["keys"]) == parent_count else 0,
                max=int(row["max"]),
                mean=children / parent_count,
                stddev=sqrt(max(0.0, variance)) if variance is not None else None,
            )
        relationships.append(
            Relationship(
                child_table=child_name,
                child_columns=child_columns,
                parent_table=parent_name,
                parent_columns=parent_columns,
                coverage=1.0,
                confidence=1.0,
                fan_out=fan_out,
            )
        )
    return relationships


def _suppress_key_literals(tables: list[TableProfile], relationships: list[Relationship]) -> list[TableProfile]:
    """Removes exact literals from every discovered key and foreign-key column."""
    references: dict[str, set[str]] = {table.name: set() for table in tables}
    for table in tables:
        for key in ([table.primary_key] if table.primary_key else []) + (table.unique_keys or []):
            references[table.name].update(key.columns)
    for relationship in relationships:
        references[relationship.child_table].update(relationship.child_columns)
        references[relationship.parent_table].update(relationship.parent_columns)
    result = []
    for table in tables:
        columns = []
        for column in table.columns:
            if column.name not in references[table.name]:
                columns.append(column)
                continue
            updates: dict[str, Any] = {}
            if column.numeric is not None:
                updates["numeric"] = column.numeric.model_copy(
                    update={"min": None, "max": None, "quantiles": None, "histogram": None}
                )
            if column.temporal is not None:
                updates["temporal"] = column.temporal.model_copy(update={"min": None, "max": None, "quantiles": None})
            if column.string is not None:
                updates["string"] = column.string.model_copy(update={"top_values": None})
            columns.append(column.model_copy(update=updates) if updates else column)
        result.append(table.model_copy(update={"columns": columns}))
    return result


def _pearson_value(column: Column, data_type: T.DataType) -> Column:
    if isinstance(data_type, T.DateType):
        value = F.datediff(column, F.lit("1970-01-01")).cast("double")
    elif isinstance(data_type, _time_types()):
        value = (F.hour(column) * 3600 + F.minute(column) * 60 + F.second(column)).cast("double")
    elif isinstance(data_type, (*_TEMPORAL_TYPES, *_timestamp_ntz_types())):
        value = column.cast("timestamp").cast("double")
    else:
        value = column.cast("double")
    return F.when(value.isNotNull() & ~F.isnan(value) & (F.abs(value) != float("inf")), value)


def _dependencies_from_aggregate(
    pairs: list[tuple[str, str, Column, Column]],
    values: Mapping[str, Any],
    privacy: PrivacyPolicy,
) -> list[Dependency]:
    dependencies = []
    for index, (left, right, _, _) in enumerate(pairs):
        correlation = _finite_float(values[f"p{index}_correlation"])
        supported = int(values[f"p{index}_support"]) >= privacy.min_value_count
        if supported and correlation is not None and abs(correlation) <= _MAX_PEARSON_CORRELATION:
            dependencies.append(
                Dependency(
                    columns=(left, right), method=DependenceMethod.PEARSON, value=max(-1.0, min(1.0, correlation))
                )
            )
    return dependencies


def _protect_column(
    column: ColumnProfile,
    *,
    table: str,
    path: str,
    semantics: Mapping[str, Any],
    pii_policy: PiiPolicy | None = None,
) -> ColumnProfile:
    updates: dict[str, Any] = {}
    semantic = semantics.get(path)
    reference = f"{table}.{path}" if table else path
    rule = (
        pii_policy.resolve(reference, semantic)[0]
        if pii_policy is not None and semantic is not None
        else (pii_policy.columns.get(reference) if pii_policy is not None else None)
    )
    if semantic is not None:
        updates["semantic"] = semantic
        low_confidence = (
            pii_policy is not None
            and semantic.confidence < pii_policy.min_confidence
            and not pii_policy.has_override(reference, semantic)
        )
        if (
            pii_policy is not None
            and semantic.sensitivity.value in {"direct_identifier", "secret"}
            and rule is not None
            and rule.action in {PiiAction.KEEP, PiiAction.PERTURB}
        ):
            raise ValueError(f"PII policy cannot loosen the spec 0.2.0 privacy floor for {reference!r}")
        # Perturb is substitution-time only; profile-time statistics stay on the given data (like keep).
        protect = semantic.sensitivity.value in {"direct_identifier", "secret"} or (
            rule is not None and not low_confidence and rule.action not in {PiiAction.KEEP, PiiAction.PERTURB}
        )
    else:
        protect = rule is not None and rule.action not in {PiiAction.KEEP, PiiAction.PERTURB}
    if protect:
        if column.numeric is not None:
            updates["numeric"] = column.numeric.model_copy(
                update={"min": None, "max": None, "quantiles": None, "histogram": None}
            )
        if column.temporal is not None:
            updates["temporal"] = column.temporal.model_copy(update={"min": None, "max": None, "quantiles": None})
        if column.string is not None:
            updates["string"] = column.string.model_copy(update={"top_values": None})
    if column.children is not None:
        updates["children"] = [
            _protect_column(
                child,
                table=table,
                path=f"{path}.{child.name}",
                semantics=semantics,
                pii_policy=pii_policy,
            )
            for child in column.children
        ]
    return column.model_copy(update=updates) if updates else column


def _schema_paths(schema: T.StructType) -> Iterator[str]:
    """Yields top-level and nested profile paths from a Spark schema."""

    def descendants(path: str, data_type: T.DataType) -> Iterator[str]:
        yield path
        if isinstance(data_type, T.StructType):
            for field in data_type.fields:
                yield from descendants(f"{path}.{field.name}", field.dataType)
        elif isinstance(data_type, T.ArrayType):
            yield from descendants(f"{path}.element", data_type.elementType)
        elif isinstance(data_type, T.MapType):
            yield from descendants(f"{path}.key", data_type.keyType)
            yield from descendants(f"{path}.value", data_type.valueType)

    for field in schema.fields:
        yield from descendants(field.name, field.dataType)


@contextmanager
def _utc_session_time_zones(frames: Iterable[DataFrame]) -> Iterator[None]:
    """Temporarily configures each input Spark session to use UTC."""
    sessions: list[tuple[SparkSession, str | None]] = []
    seen: set[int] = set()
    key = "spark.sql.session.timeZone"
    try:
        for frame in frames:
            session = frame.sparkSession
            if id(session) in seen:
                continue
            seen.add(id(session))
            sessions.append((session, session.conf.get(key, None)))
            session.conf.set(key, "UTC")
        yield
    finally:
        for session, previous in reversed(sessions):
            if previous is None:
                session.conf.unset(key)
            else:
                session.conf.set(key, previous)


def _aggregate_expressions(column: Column, data_type: T.DataType, index: int) -> list[Column]:
    prefix = f"c{index}"
    if isinstance(data_type, T.MapType):
        distinct_value = F.to_json(F.sort_array(F.map_entries(column)))
    elif isinstance(data_type, (T.StructType, T.ArrayType)):
        distinct_value = F.to_json(column)
    elif isinstance(data_type, (*_variant_types(), *_spatial_types())):
        distinct_value = column.cast("string")
    else:
        distinct_value = column
    expressions = [
        F.count(column).alias(f"{prefix}_non_null"),
        F.countDistinct(distinct_value).alias(f"{prefix}_distinct"),
    ]
    if isinstance(data_type, _NUMERIC_TYPES):
        approximate = column.cast("double")
        expressions.extend(
            [
                F.min(column).alias(f"{prefix}_min"),
                F.max(column).alias(f"{prefix}_max"),
                F.avg(approximate).alias(f"{prefix}_mean"),
                F.stddev_samp(approximate).alias(f"{prefix}_stddev"),
                F.percentile_approx(column, list(_QUANTILE_GRID), _QUANTILE_ACCURACY).alias(f"{prefix}_quantiles"),
            ]
        )
    elif isinstance(data_type, _string_types()):
        length = F.length(column)
        expressions.extend(
            [
                F.min(length).alias(f"{prefix}_length_min"),
                F.max(length).alias(f"{prefix}_length_max"),
                F.avg(length).alias(f"{prefix}_length_mean"),
            ]
        )
    elif isinstance(data_type, _temporal_types()):
        expressions.extend(
            [
                _temporal_extreme_literal(F.min(column), data_type).alias(f"{prefix}_min"),
                _temporal_extreme_literal(F.max(column), data_type).alias(f"{prefix}_max"),
                F.percentile_approx(
                    _temporal_quantile_key(column, data_type), list(_QUANTILE_GRID), _QUANTILE_ACCURACY
                ).alias(f"{prefix}_quantiles"),
            ]
        )
    elif isinstance(data_type, T.BooleanType):
        expressions.append(F.avg(column.cast("double")).alias(f"{prefix}_true_fraction"))
    elif isinstance(data_type, (T.ArrayType, T.MapType)):
        length = F.size(column)
        expressions.extend(
            [
                F.min(length).alias(f"{prefix}_length_min"),
                F.max(length).alias(f"{prefix}_length_max"),
                F.avg(length).alias(f"{prefix}_length_mean"),
                F.stddev_samp(length).alias(f"{prefix}_length_stddev"),
            ]
        )
    return expressions


def _column_from_aggregate(
    field: T.StructField,
    values: Mapping[str, Any],
    index: int,
    value_count: int,
    privacy: PrivacyPolicy,
    *,
    nested: bool,
    df: DataFrame,
) -> ColumnProfile:
    prefix = f"c{index}"
    non_null = int(values[f"{prefix}_non_null"])
    logical_type = _logical_type(field.dataType)
    attributes: dict[str, Any] = {
        "name": field.name,
        "logical_type": logical_type,
        "source_type": field.dataType.simpleString(),
        "nullable": field.nullable,
        "null_fraction": (value_count - non_null) / value_count if value_count else 0.0,
        "distinct_count": DistinctCount(value=int(values[f"{prefix}_distinct"]), exact=True),
    }
    if nested:
        attributes["value_count"] = value_count
    if isinstance(field.dataType, T.DecimalType):
        attributes.update(precision=field.dataType.precision, scale=field.dataType.scale)
    if isinstance(field.dataType, _NUMERIC_TYPES):
        attributes["numeric"] = _numeric_stats(field.dataType, values, prefix, privacy)
    elif isinstance(field.dataType, _string_types()):
        attributes["string"] = StringStats(length=_length_stats(values, prefix, include_stddev=False))
    elif isinstance(field.dataType, _temporal_types()):
        attributes["temporal"] = _temporal_stats(field.dataType, values, prefix, privacy)
    elif isinstance(field.dataType, T.BooleanType) and values.get(f"{prefix}_true_fraction") is not None:
        attributes["boolean"] = BooleanStats(true_fraction=values[f"{prefix}_true_fraction"])
    elif isinstance(field.dataType, (T.ArrayType, T.MapType)):
        attributes["collection_length"] = _length_stats(values, prefix, include_stddev=True)
    if isinstance(field.dataType, (T.StructType, T.ArrayType, T.MapType)):
        nested_df = df if nested else df.select(df[field.name].alias(_VALUE))
        attributes["children"] = _profile_children(nested_df, field, privacy)
    return ColumnProfile(**attributes)


def _profile_children(df: DataFrame, field: T.StructField, privacy: PrivacyPolicy) -> list[ColumnProfile]:
    data_type = field.dataType
    value = df[_VALUE]
    if isinstance(data_type, T.StructType):
        fields = [
            (T.StructField(child.name, child.dataType, child.nullable), value.getField(child.name))
            for child in data_type.fields
        ]
        return _profile_nested_fields(df, fields, privacy)
    if isinstance(data_type, T.ArrayType):
        child_df = df.select(F.explode(value).alias(_VALUE))
        return _profile_nested_fields(
            child_df,
            [(T.StructField("element", data_type.elementType, data_type.containsNull), child_df[_VALUE])],
            privacy,
        )
    if not isinstance(data_type, T.MapType):
        raise TypeError(f"unsupported nested Spark data type: {data_type}")
    exploded = df.select(F.explode(value).alias("key", "value"))
    return _profile_nested_fields(
        exploded,
        [
            (T.StructField("key", data_type.keyType, False), F.col("key")),
            (T.StructField("value", data_type.valueType, data_type.valueContainsNull), F.col("value")),
        ],
        privacy,
    )


def _profile_nested_fields(
    df: DataFrame, children: list[tuple[T.StructField, Column]], privacy: PrivacyPolicy
) -> list[ColumnProfile]:
    """Profiles sibling nested fields with one aggregate and one histogram value-count job per level."""
    expressions: list[Column] = [F.count(F.lit(1)).alias("__row_count")]
    for index, (field, column) in enumerate(children):
        expressions.extend(_aggregate_expressions(column, field.dataType, index))
    values = _with_value_counts(
        df,
        [(f"c{index}", column, field.dataType) for index, (field, column) in enumerate(children)],
        _collect_aggregate(df, expressions),
    )
    row_count = int(values["__row_count"])
    return [
        _column_from_aggregate(
            field,
            values,
            index,
            row_count,
            privacy,
            nested=True,
            df=df.select(column.alias(_VALUE)),
        )
        for index, (field, column) in enumerate(children)
    ]


def _collect_aggregate(df: DataFrame, expressions: list[Column]) -> dict[str, Any]:
    """Collects the single row produced by aggregate expressions."""
    row = df.agg(*expressions).first()
    if row is None:
        raise RuntimeError("Spark aggregate returned no row")
    return row.asDict()


def _with_value_counts(
    df: DataFrame, columns: list[tuple[str, Column, T.DataType]], values: dict[str, Any]
) -> dict[str, Any]:
    """Adds exact sorted (value, count) pairs for low-cardinality integer columns, in one grouped job."""
    eligible = [
        (prefix, column)
        for prefix, column, data_type in columns
        if isinstance(data_type, tuple(_INTEGER_BITS)) and 2 <= values[f"{prefix}_distinct"] <= _HISTOGRAM_MAX_DISTINCT
    ]
    if not eligible:
        return values
    entries = F.explode(
        F.array(*(F.struct(F.lit(prefix).alias("p"), column.cast("long").alias("v")) for prefix, column in eligible))
    )
    rows = df.select(entries.alias("e")).select("e.*").where(F.col("v").isNotNull()).groupBy("p", "v").count()
    counts: dict[str, list[tuple[int, int]]] = {prefix: [] for prefix, _ in eligible}
    for row in sorted(rows.collect(), key=lambda row: (row["p"], row["v"])):
        counts[row["p"]].append((row["v"], row["count"]))
    return {**values, **{f"{prefix}_value_counts": pairs for prefix, pairs in counts.items()}}


def _numeric_stats(
    data_type: T.DataType, values: Mapping[str, Any], prefix: str, privacy: PrivacyPolicy
) -> NumericStats:
    include_extremes = privacy.extremes != ValueTreatment.SUPPRESSED
    histogram = _histogram(values.get(f"{prefix}_value_counts"), data_type, privacy)
    raw_quantiles = None if histogram else _supported_quantiles(values, prefix, privacy)
    if not _exact_quantile_types(raw_quantiles, data_type):
        raw_quantiles = None
    return NumericStats(
        min=_encode_numeric(values.get(f"{prefix}_min"), data_type) if include_extremes else None,
        max=_encode_numeric(values.get(f"{prefix}_max"), data_type) if include_extremes else None,
        mean=_finite_float(values.get(f"{prefix}_mean")),
        stddev=_finite_float(values.get(f"{prefix}_stddev")),
        quantiles=_quantiles(
            raw_quantiles,
            data_type,
            include_extremes,
            values.get(f"{prefix}_min"),
            values.get(f"{prefix}_max"),
        ),
        histogram=histogram,
    )


def _histogram(counts: list[tuple[int, int]] | None, data_type: T.DataType, privacy: PrivacyPolicy) -> Histogram | None:
    """Builds a histogram from exact value counts, merging neighbours until every bin holds k rows.

    Bin edges are the lowest value of each bin plus the highest value of the last bin. When extremes are
    suppressed, the outer edges are widened to the nearest round numbers strictly outside the data.
    """
    if not counts:
        return None
    k = privacy.min_value_count
    bins: list[list[int]] = []
    for value, count in counts:
        if bins and bins[-1][2] < k:
            bins[-1][1:] = [value, bins[-1][2] + count]
        else:
            bins.append([value, value, count])
    if len(bins) > 1 and bins[-1][2] < k:
        _, high, count = bins.pop()
        bins[-1][1:] = [high, bins[-1][2] + count]
    if len(bins) < 2:
        return None
    edges = [low for low, _, _ in bins] + [bins[-1][1]]
    suppressed = privacy.extremes == ValueTreatment.SUPPRESSED
    if suppressed:
        step = 10 ** (len(str(edges[-1] - edges[0])) - 1)
        edges[0], edges[-1] = (edges[0] - 1) // step * step, (edges[-1] // step + 1) * step
        bound = 2 ** _INTEGER_BITS[type(data_type)]
        if edges[0] < -bound or edges[-1] >= bound:
            return None
    return Histogram(
        edges=[_encode_numeric(edge, data_type) for edge in edges],
        counts=[count for _, _, count in bins],
        generalized_outer_edges=suppressed,
    )


def _supported_quantiles(
    values: Mapping[str, Any], prefix: str, privacy: PrivacyPolicy
) -> list[tuple[float, Any]] | None:
    """Returns (q, value) pairs with enough non-null support.

    The core grid needs `min_value_count` rows per core interval; a tail point `q` also needs
    `min_value_count` rows between it and the nearer extreme.
    """
    raw = values.get(f"{prefix}_quantiles")
    support = values.get(f"{prefix}_non_null")
    k = privacy.min_value_count
    if not isinstance(raw, list) or not isinstance(support, int) or support < k * QUANTILE_INTERVALS:
        return None
    pairs = zip(_QUANTILE_GRID, raw, strict=True)
    return [(q, value) for q, value in pairs if q not in _TAIL_QUANTILES or support * min(q, 1 - q) >= k]


def _exact_quantile_types(pairs: list[tuple[float, Any]] | None, data_type: T.DataType) -> bool:
    if pairs is None:
        return True
    if isinstance(data_type, T.DecimalType):
        return all(isinstance(value, Decimal) and value.as_tuple().exponent == -data_type.scale for _, value in pairs)
    if isinstance(data_type, T.LongType):
        return all(isinstance(value, int) and not isinstance(value, bool) for _, value in pairs)
    return True


def _quantiles(
    pairs: list[tuple[float, Any]] | None,
    data_type: T.DataType,
    include_extremes: bool,
    minimum: object,
    maximum: object,
) -> list[Quantile] | None:
    if pairs is None:
        return None
    if not include_extremes:
        pairs = [(q, value) for q, value in pairs if q not in (0.0, 1.0) and value not in (minimum, maximum)]
    encoded = [Quantile(q=q, value=value) for q, raw in pairs if (value := _encode_numeric(raw, data_type)) is not None]
    return encoded or None


def _encode_numeric(value: object, data_type: T.DataType) -> int | float | str | None:
    if value is None:
        return None
    if isinstance(data_type, (T.LongType, T.DecimalType)):
        return str(value) if not isinstance(value, Decimal) else format(value, "f")
    if isinstance(data_type, (T.FloatType, T.DoubleType)):
        return _finite_float(value)
    if isinstance(value, int | float):
        return value
    raise TypeError(f"unexpected numeric value {value!r}")


def _finite_float(value: object) -> float | None:
    if value is None:
        return None
    result = float(str(value))
    # Distributed floating aggregates can differ in the final machine digits as
    # partition results arrive in a different order. Canonicalize beyond Spark's
    # meaningful precision so repeated profiles serialize byte-identically.
    return float(f"{result:.12g}") if isfinite(result) else None


def _length_stats(values: Mapping[str, Any], prefix: str, *, include_stddev: bool) -> LengthStats:
    return LengthStats(
        min=values.get(f"{prefix}_length_min"),
        max=values.get(f"{prefix}_length_max"),
        mean=_finite_float(values.get(f"{prefix}_length_mean")),
        stddev=_finite_float(values.get(f"{prefix}_length_stddev")) if include_stddev else None,
    )


def _temporal_stats(
    data_type: T.DataType, values: Mapping[str, Any], prefix: str, privacy: PrivacyPolicy
) -> TemporalStats:
    include_extremes = privacy.extremes != ValueTreatment.SUPPRESSED
    raw_quantiles = _supported_quantiles(values, prefix, privacy)
    minimum = _encode_temporal(values.get(f"{prefix}_min"), data_type)
    maximum = _encode_temporal(values.get(f"{prefix}_max"), data_type)
    return TemporalStats(
        min=minimum if include_extremes else None,
        max=maximum if include_extremes else None,
        quantiles=_temporal_quantiles(raw_quantiles, data_type, include_extremes, minimum, maximum),
    )


def _temporal_quantile_key(column: Column, data_type: T.DataType) -> Column:
    """Maps temporal values to exact ordered integer keys for percentile_approx."""
    if isinstance(data_type, T.DateType):
        return F.unix_date(column)
    if isinstance(data_type, _time_types()):
        seconds = F.second(column).cast("decimal(16,6)")
        return (F.hour(column) * 3_600_000_000 + F.minute(column) * 60_000_000 + seconds * 1_000_000).cast("long")
    return F.unix_micros(column.cast("timestamp"))


def _temporal_quantiles(
    pairs: list[tuple[float, Any]] | None,
    data_type: T.DataType,
    include_extremes: bool,
    minimum: str | None,
    maximum: str | None,
) -> list[Quantile] | None:
    if pairs is None:
        return None
    encoded = [(q, _encode_temporal_key(int(value), data_type)) for q, value in pairs]
    if not include_extremes:
        encoded = [(q, value) for q, value in encoded if q not in (0.0, 1.0) and value not in (minimum, maximum)]
    return [Quantile(q=q, value=value) for q, value in encoded] or None


def _encode_temporal_key(value: int, data_type: T.DataType) -> str:
    if isinstance(data_type, T.DateType):
        return (date(1970, 1, 1) + timedelta(days=value)).isoformat()
    if isinstance(data_type, _time_types()):
        hours, remainder = divmod(value, 3_600_000_000)
        minutes, remainder = divmod(remainder, 60_000_000)
        seconds, micros = divmod(remainder, 1_000_000)
        return canonicalize_iso_fraction(time(hours, minutes, seconds, micros).isoformat())
    moment = datetime(1970, 1, 1) + timedelta(microseconds=value)
    timespec = "microseconds" if moment.microsecond else "seconds"
    rendered = canonicalize_iso_fraction(moment.isoformat(timespec=timespec))
    return rendered if isinstance(data_type, _timestamp_ntz_types()) else f"{rendered}Z"


def _temporal_extreme_literal(extreme: Column, data_type: T.DataType) -> Column:
    """Formats a min/max temporal aggregate as a canonical ISO string in the UTC session."""
    if isinstance(data_type, (T.DateType, *_time_types())):
        return extreme.cast("string")
    # Timestamp and timestamp_ntz: always six fractional digits from Spark, then strip .000000
    # in Python so whole-second values keep the existing `...:00Z` form.
    return F.date_format(extreme, _TIMESTAMP_FORMAT)


def _encode_temporal(value: object, data_type: T.DataType) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return _encode_temporal_string(value, data_type)
    if isinstance(data_type, T.DateType) and isinstance(value, date) and not isinstance(value, datetime):
        return value.isoformat()
    if isinstance(data_type, _time_types()) and isinstance(value, time):
        return canonicalize_iso_fraction(value.isoformat())
    if not isinstance(value, datetime):
        raise TypeError(f"unexpected temporal value {value!r}")
    if isinstance(data_type, _timestamp_ntz_types()):
        body = value.replace(tzinfo=None)
        timespec = "microseconds" if body.microsecond else "seconds"
        return canonicalize_iso_fraction(body.isoformat(timespec=timespec))
    utc = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    body = utc.replace(tzinfo=None)
    timespec = "microseconds" if body.microsecond else "seconds"
    return f"{canonicalize_iso_fraction(body.isoformat(timespec=timespec))}Z"


def _encode_temporal_string(value: str, data_type: T.DataType) -> str:
    """Encodes a temporal value rendered in the UTC Spark session.

    Fractional seconds are canonicalized to exactly six digits when non-zero (and omitted
    when zero) so profile literals round-trip through Python 3.10 `fromisoformat`.
    """
    rendered = canonicalize_iso_fraction(value.replace(" ", "T"))
    if isinstance(data_type, (*_timestamp_ntz_types(), T.DateType, *_time_types())):
        return rendered
    return rendered if rendered.endswith("Z") else f"{rendered}Z"


def _logical_type(data_type: T.DataType) -> LogicalType:
    mappings: list[tuple[type[T.DataType], LogicalType]] = [
        (T.NullType, LogicalType.NULL),
        (T.BooleanType, LogicalType.BOOLEAN),
        (T.ByteType, LogicalType.INT8),
        (T.ShortType, LogicalType.INT16),
        (T.IntegerType, LogicalType.INT32),
        (T.LongType, LogicalType.INT64),
        (T.FloatType, LogicalType.FLOAT32),
        (T.DoubleType, LogicalType.FLOAT64),
        (T.DecimalType, LogicalType.DECIMAL),
        (T.StringType, LogicalType.STRING),
        *((kind, LogicalType.STRING) for kind in _bounded_string_types()),
        (T.BinaryType, LogicalType.BINARY),
        (T.DateType, LogicalType.DATE),
        *((kind, LogicalType.TIME) for kind in _time_types()),
        (T.TimestampType, LogicalType.TIMESTAMP),
        *((kind, LogicalType.TIMESTAMP_NTZ) for kind in _timestamp_ntz_types()),
        (T.CalendarIntervalType, LogicalType.INTERVAL),
        *((kind, LogicalType.INTERVAL) for kind in _interval_types()),
        (T.StructType, LogicalType.STRUCT),
        (T.ArrayType, LogicalType.ARRAY),
        (T.MapType, LogicalType.MAP),
        *((kind, LogicalType.VARIANT) for kind in _variant_types()),
        *((kind, LogicalType.VARIANT) for kind in _spatial_types()),
    ]
    for spark_type, logical_type in mappings:
        if isinstance(data_type, spark_type):
            return logical_type
    if isinstance(data_type, T.UserDefinedType):
        return _logical_type(data_type.sqlType())
    raise TypeError(f"unsupported Spark data type: {data_type}")


def _timestamp_ntz_types() -> tuple[type[T.DataType], ...]:
    kind = getattr(T, "TimestampNTZType", None)
    return (kind,) if kind is not None else ()


def _interval_types() -> tuple[type[T.DataType], ...]:
    return tuple(
        kind
        for name in ("DayTimeIntervalType", "YearMonthIntervalType")
        if (kind := getattr(T, name, None)) is not None
    )


def _variant_types() -> tuple[type[T.DataType], ...]:
    kind = getattr(T, "VariantType", None)
    return (kind,) if kind is not None else ()


def _temporal_types() -> tuple[type[T.DataType], ...]:
    return (*_TEMPORAL_TYPES, *_time_types(), *_timestamp_ntz_types())


def _bounded_string_types() -> tuple[type[T.DataType], ...]:
    return tuple(kind for name in ("CharType", "VarcharType") if (kind := getattr(T, name, None)) is not None)


def _string_types() -> tuple[type[T.DataType], ...]:
    return (T.StringType, *_bounded_string_types())


def _time_types() -> tuple[type[T.DataType], ...]:
    kind = getattr(T, "TimeType", None)
    return (kind,) if kind is not None else ()


def _spatial_types() -> tuple[type[T.DataType], ...]:
    return tuple(kind for name in ("GeometryType", "GeographyType") if (kind := getattr(T, name, None)) is not None)
