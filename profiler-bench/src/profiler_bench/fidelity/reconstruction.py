"""Reconstruction fidelity: how closely synthetic tables match the real tables they imitate.

Marginals, null fractions, and pairwise dependence are computed on bounded seeded samples collected to the driver.
Row counts, null fractions of top-level columns, distinct counts, constraints, keys, and foreign keys are Spark
aggregates over the full tables.

The discriminator sees row values, not relational identities: keys, foreign-key columns, unique or monotonic columns,
and near-unique integer identifiers are left out of its features (their quality has dedicated metrics), and its
train/test split keeps every entity (the rows sharing a foreign-key or primary-key value) in one half. Each foreign
key also gets a discriminator on child rows joined to their parent's non-key columns.
"""

from __future__ import annotations

import itertools
import operator
import os
import re
import zlib
from collections.abc import Mapping, Sequence
from functools import partial, reduce
from typing import Any, Literal

import numpy as np
import pandas as pd
from pyspark.errors import AnalysisException
from pyspark.sql import Column as SparkColumn
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from profiler_bench.catalog.manifest import (
    Check,
    ComparisonCheck,
    EnumerationCheck,
    ForeignKey,
    Manifest,
    RangeCheck,
    Table,
    _check_columns,
)
from profiler_bench.fidelity import stats
from profiler_bench.fidelity.config import MetricsConfig, load_config
from profiler_bench.fidelity.frames import (
    ROW_FRAME,
    Leaf,
    collect,
    identifier,
    leaf_kind,
    quoted,
    require_utc,
    string_features,
)
from profiler_bench.fidelity.scores import (
    CheckScore,
    ColumnScore,
    DiscriminatorScore,
    ForeignKeyScore,
    JoinDiscriminator,
    KeyScore,
    PairScore,
    ReconstructionScore,
    TableReconstruction,
    clamp,
    mean,
    weighted,
)
from profiler_bench.fidelity.truth import load_instance, manifest_of
from profiler_bench.runner.phase_timing import timed


MARGINAL_METRICS = frozenset(
    {"ks", "wasserstein", "tvd", "format", "length_ks", "length_wasserstein", "special_values", "missing"}
)
MIN_DISCRIMINATOR_ROWS = 20
INTEGRAL_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)


def score_reconstruction(
    real: Mapping[str, DataFrame],
    synth: Mapping[str, DataFrame],
    manifest: Manifest,
    *,
    seed: int,
    config: MetricsConfig | None = None,
) -> ReconstructionScore:
    """Scores synthetic tables against the real tables of a catalog dataset.

    Args:
        real: Real DataFrames by table name.
        synth: Synthetic DataFrames by table name; a missing table scores 0.
        manifest: Ground-truth manifest of the real dataset.
        seed: Seed of every sample and random pair draw.
        config: Metrics configuration; defaults to the packaged one.

    Raises:
        ValueError: If the Spark session time zone is not UTC.
    """
    config = config or load_config()
    require_utc(list(real.values()))
    tables = [
        _score_table(table, real, synth, manifest.foreign_keys, seed, config)
        for table in manifest.tables
        if table.name in real
    ]
    return ReconstructionScore(
        dataset=manifest.dataset,
        tier=manifest.tier,
        seed=seed,
        config_version=config.version,
        config_hash=config.hash(),
        tables=tables,
        joins=[
            timed(
                f"cross_table_discriminator:{_fk_label(fk)}",
                "mixed_spark_driver_sklearn",
                partial(_join_discriminator, fk, manifest, real, synth, seed, config),
            )
            for fk in manifest.foreign_keys
            if fk.child_table in real and fk.parent_table in real
        ],
        score=mean([t.score for t in tables]) or 0.0,
    )


def ceiling(
    name: str,
    tier: str,
    *,
    spark: SparkSession,
    structure_seed: int = 0,
    sample_seed: int = 0,
    seed: int = 0,
    config: MetricsConfig | None = None,
) -> ReconstructionScore:
    """Scores two row samples of one dataset structure against each other: the best reconstruction score achievable.

    The stand-in synthetic data shares the structure seed (parameters and vocabularies) and uses sample seed
    `sample_seed + sampling.ceiling_sample_offset`.

    Args:
        name: Dataset name.
        tier: Scale tier.
        spark: Spark session.
        structure_seed: Catalog structure seed of both sides.
        sample_seed: Catalog sample seed of the real side.
        seed: Seed of the metric's sampling.
        config: Metrics configuration; defaults to the packaged one.
    """
    config = config or load_config()
    other = sample_seed + config.sampling.ceiling_sample_offset
    real = load_instance(name, tier, structure_seed=structure_seed, sample_seed=sample_seed, spark=spark)
    stand_in = load_instance(name, tier, structure_seed=structure_seed, sample_seed=other, spark=spark)
    manifest = manifest_of(name, tier, structure_seed=structure_seed)
    return score_reconstruction(real, stand_in, manifest, seed=seed, config=config)


def _score_table(
    truth: Table,
    real: Mapping[str, DataFrame],
    synth: Mapping[str, DataFrame],
    foreign_keys: tuple[ForeignKey, ...],
    seed: int,
    config: MetricsConfig,
) -> TableReconstruction:
    real_df = real[truth.name]
    real_rows, real_columns = timed("table_statistics", "spark", lambda: _column_stats(real_df))
    if truth.name not in synth:
        groups = dict.fromkeys(config.reconstruction_weights, 0.0)
        return TableReconstruction(
            name=truth.name,
            real_rows=real_rows,
            synth_rows=0,
            schema_match=0.0,
            groups=groups,
            weights=dict(config.reconstruction_weights),
            score=0.0,
        )
    synth_full = synth[truth.name]
    real_types = {f.name: f.dataType.simpleString() for f in real_df.schema.fields}
    synth_types = {f.name: f.dataType.simpleString() for f in synth_full.schema.fields}
    good = [name for name, dtype in real_types.items() if synth_types.get(name) == dtype]
    names = set(real_types) | set(synth_types)
    schema_match = len(good) / len(names) if names else 1.0
    # Stats/constraints need matching columns only; collect hashes full synth rows first so a partial schema
    # match does not collapse the sample to distinct values of the surviving columns.
    synth_df = synth_full.select(*(quoted(n) for n in good))
    synth_rows, synth_columns = timed("table_statistics", "spark", lambda: _column_stats(synth_df))
    cap = config.sampling.max_rows
    real_leaves, real_frames = timed(
        "bounded_frame_collect", "mixed_spark_driver", lambda: collect(real_df, truth, real_rows, cap, seed)
    )
    _, synth_frames = timed(
        "bounded_frame_collect", "mixed_spark_driver", lambda: collect(synth_full, truth, synth_rows, cap, seed)
    )
    kinds = {
        leaf.path: leaf_kind(leaf, real_frames[leaf.frame][leaf.path], config.marginal.categorical_max_distinct)
        for leaf in real_leaves
    }
    columns = timed(
        "marginal_scoring",
        "driver_python",
        lambda: [
            _score_leaf(
                leaf,
                kinds[leaf.path],
                real_frames,
                synth_frames,
                real_columns,
                synth_columns,
                real_rows,
                synth_rows,
                config.marginal.top_values,
            )
            for leaf in real_leaves
            if leaf.root in good
        ],
    )
    columns += [
        ColumnScore(path=n, kind="missing", metrics={"missing": 0.0, "null_fraction": 0.0, "distinct": 0.0})
        for n in real_types
        if n not in good
    ]
    row_frame_kinds = {leaf.path: kinds[leaf.path] for leaf in real_leaves if leaf.frame == ROW_FRAME}
    row_frame_kinds |= _derive(real_leaves, kinds, real_frames[ROW_FRAME], synth_frames[ROW_FRAME], config)
    pairs = timed(
        "dependence_scoring",
        "driver_python",
        lambda: _pairs(truth, row_frame_kinds, real_frames[ROW_FRAME], synth_frames[ROW_FRAME], seed, config),
    )
    checks = timed("constraint_scoring", "spark", lambda: _checks(truth, synth_df, set(good)))
    keys = timed("key_scoring", "spark", lambda: _keys(truth, synth_df, set(good)))
    fks = timed(
        "foreign_key_scoring",
        "spark",
        lambda: [_foreign_key(fk, real, synth) for fk in foreign_keys if fk.child_table == truth.name],
    )
    usable = {p: k for p, k in row_frame_kinds.items() if p in synth_frames[ROW_FRAME].columns}
    discriminator = timed(
        "discriminator",
        "driver_sklearn",
        lambda: _discriminator(
            real_frames[ROW_FRAME],
            synth_frames[ROW_FRAME],
            usable,
            {leaf.path: leaf.root for leaf in real_leaves},
            declared_identifiers(truth, foreign_keys),
            real_df.schema,
            _split_columns(truth, foreign_keys, real_frames[ROW_FRAME]),
            seed,
            config,
        ),
    )
    marginal = [mean([v for k, v in c.metrics.items() if k in MARGINAL_METRICS]) for c in columns]
    groups, weights, score = weighted(
        {
            "schema": (schema_match + _ratio(real_rows, synth_rows)) / 2,
            "marginal": mean([m for m in marginal if m is not None]),
            "null_fraction": mean([c.metrics["null_fraction"] for c in columns if "null_fraction" in c.metrics]),
            "distinct": mean([c.metrics["distinct"] for c in columns if "distinct" in c.metrics]),
            "dependence_declared": mean([p.score for p in pairs if p.declared]),
            "dependence_random": mean([p.score for p in pairs if not p.declared]),
            "constraints": mean([c.score for c in checks]),
            "keys": mean([k.score for k in keys]),
            "foreign_keys": mean([f.score for f in fks]),
            "discriminator": discriminator.score if discriminator else None,
        },
        config.reconstruction_weights,
    )
    return TableReconstruction(
        name=truth.name,
        real_rows=real_rows,
        synth_rows=synth_rows,
        schema_match=schema_match,
        columns=columns,
        pairs=pairs,
        checks=checks,
        keys=keys,
        foreign_keys=fks,
        discriminator=discriminator,
        groups=groups,
        weights=weights,
        score=score,
    )


def _derive(
    leaves: list[Leaf], kinds: Mapping[str, str], real: pd.DataFrame, synth: pd.DataFrame, config: MetricsConfig
) -> dict[str, str]:
    """Adds the derived features of every high-cardinality row-level string column to both frames, in place.

    Returns:
        The kind of each derived feature: `#format` is categorical, the rest are judged like any other numbers.
    """
    derived: dict[str, str] = {}
    limit = config.marginal.categorical_max_distinct
    for leaf in leaves:
        if leaf.frame != ROW_FRAME or kinds[leaf.path] != "string":
            continue
        formats = [f.regex for f in leaf.truth.formats] if leaf.truth is not None else []
        for frame in (real, synth):
            if leaf.path in frame.columns:
                for suffix, feature in string_features(frame[leaf.path], formats).items():
                    frame[f"{leaf.path}{suffix}"] = feature
        for suffix in string_features(pd.Series([], dtype=object), formats):
            values = real[f"{leaf.path}{suffix}"].dropna()
            small = suffix == "#format" or values.nunique() <= limit
            derived[f"{leaf.path}{suffix}"] = "categorical" if small else "numeric"
    return derived


def _ratio(a: float, b: float) -> float:
    return (min(a, b) + 1) / (max(a, b) + 1)


def _column_stats(df: DataFrame) -> tuple[int, dict[str, tuple[int, int | None]]]:
    rows = df.count()
    fields = df.schema.fields
    if not fields:
        return rows, {}
    values = ", ".join(f"named_struct('i', {i}, 'v', {_text(f)})" for i, f in enumerate(fields))
    found = {
        r["i"]: (r["present"], r["distinct"])
        for r in df.selectExpr(f"inline(array({values}))")
        .groupBy("i")
        .agg(F.count("v").alias("present"), F.approx_count_distinct("v", 0.01).alias("distinct"))
        .collect()
    }
    return rows, {
        f.name: (found.get(i, (0, 0))[0], found.get(i, (0, 0))[1] if _atomic(f) else None) for i, f in enumerate(fields)
    }


def _text(field: T.StructField) -> str:
    name = identifier(field.name)
    return f"CAST({name} AS STRING)" if _atomic(field) else f"to_json({name})"


def _atomic(field: T.StructField) -> bool:
    return isinstance(field.dataType, T.AtomicType)


def _score_leaf(
    leaf: Leaf,
    kind: str,
    real_frames: Mapping[str, pd.DataFrame],
    synth_frames: Mapping[str, pd.DataFrame],
    real_columns: Mapping[str, tuple[int, int | None]],
    synth_columns: Mapping[str, tuple[int, int | None]],
    real_rows: int,
    synth_rows: int,
    top: int,
) -> ColumnScore:
    real = real_frames[leaf.frame][leaf.path]
    synth_frame = synth_frames.get(leaf.frame)
    synth = synth_frame[leaf.path] if synth_frame is not None else pd.Series([], dtype=object)
    metrics: dict[str, float] = {}
    raw: dict[str, float] = {}
    if kind in ("numeric", "length"):
        _numeric(real, synth, metrics, raw, "")
    else:
        _categorical(real.dropna(), synth.dropna(), metrics, raw, kind, leaf, top)
    if leaf.dtype == "number":
        _specials(real, synth, metrics, raw)
    if leaf.top_level:
        real_null = 1 - real_columns[leaf.root][0] / real_rows if real_rows else 0.0
        synth_null = 1 - synth_columns[leaf.root][0] / synth_rows if synth_rows else 0.0
        _null(real_null, synth_null, metrics, raw)
        real_distinct, synth_distinct = real_columns[leaf.root][1], synth_columns[leaf.root][1]
        if real_distinct is not None and synth_distinct is not None:
            metrics["distinct"] = _ratio(real_distinct, synth_distinct)
            raw.update(real_distinct=real_distinct, synth_distinct=synth_distinct)
    elif kind != "length":
        _null(_null_share(real), _null_share(synth), metrics, raw)
    return ColumnScore(path=leaf.path, kind=kind, metrics=metrics, raw=raw)


def _null_share(values: pd.Series) -> float:
    return float(values.isna().mean()) if len(values) else 0.0


def _null(real: float, synth: float, metrics: dict[str, float], raw: dict[str, float]) -> None:
    metrics["null_fraction"] = clamp(1 - abs(real - synth))
    raw.update(real_null_fraction=real, synth_null_fraction=synth)


def _numeric(real: pd.Series, synth: pd.Series, metrics: dict[str, float], raw: dict[str, float], prefix: str) -> None:
    a, b = stats.finite(real), stats.finite(synth)
    if len(a) == 0:
        return
    ks, w1 = stats.ks_wasserstein(a, b) if len(b) else (1.0, 1.0)
    metrics[f"{prefix}ks"], metrics[f"{prefix}wasserstein"] = 1 - ks, 1 - w1
    raw[f"{prefix}ks"], raw[f"{prefix}wasserstein"] = ks, w1


def _categorical(
    real: pd.Series, synth: pd.Series, metrics: dict[str, float], raw: dict[str, float], kind: str, leaf: Leaf, top: int
) -> None:
    if len(real) == 0:
        return
    if len(synth) == 0:
        metrics["tvd"], raw["tvd"] = 0.0, 1.0
        return
    distance = stats.tvd(real, synth, stats.top_values(real, top))
    metrics["tvd"], raw["tvd"] = 1 - distance, distance
    if leaf.dtype != "string":
        return
    if kind == "string":
        _numeric(real.map(len), synth.map(len), metrics, raw, "length_")
    formats = leaf.truth.formats if leaf.truth is not None else ()
    if formats:
        patterns = [re.compile(f.regex) for f in formats]
        distance = 0.5 * float(np.abs(_format_shares(real, patterns) - _format_shares(synth, patterns)).sum())
        metrics["format"], raw["format"] = 1 - distance, distance


def _format_shares(values: pd.Series, patterns: list[re.Pattern[str]]) -> np.ndarray:
    counts = np.zeros(len(patterns) + 1)
    for value in values.astype(str):
        index = next((i for i, p in enumerate(patterns) if p.fullmatch(value)), len(patterns))
        counts[index] += 1
    return counts / max(len(values), 1)


def _specials(real: pd.Series, synth: pd.Series, metrics: dict[str, float], raw: dict[str, float]) -> None:
    a, b = _special_shares(real), _special_shares(synth)
    if a[1:].sum() == 0 and b[1:].sum() == 0:
        return
    distance = 0.5 * float(np.abs(a - b).sum())
    metrics["special_values"], raw["special_values"] = 1 - distance, distance


def _special_shares(values: pd.Series) -> np.ndarray:
    numbers = pd.to_numeric(values.dropna(), errors="coerce").to_numpy(dtype=np.float64)
    if len(numbers) == 0:
        return np.zeros(4)
    nan, pos, neg = np.isnan(numbers).sum(), (numbers == np.inf).sum(), (numbers == -np.inf).sum()
    return np.array([len(numbers) - nan - pos - neg, nan, pos, neg], dtype=np.float64) / len(numbers)


def _pairs(
    truth: Table, kinds: Mapping[str, str], real: pd.DataFrame, synth: pd.DataFrame, seed: int, config: MetricsConfig
) -> list[PairScore]:
    declared = [(dep.columns, dep.measure) for dep in truth.dependencies if set(dep.columns) <= set(kinds)]
    taken = {frozenset(columns) for columns, _ in declared}
    candidates = [
        pair
        for pair in itertools.combinations(sorted(p for p, k in kinds.items() if k in ("numeric", "categorical")), 2)
        if frozenset(pair) not in taken and "." not in pair[0] + pair[1] and _root(pair[0]) != _root(pair[1])
    ]
    rng = np.random.default_rng([seed, zlib.crc32(truth.name.encode())])
    count = min(config.dependence.random_pairs, len(candidates))
    drawn = [candidates[i] for i in sorted(rng.choice(len(candidates), size=count, replace=False))] if count else []
    random_pairs = [(pair, _measure_for(kinds[pair[0]], kinds[pair[1]])) for pair in drawn]
    random_pairs = [
        ((b, a), m) if m == "correlation_ratio" and kinds[a] == "numeric" else ((a, b), m) for (a, b), m in random_pairs
    ]
    result = _agreement_pairs(truth.name, kinds, real, synth, seed, config.dependence.random_pairs)
    for (columns, measure), is_declared in [*((d, True) for d in declared), *((r, False) for r in random_pairs)]:
        real_value = pair_measure(real, columns, measure, kinds, config)
        present = set(columns) <= set(synth.columns)
        synth_value = pair_measure(synth, columns, measure, kinds, config) if present else None
        score = clamp(1 - abs(real_value - synth_value)) if synth_value is not None else 0.0
        result.append(
            PairScore(
                columns=columns, measure=measure, declared=is_declared, real=real_value, synth=synth_value, score=score
            )
        )
    return result


def _agreement_pairs(
    table: str, kinds: Mapping[str, str], real: pd.DataFrame, synth: pd.DataFrame, seed: int, limit: int
) -> list[PairScore]:
    """Returns the value agreement of seeded pairs of high-cardinality row-level string columns.

    Two such columns can share values (a copied id, two equal UUIDs) without any marginal or derived feature showing
    it. A pair scores the mean of 1 - |exact-equality rate error| and 1 - KS and 1 - normalized Wasserstein-1 of the
    per-row shared-prefix length, real vs synth. `real` and `synth` on the pair are the exact-equality rates.
    """
    strings = sorted(p for p, k in kinds.items() if k == "string" and "." not in p and "#" not in p)
    pairs = list(itertools.combinations(strings, 2))
    if len(pairs) > limit:
        rng = np.random.default_rng([seed, zlib.crc32(f"{table}#agreement".encode())])
        pairs = [pairs[i] for i in sorted(rng.choice(len(pairs), size=limit, replace=False))]
    result = []
    for pair in pairs:
        real_equal, real_prefix = _agreement(real, pair)
        if not set(pair) <= set(synth.columns):
            result.append(
                PairScore(
                    columns=pair, measure="value_agreement", declared=False, real=real_equal, synth=None, score=0.0
                )
            )
            continue
        synth_equal, synth_prefix = _agreement(synth, pair)
        if len(real_prefix) and len(synth_prefix):
            ks, w1 = stats.ks_wasserstein(real_prefix, synth_prefix)
        else:
            ks = w1 = 0.0 if len(real_prefix) == len(synth_prefix) == 0 else 1.0
        score = ((1 - abs(real_equal - synth_equal)) + (1 - ks) + (1 - w1)) / 3
        result.append(
            PairScore(
                columns=pair, measure="value_agreement", declared=False, real=real_equal, synth=synth_equal, score=score
            )
        )
    return result


def _agreement(frame: pd.DataFrame, pair: tuple[str, str]) -> tuple[float, np.ndarray]:
    both = frame[list(pair)].dropna().astype(str)
    left, right = both[pair[0]].tolist(), both[pair[1]].tolist()
    prefix = np.array([len(os.path.commonprefix([a, b])) for a, b in zip(left, right, strict=True)], dtype=np.float64)
    equal = float(np.mean([a == b for a, b in zip(left, right, strict=True)])) if left else 0.0
    return equal, prefix


def _root(path: str) -> str:
    return path.split("#")[0]


def _measure_for(a: str, b: str) -> str:
    if a == b == "numeric":
        return "spearman"
    if a == b == "categorical":
        return "cramers_v"
    return "correlation_ratio"


def pair_measure(
    frame: pd.DataFrame, columns: tuple[str, str], measure: str, kinds: Mapping[str, str], config: MetricsConfig
) -> float:
    """Returns a dependence measure of two sampled columns; numeric columns drop non-finite values.

    Args:
        frame: Sampled values, one column per leaf.
        columns: The two columns; for `correlation_ratio` the first is the conditioning column.
        measure: `pearson`, `spearman`, `cramers_v`, or `correlation_ratio`.
        kinds: Kind of each column: `numeric`, `categorical`, `string`, or `length`.
        config: Metrics configuration.
    """
    x_name, y_name = columns
    pdf = frame[[x_name, y_name]].dropna()
    numeric_x = measure in ("pearson", "spearman") or (measure == "correlation_ratio" and kinds[x_name] == "numeric")
    numeric_y = measure != "cramers_v"
    x = _numbers(pdf[x_name]) if numeric_x else pdf[x_name].astype(str)
    y = _numbers(pdf[y_name]) if numeric_y else pdf[y_name].astype(str)
    keep = x.notna() & y.notna()
    x, y = x[keep], y[keep]
    if len(x) < 2:
        return 0.0
    if measure == "pearson":
        return stats.pearson(x, y)
    if measure == "spearman":
        return stats.spearman(x, y)
    if measure == "cramers_v":
        return stats.cramers_v(x, y)
    return stats.correlation_ratio(x, y, config.dependence.correlation_bins, numeric_x)


def _numbers(values: pd.Series) -> pd.Series:
    numbers = pd.to_numeric(values, errors="coerce").astype(np.float64)
    return numbers.where(np.isfinite(numbers))


def _violated(check: Check, df: DataFrame) -> SparkColumn:
    if isinstance(check, RangeCheck):
        column, dtype = quoted(check.column), df.schema[check.column].dataType
        bad = F.lit(False)
        if check.min is not None:
            bad = bad | (column < F.lit(check.min).cast(dtype))
        if check.max is not None:
            bad = bad | (column > F.lit(check.max).cast(dtype))
        condition = bad
    elif isinstance(check, EnumerationCheck):
        condition = ~quoted(check.column).isin(list(check.values))
    elif isinstance(check, ComparisonCheck):
        condition = ~F.expr(f"`{check.left}` {check.op} `{check.right}`")
    else:
        condition = ~F.expr(check.sql)
    return F.coalesce(condition, F.lit(False))


def _check_label(check: Check) -> str:
    if isinstance(check, RangeCheck):
        return f"range {check.column} in [{check.min}, {check.max}]"
    if isinstance(check, EnumerationCheck):
        return f"enumeration {check.column}"
    if isinstance(check, ComparisonCheck):
        return f"{check.left} {check.op} {check.right}"
    return check.sql


def _checks(truth: Table, df: DataFrame, present: set[str]) -> list[CheckScore]:
    conditions: dict[str, SparkColumn | None] = {}
    for check in truth.checks:
        condition = None
        if set(_check_columns(check)) <= present:
            try:
                condition = _violated(check, df)
                df.select(condition)
            except AnalysisException:
                condition = None
        conditions[_check_label(check)] = condition
    valid = {label: c for label, c in conditions.items() if c is not None}
    counts: dict[str, Any] = {}
    if valid:
        aggregates = [F.count(F.lit(1)).alias("__rows")]
        aggregates += [F.sum(c.cast("long")).alias(f"v{i}") for i, c in enumerate(valid.values())]
        row = df.agg(*aggregates).collect()[0]
        counts = {label: (row[f"v{i}"] or 0, row["__rows"]) for i, label in enumerate(valid)}
    result = [
        CheckScore(
            label=label,
            kind="check",
            score=(1 - counts[label][0] / counts[label][1] if counts[label][1] else 1.0) if label in counts else 0.0,
        )
        for label in conditions
    ]
    for fd in truth.functional_dependencies:
        label = f"{', '.join(fd.determinant)} -> {', '.join(fd.dependent)}"
        result.append(
            CheckScore(
                label=label, kind="functional_dependency", score=_fd_score(fd.determinant, fd.dependent, df, present)
            )
        )
    return result


def _fd_score(determinant: tuple[str, ...], dependent: tuple[str, ...], df: DataFrame, present: set[str]) -> float:
    columns = [*determinant, *dependent]
    if not set(columns) <= present:
        return 0.0
    kept, total = (
        df.dropna(subset=columns)
        .groupBy(*(quoted(c) for c in columns))
        .count()
        .groupBy(*(quoted(c) for c in determinant))
        .agg(F.max("count").alias("kept"), F.sum("count").alias("total"))
        .agg(F.sum("kept"), F.sum("total"))
        .collect()[0]
    )
    return float(kept) / float(total) if total else 1.0


def _keys(truth: Table, df: DataFrame, present: set[str]) -> list[KeyScore]:
    declared: list[tuple[Literal["primary", "unique"], tuple[str, ...]]] = (
        [("primary", truth.primary_key)] if truth.primary_key else []
    )
    declared += [("unique", key) for key in truth.unique_keys]
    usable = [(kind, key) for kind, key in declared if set(key) <= present]
    values: dict[str, Any] = {}
    if usable:
        aggregates = [F.count(F.lit(1)).alias("__rows")]
        for i, (_, key) in enumerate(usable):
            complete = F.lit(True)
            for column in key:
                complete = complete & quoted(column).isNotNull()
            aggregates.append(F.count_distinct(*(quoted(c) for c in key)).alias(f"d{i}"))
            aggregates.append(F.sum(complete.cast("long")).alias(f"p{i}"))
        values = df.agg(*aggregates).collect()[0].asDict()
    result = []
    for kind, key in declared:
        if (kind, key) not in usable:
            result.append(KeyScore(columns=key, kind=kind, score=0.0))
            continue
        i = usable.index((kind, key))
        base = values["__rows"] if kind == "primary" else values[f"p{i}"] or 0
        result.append(KeyScore(columns=key, kind=kind, score=values[f"d{i}"] / base if base else 1.0))
    return result


def _foreign_key(fk: ForeignKey, real: Mapping[str, DataFrame], synth: Mapping[str, DataFrame]) -> ForeignKeyScore:
    label = _fk_label(fk)
    real_coverage, real_fanout = _fanout(fk, real)
    try:
        synth_coverage, synth_fanout = _fanout(fk, synth)
    except (KeyError, AnalysisException):
        return ForeignKeyScore(
            label=label,
            real_coverage=real_coverage,
            synth_coverage=0.0,
            fanout_ks=1.0,
            fanout_wasserstein=1.0,
            score=0.0,
        )
    if real_fanout.empty or synth_fanout.empty:
        ks, w1 = (0.0, 0.0) if real_fanout.empty and synth_fanout.empty else (1.0, 1.0)
    else:
        ks, w1 = stats.ks_wasserstein(
            real_fanout["fanout"].to_numpy(dtype=np.float64),
            synth_fanout["fanout"].to_numpy(dtype=np.float64),
            real_fanout["parents"].to_numpy(dtype=np.float64),
            synth_fanout["parents"].to_numpy(dtype=np.float64),
        )
    integrity = clamp(1 - abs(real_coverage - synth_coverage))
    return ForeignKeyScore(
        label=label,
        real_coverage=real_coverage,
        synth_coverage=synth_coverage,
        fanout_ks=ks,
        fanout_wasserstein=w1,
        score=(integrity + (1 - ks) + (1 - w1)) / 3,
    )


def _fanout(fk: ForeignKey, frames: Mapping[str, DataFrame]) -> tuple[float, pd.DataFrame]:
    keys = list(fk.child_columns)
    child = frames[fk.child_table].select(*(quoted(c) for c in keys)).dropna()
    parent = frames[fk.parent_table].select(
        *(quoted(p).alias(c) for p, c in zip(fk.parent_columns, fk.child_columns, strict=True))
    )
    total = child.count()
    missing = child.join(parent, keys, "left_anti").count()
    fanout: pd.DataFrame = (
        parent.join(child.groupBy(*keys).agg(F.count(F.lit(1)).alias("fanout")), keys, "left")
        .fillna(0, subset=["fanout"])
        .groupBy("fanout")
        .agg(F.count(F.lit(1)).alias("parents"))
        .orderBy("fanout")
        .toPandas()
    )
    return (1.0 - missing / total if total else 1.0), fanout


def declared_identifiers(truth: Table, foreign_keys: Sequence[ForeignKey]) -> set[str]:
    """Returns the top-level columns of `truth` the manifest declares as relational identities or orderings.

    These are primary and unique key columns, columns of every foreign key from or to the table, and columns
    declared unique or monotonic.
    """
    names = {*truth.primary_key, *(c for key in truth.unique_keys for c in key)}
    names |= {c for fk in foreign_keys if fk.child_table == truth.name for c in fk.child_columns}
    names |= {c for fk in foreign_keys if fk.parent_table == truth.name for c in fk.parent_columns}
    return names | {c.name for c in truth.columns if c.unique or c.monotonic}


def _split_columns(truth: Table, foreign_keys: Sequence[ForeignKey], frame: pd.DataFrame) -> list[tuple[str, ...]]:
    """Returns the entity columns of a table's rows for the discriminator's split, largest entities first.

    A child table's entities are its foreign keys (its parents, whose sample-specific values such as a product's
    price its rows repeat), ordered by fewest distinct sampled values; a table without one uses its primary key;
    otherwise rows split by position.
    """
    candidates = [fk.child_columns for fk in foreign_keys if fk.child_table == truth.name]
    candidates = [c for c in dict.fromkeys(candidates) if set(c) <= set(frame.columns)]
    if candidates:
        return sorted(candidates, key=lambda columns: len(frame[list(columns)].drop_duplicates()))
    return [truth.primary_key] if truth.primary_key and set(truth.primary_key) <= set(frame.columns) else []


def _near_unique_integers(schema: T.StructType, frame: pd.DataFrame, share: float) -> set[str]:
    """Returns the integer columns whose sampled values are at least `share` distinct: undeclared identifiers."""
    found = set()
    for field in schema.fields:
        if isinstance(field.dataType, INTEGRAL_TYPES) and field.name in frame.columns:
            values = frame[field.name].dropna()
            if len(values) >= MIN_DISCRIMINATOR_ROWS and values.nunique() >= share * len(values):
                found.add(field.name)
    return found


def _entities(frame: pd.DataFrame, split: Sequence[tuple[str, ...]]) -> list[pd.Series]:
    if not split:
        return [pd.Series(np.arange(len(frame)))]
    return [frame[c[0]] if len(c) == 1 else frame[list(c)].astype(str).agg("\x1f".join, axis=1) for c in split]


def _discriminator(
    real: pd.DataFrame,
    synth: pd.DataFrame,
    kinds: Mapping[str, str],
    roots: Mapping[str, str],
    declared: set[str],
    schema: T.StructType,
    split_by: Sequence[tuple[str, ...]],
    seed: int,
    config: MetricsConfig,
) -> DiscriminatorScore | None:
    """Scores how well a classifier tells the synth rows from the real ones on non-identifier features.

    Args:
        real: Real row frame.
        synth: Synth row frame.
        kinds: Kind of every candidate feature path.
        roots: Top-level column of every leaf path; derived `#` features take the root of their leaf.
        declared: Top-level columns the manifest declares as identifiers, see `declared_identifiers`.
        schema: Real Spark schema, used to find undeclared integer identifiers.
        split_by: Entity columns of the split, see `_split_columns`; empty splits by position. A side whose entities
            leave the fit or test fold empty (a constant synthetic key) splits by position instead: key quality has
            its own metrics.
        seed: Seed of the split and the classifier.
        config: Metrics configuration.
    """
    rows = min(config.sampling.discriminator_rows, len(real), len(synth))
    if rows < MIN_DISCRIMINATOR_ROWS:
        return None
    real, synth = real.iloc[:rows], synth.iloc[:rows]
    settings = config.discriminator
    excluded = declared | _near_unique_integers(schema, real, settings.id_min_distinct_share)
    features = {p: k for p, k in kinds.items() if roots.get(p.split("#")[0], p) not in excluded}
    if not features:
        return None
    encoder_kinds = {p: "numeric" if k in ("numeric", "length") else k for p, k in features.items()}
    encoder = stats.Encoder(real, encoder_kinds, config.marginal.top_values)
    (x_real, categorical), (x_synth, _) = encoder.tree_features(real), encoder.tree_features(synth)
    split = [c for c in split_by if set(c) <= set(real.columns) and set(c) <= set(synth.columns)]
    split = split if len(split) == len(split_by) else []
    by_entity = {
        side: stats.entity_folds(_entities(frame, split), seed) for side, frame in (("real", real), ("synth", synth))
    }
    fallback = [side for side, f in by_entity.items() if not ((f == stats.FIT).any() and (f == stats.TEST).any())]
    by_row = {
        side: stats.entity_folds(_entities(frame, []), seed) for side, frame in (("real", real), ("synth", synth))
    }
    real_folds, synth_folds = (by_row[side] if side in fallback else by_entity[side] for side in ("real", "synth"))
    result = stats.discriminate(
        x_real,
        x_synth,
        categorical,
        (real_folds, synth_folds),
        seed,
        settings.max_iter,
        settings.min_samples_leaf,
        settings.histogram_bins,
    )
    if result is None:
        return None
    return DiscriminatorScore(
        auc=result.auc,
        log_loss=result.log_loss,
        rows=rows,
        n_test=result.n_test,
        histogram=result.histogram,
        features=len(features),
        excluded=sorted(excluded & set(roots.values())),
        split_by=["+".join(c) for c in split],
        split_fallback=fallback,
        score=clamp(1 - abs(result.auc - 0.5) * 2),
    )


def _join_discriminator(
    fk: ForeignKey,
    manifest: Manifest,
    real: Mapping[str, DataFrame],
    synth: Mapping[str, DataFrame],
    seed: int,
    config: MetricsConfig,
) -> JoinDiscriminator:
    """Scores the discriminator on child rows joined to their parent's non-identifier columns, split by entity.

    A synth that keeps both tables' marginals but attaches children to the wrong parents is caught here.
    """
    label = _fk_label(fk)
    tables = {t.name: t for t in manifest.tables}
    try:
        real_df = _joined(fk, tables, real, manifest.foreign_keys)
        synth_df = _joined(fk, tables, synth, manifest.foreign_keys)
        cap = config.sampling.discriminator_rows
        leaves, real_frames = collect(real_df, None, real_df.count(), cap, seed)
        _, synth_frames = collect(synth_df, None, synth_df.count(), cap, seed)
    except (KeyError, AnalysisException):
        return JoinDiscriminator(label=label)
    real_rows, synth_rows = real_frames[ROW_FRAME], synth_frames[ROW_FRAME]
    limit = config.marginal.categorical_max_distinct
    kinds = {leaf.path: leaf_kind(leaf, real_rows[leaf.path], limit) for leaf in leaves if leaf.path in synth_rows}
    child = tables[fk.child_table]
    discriminator = _discriminator(
        real_rows,
        synth_rows,
        kinds,
        {leaf.path: leaf.root for leaf in leaves},
        declared_identifiers(child, manifest.foreign_keys),
        real_df.schema,
        _split_columns(child, manifest.foreign_keys, real_rows),
        seed,
        config,
    )
    return JoinDiscriminator(label=label, discriminator=discriminator)


def _joined(
    fk: ForeignKey, tables: Mapping[str, Table], frames: Mapping[str, DataFrame], foreign_keys: Sequence[ForeignKey]
) -> DataFrame:
    """Returns the child's atomic columns inner-joined to the parent's, named `<parent>:<column>`.

    Parent columns that are identifiers (`declared_identifiers`) are left out. A parent key held by several rows
    (a broken synthetic key) keeps one of them, the least by value, so the join cannot multiply the child rows.
    """
    child, parent = frames[fk.child_table], frames[fk.parent_table]
    hidden = declared_identifiers(tables[fk.parent_table], foreign_keys)
    keys = [f"__fk{i}" for i in range(len(fk.parent_columns))]
    values = [
        quoted(f.name).alias(f"{fk.parent_table}:{f.name}")
        for f in parent.schema.fields
        if _atomic(f) and f.name not in hidden
    ]
    right = parent.select(*(quoted(p).alias(k) for p, k in zip(fk.parent_columns, keys, strict=True)), *values)
    if values:
        right = (
            right.groupBy(*keys).agg(F.min(F.struct(*right.columns[len(keys) :])).alias("__v")).select(*keys, "__v.*")
        )
    else:
        right = right.distinct()
    left = child.select(*(quoted(f.name) for f in child.schema.fields if _atomic(f)))
    condition = reduce(operator.and_, [quoted(c) == F.col(k) for c, k in zip(fk.child_columns, keys, strict=True)])
    return left.join(right, condition, "inner").drop(*keys)


def _fk_label(fk: ForeignKey) -> str:
    return f"{fk.child_table}{list(fk.child_columns)} -> {fk.parent_table}{list(fk.parent_columns)}"
