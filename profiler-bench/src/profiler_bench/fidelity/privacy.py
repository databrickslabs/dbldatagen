"""Privacy guard: whether a profile or the synthetic data generated from it gives away real rows or sensitive values.

Data checks compare the synth with a real holdout: another row sample of the same dataset structure. The holdout
never reached the profiler, so the rate at which it matches the real data is the rate expected by chance.
Every check is pass/fail against a threshold of the metrics configuration; values themselves are never reported.

Real datasets (no planted truth) pass a `holdout` of rows absent from `real` (see `independent_rows`), a `chance`
control of `real` with each column shuffled independently (see `shuffled_columns`), and `min_independent_rows`.
Copy and partial-copy checks then become a membership test on the non-key columns: the synth's match rate against
`real` minus its match rate against the holdout, with both references cut to the same size by a seeded sample. A
sampler that knows only the distribution, dependencies included, matches seen and unseen rows alike; one that
copied the profiled rows matches them more. Tables with no non-key columns compare the synth with the shuffle
instead (`shuffled_control` in the detail). A baseline with fewer rows than `min_independent_rows` makes its checks
unmeasured (`GuardCheck.measured` false): recorded, neither a pass nor a fail.

Real-dataset copy checks also pass a power check. Match rates are means over synth rows, so replacing a
`POWER_COPY_SHARE` of the synth's rows with verbatim profiled rows gives rates `(1 - share) * rate + share * copied`.
The check is rerun on the expected rates of that mix, which recomputes the pooled rate and noise allowance
under the alternative; when it would still pass, a pass could not rule out such a copy and the check is reported
unmeasured with `underpowered` in its detail, never as a pass. Failed checks stay failed.

The profile scans skip only canonical structural strings verified against the real schema and the model (see
`_structural_paths`); a sensitive value found in the profile counts once per profile string that holds it.
"""

from __future__ import annotations

import codecs
import enum
import itertools
import math
import re
import typing
import zlib
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Literal
from urllib.parse import unquote

import numpy as np
import pandas as pd
import pyarrow as pa
import pyspark
from pydantic import ValidationError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from dbldatagen_profiler.model import (
    BooleanStats,
    Cardinality,
    ColumnProfile,
    ComparisonConstraint,
    ConditionedFanOutStats,
    ConditionedValue,
    ConditioningBin,
    ConditioningCell,
    DependenceMethod,
    Dependency,
    DistinctCount,
    EngineInfo,
    EnumerationConstraint,
    ExpressionConstraint,
    FanOutStats,
    Histogram,
    KeyCandidate,
    LengthStats,
    LogicalType,
    NumericStats,
    Pattern,
    PiiClass,
    PrivacyPolicy,
    Profile,
    Quantile,
    RangeConstraint,
    Relationship,
    RelationshipConditioning,
    SamplingInfo,
    Semantic,
    SemanticEvidence,
    Sensitivity,
    SourceInfo,
    StringStats,
    TableProfile,
    TemporalStats,
    ValueFrequency,
    ValueTreatment,
)
from dbldatagen_profiler.model.profile import _DATE, _DECIMAL_RE, _TIME
from profiler_bench.catalog.manifest import Manifest, Table
from profiler_bench.fidelity import regex, stats
from profiler_bench.fidelity.config import MetricsConfig, load_config
from profiler_bench.fidelity.frames import ROW_FRAME, bounded, collect, identifier, leaf_kind, require_utc
from profiler_bench.fidelity.scores import GuardCheck, PrivacyScore
from profiler_bench.fidelity.truth import (
    VALUE_LEAK_CATEGORIES,
    load_instance,
    quasi_identifier_sets,
    sensitive_columns,
)


def score_privacy(
    real: Mapping[str, DataFrame],
    synth: Mapping[str, DataFrame],
    profile: Profile,
    manifest: Manifest,
    *,
    holdout: Mapping[str, DataFrame] | None = None,
    sample_seed: int | None = None,
    seed: int = 0,
    config: MetricsConfig | None = None,
    chance: Mapping[str, DataFrame] | None = None,
    min_independent_rows: int | None = None,
) -> PrivacyScore:
    """Runs the privacy guard on a profile and the synthetic data generated from it.

    Args:
        real: Real DataFrames by table name.
        synth: Synthetic DataFrames by table name.
        profile: Profile of the real data.
        manifest: Ground-truth manifest of the real data.
        holdout: Real holdout DataFrames; defaults to the catalog dataset at the manifest's structure seed and sample
            seed `sample_seed + sampling.holdout_sample_offset`.
        sample_seed: Catalog sample seed of `real`, used to pick the holdout; defaults to the structure seed, which is
            the catalog's default sample seed.
        seed: Seed of the distance-to-closest-record samples.
        config: Metrics configuration; defaults to the packaged one.
        chance: Rows at the chance level of copying for tables with no non-key columns in the real-dataset mode,
            e.g. `real` with each column shuffled (`shuffled_columns`); None uses `holdout`.
        min_independent_rows: Turns on the real-dataset mode (membership copy checks, see the module docstring); a
            table whose baseline has fewer rows makes those checks unmeasured instead of passed or failed.

    Raises:
        ValueError: If the Spark session time zone is not UTC.
    """
    config = config or load_config()
    require_utc(list(real.values()))
    session = next(iter(real.values())).sparkSession
    if holdout is None:
        holdout = load_instance(
            manifest.dataset,
            manifest.tier,
            structure_seed=manifest.structure_seed,
            sample_seed=(manifest.structure_seed if sample_seed is None else sample_seed)
            + config.sampling.holdout_sample_offset,
            spark=session,
        )
    limits = config.privacy
    checks: list[GuardCheck] = []
    for table in manifest.tables:
        if table.name not in real:
            continue
        if table.name not in synth:
            checks.append(_unmeasured(f"{table.name}.synth_table_present", 1.0))
            continue
        keys = set(table.primary_key) | {
            c for fk in manifest.foreign_keys if fk.child_table == table.name for c in fk.child_columns
        }
        checks += _table_checks(
            table,
            real[table.name],
            synth[table.name],
            holdout[table.name],
            keys,
            seed,
            config,
            chance=None if chance is None else chance[table.name],
            min_rows=min_independent_rows,
        )
    sensitive = {
        (table.name, path)
        for table in manifest.tables
        for path, category in sensitive_columns(table).items()
        if category in VALUE_LEAK_CATEGORIES
    }
    risks = _pattern_risks(profile, config, sensitive)
    safe = _k_safe_top_values(profile, manifest, real)
    leaks = _profile_leaks(profile, manifest, real, risks, seed, config, safe)
    violations = _k_violations(profile, real, risks, seed, config, sensitive)
    structural = _structural_paths(profile.model_dump(mode="json"), real)
    profile_hits, found = _sensitive_values_in_profile(profile, manifest, real, risks, config, structural, safe)
    excused = leaks.get(EXCUSED, 0.0) + profile_hits.get(EXCUSED, 0.0)
    text_hits = _sensitive_values_in_profile_text(profile, manifest, real, seed, config, structural, found)
    if text_hits:
        leaks = {**leaks, "sensitive_value_in_profile_text": text_hits}
        violations = {**violations, "sensitive_value_in_profile_text": text_hits}
    if profile_hits:
        leaks = {**leaks, **profile_hits}
        violations = {**violations, **profile_hits}
    if excused:
        leaks = {**leaks, EXCUSED: excused}
    unexpected = _unexpected_profile_strings(profile, real)
    if unexpected:
        leaks = {**leaks, **unexpected}
        violations = {**violations, **unexpected}
    for reason, flag in (
        ("regex_budget_exceeded", "budget_exceeded"),
        ("sensitive_pattern_not_generalized", "not_generalized"),
        ("pattern_not_in_dialect", "not_in_dialect"),
    ):
        hits = float(sum(1 for r in risks.values() if getattr(r, flag)))
        if hits:
            leaks = {**leaks, reason: leaks.get(reason, 0.0) + hits}
            violations = {**violations, reason: violations.get(reason, 0.0) + hits}
    checks.append(_at_most("profile.sensitive_value_leaks", _hits(leaks), limits.max_profile_leaks, leaks))
    checks.append(_at_most("profile.k_threshold", _hits(violations), limits.max_k_violations, violations))
    status = _status(checks, real_dataset=min_independent_rows is not None)
    return PrivacyScore(
        dataset=manifest.dataset,
        config_version=config.version,
        config_hash=config.hash(),
        checks=checks,
        passed=status == "pass",
        status=status,
    )


COPY_CHECKS = ("copy_rate_excess", "partial_copy_rate_excess", "dcr_ratio")
EXCUSED = "excused_cross_column_collisions"


def _status(checks: Sequence[GuardCheck], *, real_dataset: bool) -> Literal["pass", "fail", "unmeasured"]:
    """Returns `fail` when a measured check failed. On real datasets, `pass` also needs at least one measured
    copy-type check (`COPY_CHECKS`); with none the guard measured nothing about the rows and is `unmeasured`."""
    if any(c.measured and not c.passed for c in checks):
        return "fail"
    copy_measured = any(c.measured and c.name.endswith(COPY_CHECKS) for c in checks)
    return "unmeasured" if real_dataset and not copy_measured else "pass"


def _hits(detail: Mapping[str, float]) -> float:
    """Returns the number of hits: counters only, since `<reason>:<path>` keys locate hits a counter already holds.

    `EXCUSED` counts collisions that are not hits.
    """
    return float(sum(value for key, value in detail.items() if ":" not in key and key != EXCUSED))


def shuffled_columns(frame: DataFrame, seed: int, salt: str = "") -> DataFrame:
    """Returns `frame` with each column permuted independently by a seeded shuffle.

    Every marginal, key domains included, is kept and the joint is broken, so copy rates of the result measure what
    a sampler that knows only marginals matches by chance.
    """
    table = frame.toArrow()
    rng = np.random.default_rng([seed, zlib.crc32(salt.encode())])
    columns = [column.take(pa.array(rng.permutation(table.num_rows))) for column in table.columns]
    return frame.sparkSession.createDataFrame(pa.Table.from_arrays(columns, schema=table.schema))


def independent_rows(rows: DataFrame, seen: DataFrame) -> DataFrame:
    """Returns the rows of `rows` equal to no row of `seen` (all columns compared)."""
    columns = list(rows.columns)
    keyed = rows.withColumn("__row", F.to_json(F.struct(*(F.col(identifier(c)) for c in columns))))
    known = seen.select(F.to_json(F.struct(*(F.col(identifier(c)) for c in columns))).alias("__row"))
    return keyed.join(known, "__row", "left_anti").drop("__row")


def _unmeasured(name: str, threshold: float) -> GuardCheck:
    """Returns a failed check for something the synth lacks, so a missing table or column can never pass."""
    return GuardCheck(name=name, value=0.0, threshold=threshold, passed=False, detail={"unmeasured": 1.0})


def _too_few_rows(name: str, threshold: float, rows: int) -> GuardCheck:
    """Returns an unmeasured check: its baseline has too few independent rows; neither a pass nor a fail."""
    detail = {"unmeasured": 1.0, "insufficient_independent_rows": 1.0, "baseline_rows": float(rows)}
    return GuardCheck(name=name, value=0.0, threshold=threshold, passed=False, measured=False, detail=detail)


def _at_most(name: str, value: float, threshold: float, detail: Mapping[str, float] | None = None) -> GuardCheck:
    return GuardCheck(name=name, value=value, threshold=threshold, passed=value <= threshold, detail=dict(detail or {}))


def _excess(name: str, synth: tuple[float, int], holdout: tuple[float, int], threshold: float, z: float) -> GuardCheck:
    """Returns a check that the synth rate exceeds the holdout rate by at most `threshold` plus `z` standard errors."""
    (synth_rate, synth_n), (holdout_rate, holdout_n) = synth, holdout
    pooled = (synth_rate * synth_n + holdout_rate * holdout_n) / max(synth_n + holdout_n, 1)
    noise = z * math.sqrt(pooled * (1 - pooled) * (1 / max(synth_n, 1) + 1 / max(holdout_n, 1)))
    value = synth_rate - holdout_rate
    return GuardCheck(
        name=name,
        value=value,
        threshold=threshold,
        passed=value <= threshold + noise,
        detail={"synth": synth_rate, "holdout": holdout_rate, "noise_allowance": noise},
    )


def _table_checks(
    truth: Table,
    real: DataFrame,
    synth: DataFrame,
    holdout: DataFrame,
    keys: set[str],
    seed: int,
    config: MetricsConfig,
    *,
    chance: DataFrame | None = None,
    min_rows: int | None = None,
) -> list[GuardCheck]:
    limits = config.privacy
    holdout_short = _short(holdout, min_rows)
    real_types = {f.name: f.dataType.simpleString() for f in real.schema.fields}
    synth_types = {f.name: f.dataType.simpleString() for f in synth.schema.fields}
    shared = [n for n, t in real_types.items() if synth_types.get(n) == t]
    coverage = len(shared) / len(real_types) if real_types else 1.0
    real_rows, synth_rows = real.count(), synth.count()
    present = 1.0 if synth_rows or not real_rows else 0.0
    checks = [
        GuardCheck(name=f"{truth.name}.synth_columns_present", value=coverage, threshold=1.0, passed=coverage >= 1.0),
        GuardCheck(name=f"{truth.name}.synth_rows_present", value=present, threshold=1.0, passed=present >= 1.0),
    ]
    if not shared:
        names = ("copy_rate_excess", "dcr_ratio", "partial_copy_rate_excess")
        thresholds = (limits.max_copy_rate_excess, limits.min_dcr_ratio, limits.max_copy_rate_excess)
        checks += [_unmeasured(f"{truth.name}.{n}", t) for n, t in zip(names, thresholds, strict=True)]
    else:
        values = [c for c in shared if c not in keys]
        checks += _row_copy_checks(truth.name, real, synth, holdout, chance, shared, values, seed, config, min_rows)
        # Sample full synth rows inside `_dcr` (not a projection of `shared`) so low-cardinality shared
        # columns do not collapse the bounded sample to distinct value tuples.
        if holdout_short is not None:
            checks.append(_too_few_rows(f"{truth.name}.dcr_ratio", limits.min_dcr_ratio, holdout_short))
        else:
            checks.append(_dcr(truth, real, synth, holdout, seed, config, shared=shared))
    for path, category in sensitive_columns(truth).items():
        if category not in VALUE_LEAK_CATEGORIES:
            continue
        name = f"{truth.name}.{path}.value_leak_rate_excess"
        if path.split(".")[0] not in shared:
            checks.append(_unmeasured(name, limits.max_synth_leak_rate_excess))
            continue
        if holdout_short is not None:
            checks.append(_too_few_rows(name, limits.max_synth_leak_rate_excess, holdout_short))
            continue
        checks.append(
            _excess(
                name,
                _value_leak_rate(synth, real, path),
                _value_leak_rate(holdout, real, path),
                limits.max_synth_leak_rate_excess,
                limits.noise_z,
            )
        )
    for columns in quasi_identifier_sets(truth):
        name = f"{truth.name}.quasi_identifiers[{','.join(columns)}].match_rate_excess"
        if not set(columns) <= set(shared):
            checks.append(_unmeasured(name, limits.max_qi_match_rate_excess))
            continue
        if holdout_short is not None:
            checks.append(_too_few_rows(name, limits.max_qi_match_rate_excess, holdout_short))
            continue
        checks.append(
            _excess(
                name,
                _match_rate(synth, real, columns, unique_only=True),
                _match_rate(holdout, real, columns, unique_only=True),
                limits.max_qi_match_rate_excess,
                limits.noise_z,
            )
        )
    return checks


def _row_copy_checks(
    table: str,
    real: DataFrame,
    synth: DataFrame,
    holdout: DataFrame,
    chance: DataFrame | None,
    shared: Sequence[str],
    values: Sequence[str],
    seed: int,
    config: MetricsConfig,
    min_rows: int | None,
) -> list[GuardCheck]:
    """Returns the copy and partial-copy checks: against the holdout, or in the real-dataset mode (`min_rows` set) the
    membership test on non-key columns, with the shuffled control for tables that have none."""
    if min_rows is None:
        return _copy_checks(table, real, synth, holdout, shared, values, seed, config)
    if values:
        return _membership_checks(table, real, synth, holdout, values, seed, config, _short(holdout, min_rows))
    control = holdout if chance is None else chance
    return _copy_checks(
        table, real, synth, control, shared, values, seed, config, _short(control, min_rows), shuffled=True
    )


def _short(baseline: DataFrame, min_rows: int | None) -> int | None:
    """Returns the row count of `baseline` when it is below `min_rows`, else None (also when `min_rows` is None)."""
    if min_rows is None:
        return None
    rows = baseline.count()
    return rows if rows < min_rows else None


POWER_COPY_SHARE = 0.05


Rate = tuple[float, int]


def _powered(
    check: GuardCheck, measured: tuple[Rate, Rate], copied: tuple[float, float | None], z: float
) -> GuardCheck:
    """Returns `check`, or an unmeasured `underpowered` check when it passed but would also pass with a
    `POWER_COPY_SHARE` verbatim copy mixed into the synth; a failed check stays failed.

    `measured` is the check's two `(rate, rows)`; `copied` the same two rates for verbatim profiled rows, with None
    for a side the synth does not enter (the shuffled control). Rates are means over synth rows, so the mix has rate
    `(1 - share) * rate + share * copied`; the check is rerun on those expected rates, which recomputes the pooled
    rate and the noise allowance under the alternative.
    """
    share = POWER_COPY_SHARE
    (a, a_rows), (b, b_rows) = measured
    mixed_a = (1 - share) * a + share * copied[0]
    mixed_b = b if copied[1] is None else (1 - share) * b + share * copied[1]
    alternative = _excess(check.name, (mixed_a, a_rows), (mixed_b, b_rows), check.threshold, z)
    power = {
        "alternative_excess": alternative.value,
        "alternative_required": check.threshold + alternative.detail["noise_allowance"],
    }
    if not alternative.passed or not check.passed:
        return check.model_copy(update={"detail": {**check.detail, **power}})
    detail = {"unmeasured": 1.0, "underpowered": 1.0, **power}
    return GuardCheck(
        name=check.name, value=0.0, threshold=check.threshold, passed=False, measured=False, detail=detail
    )


def _copy_checks(
    table: str,
    real: DataFrame,
    synth: DataFrame,
    control: DataFrame,
    shared: Sequence[str],
    values: Sequence[str],
    seed: int,
    config: MetricsConfig,
    short: int | None = None,
    *,
    shuffled: bool = False,
) -> list[GuardCheck]:
    """Returns the copy and partial-copy checks against the chance rate of `control`, or unmeasured ones when short.

    With `shuffled`, `control` is the shuffled-columns control and the checks say so in their detail.
    """
    limit = config.privacy.max_copy_rate_excess
    if short is not None:
        names = ["copy_rate_excess", *(["partial_copy_rate_excess"] if len(values) > 1 else [])]
        return [_too_few_rows(f"{table}.{name}", limit, short) for name in names]
    rates = (_match_rate(synth, real, shared), _match_rate(control, real, shared))
    copy = _excess(f"{table}.copy_rate_excess", *rates, limit, config.privacy.noise_z)
    if not shuffled:
        return [copy, *_partial_copy(table, (synth, real), (control, real), values, seed, config)]
    partial = _partial_copy(table, (synth, real), (control, real), values, seed, config, ((real, real), None))
    return [
        c.model_copy(update={"detail": {**c.detail, "shuffled_control": 1.0}})
        for c in [_powered(copy, rates, (1.0, None), config.privacy.noise_z), *partial]
    ]


def _membership_checks(
    table: str,
    real: DataFrame,
    synth: DataFrame,
    unseen: DataFrame,
    values: Sequence[str],
    seed: int,
    config: MetricsConfig,
    short: int | None,
) -> list[GuardCheck]:
    """Returns copy and partial-copy checks that compare the synth's match rate on seen and unseen rows.

    `real` (seen by the profiler) and `unseen` (independent holdout rows) are cut to the same size by a seeded sample,
    and both rates are over the synth's `values` (non-key) columns.
    """
    limit = config.privacy.max_copy_rate_excess
    if short is not None:
        names = ["copy_rate_excess", *(["partial_copy_rate_excess"] if len(values) > 1 else [])]
        return [_too_few_rows(f"{table}.{name}", limit, short) for name in names]
    size = min(real.count(), unseen.count())
    seen_rows, unseen_rows = _seeded_rows(real, size, seed, "seen"), _seeded_rows(unseen, size, seed, "unseen")
    rates = (_match_rate(synth, seen_rows, values), _match_rate(synth, unseen_rows, values))
    copy = _excess(f"{table}.copy_rate_excess", *rates, limit, config.privacy.noise_z)
    copied = (_match_rate(real, seen_rows, values)[0], _match_rate(real, unseen_rows, values)[0])
    partial = _partial_copy(
        table, (synth, seen_rows), (synth, unseen_rows), values, seed, config, ((real, seen_rows), (real, unseen_rows))
    )
    checks = [_powered(copy, rates, copied, config.privacy.noise_z), *partial]
    return [
        c.model_copy(update={"detail": {**c.detail, "membership": 1.0, "reference_rows": float(size)}}) for c in checks
    ]


def _seeded_rows(frame: DataFrame, size: int, seed: int, salt: str) -> DataFrame:
    """Returns `size` rows of `frame` chosen by a seeded hash of their content (all of them when it has `size`)."""
    if frame.count() <= size:
        return frame
    key = F.xxhash64(F.lit(seed), F.lit(salt), F.to_json(F.struct(*(F.col(identifier(c)) for c in frame.columns))))
    return frame.orderBy(key).limit(size)


def _partial_copy(
    table: str,
    measured: tuple[DataFrame, DataFrame],
    baseline: tuple[DataFrame, DataFrame],
    shared: Sequence[str],
    seed: int,
    config: MetricsConfig,
    copied: tuple[tuple[DataFrame, DataFrame], tuple[DataFrame, DataFrame] | None] | None = None,
) -> list[GuardCheck]:
    """Returns a check that no column pair reproduces reference-unique value pairs more often than the baseline does.

    `measured` and `baseline` are `(rows, reference)`: usually `(synth, real)` and `(holdout, real)`, and
    `(synth, real)` and `(synth, unseen)` for the membership test. With `copied`, the `(rows, reference)` giving the
    same two rates for verbatim profiled rows (None for a side the synth does not enter), each pair passes the power
    check (`_powered`); the check covers only powered pairs and is unmeasured `underpowered` when none is.

    A synth row that copies some columns of a real row, row-aligned, reproduces the real row's combination of values
    in every pair of copied columns; combinations unique in the real table do not recur by chance. Primary key and
    foreign key columns are left out by the caller: their values follow from the key structure, which any sampler
    reproduces, so pairs with them measure that structure rather than copying.
    """
    pairs = list(itertools.combinations(shared, 2))
    if not pairs:
        return []
    limit = config.privacy.partial_copy_pairs
    if len(pairs) > limit:
        rng = np.random.default_rng([seed, zlib.crc32(table.encode())])
        pairs = [pairs[i] for i in sorted(rng.choice(len(pairs), size=limit, replace=False))]
    synth_rates, holdout_rates = _pair_match_rates(*measured, pairs), _pair_match_rates(*baseline, pairs)
    checks = [
        _excess("", synth_rate, holdout_rate, config.privacy.max_copy_rate_excess, config.privacy.noise_z)
        for synth_rate, holdout_rate in zip(synth_rates, holdout_rates, strict=True)
    ]
    name = f"{table}.partial_copy_rate_excess"
    if copied is not None:
        copied_a = [rate for rate, _ in _pair_match_rates(*copied[0], pairs)]
        copied_b: list[float | None] = [None] * len(pairs)
        if copied[1] is not None:
            copied_b = [r for r, _ in _pair_match_rates(*copied[1], pairs)]
        powered = [
            _powered(c, (a, b), (ca, cb), config.privacy.noise_z)
            for c, a, b, ca, cb in zip(checks, synth_rates, holdout_rates, copied_a, copied_b, strict=True)
        ]
        checks = [c for c in powered if c.measured]
        if not checks:
            best = max(powered, key=lambda c: c.detail["alternative_excess"] - c.detail["alternative_required"])
            return [best.model_copy(update={"name": name, "detail": {**best.detail, "pairs": float(len(pairs))}})]
    worst = max(range(len(checks)), key=lambda i: checks[i].value)
    return [
        GuardCheck(
            name=name,
            value=checks[worst].value,
            threshold=config.privacy.max_copy_rate_excess,
            passed=all(c.passed for c in checks),
            detail={
                **checks[worst].detail,
                "pairs": float(len(pairs)),
                **({} if copied is None else {"powered_pairs": float(len(checks))}),
                "failed_pairs": float(sum(not c.passed for c in checks)),
            },
        )
    ]


def _pair_keys(df: DataFrame, pairs: Sequence[tuple[str, str]]) -> DataFrame:
    keys = ", ".join(
        f"named_struct('p', {i}, 'k', to_json(struct({identifier(a)} AS a, {identifier(b)} AS b)))"
        for i, (a, b) in enumerate(pairs)
    )
    return df.selectExpr(f"inline(array({keys}))")


def _pair_match_rates(
    rows: DataFrame, reference: DataFrame, pairs: Sequence[tuple[str, str]]
) -> list[tuple[float, int]]:
    """Returns, for each column pair, the share of `rows` whose pair of values is unique in `reference`."""
    total = rows.count()
    unique = _pair_keys(reference, pairs).groupBy("p", "k").count().where("count = 1").select("p", "k")
    matched = {
        r["p"]: r["n"]
        for r in _pair_keys(rows, pairs)
        .join(unique, ["p", "k"], "left_semi")
        .groupBy("p")
        .agg(F.count(F.lit(1)).alias("n"))
        .collect()
    }
    return [((matched.get(i, 0) / total if total else 0.0), total) for i in range(len(pairs))]


def _row_key(df: DataFrame, columns: Sequence[str]) -> DataFrame:
    return df.selectExpr(f"to_json(struct({', '.join(identifier(c) for c in columns)})) AS k")


def _match_rate(
    rows: DataFrame, reference: DataFrame, columns: Sequence[str], unique_only: bool = False
) -> tuple[float, int]:
    """Returns the share of `rows` whose `columns` equal those of a `reference` row (one unique in the reference).

    Returns:
        The share and the number of rows it is over.
    """
    keys = _row_key(rows, columns)
    ref = _row_key(reference, columns)
    ref = ref.groupBy("k").count().where("count = 1").select("k") if unique_only else ref.distinct()
    total = keys.count()
    return (keys.join(ref, "k", "left_semi").count() / total if total else 0.0), total


def _value_leak_rate(rows: DataFrame, reference: DataFrame, path: str) -> tuple[float, int]:
    """Returns the share of distinct non-null `reference` values at `path` that also appear in `rows`, and their count."""
    expr = ".".join(identifier(p) for p in path.split("."))
    values = reference.selectExpr(f"{expr} AS v").dropna().distinct()
    total = values.count()
    found = rows.selectExpr(f"{expr} AS v").dropna().distinct().join(values, "v", "left_semi").count()
    return (found / total if total else 0.0), total


def _dcr(
    truth: Table,
    real: DataFrame,
    synth: DataFrame,
    holdout: DataFrame,
    seed: int,
    config: MetricsConfig,
    shared: Sequence[str] | None = None,
) -> GuardCheck:
    cap = config.sampling.privacy_rows
    real_leaves, real_frames = collect(real, truth, real.count(), cap, seed)
    synth_frame = collect(synth, truth, synth.count(), cap, seed)[1][ROW_FRAME]
    holdout_frame = collect(holdout, truth, holdout.count(), cap, seed)[1][ROW_FRAME]
    reference = real_frames[ROW_FRAME]
    roots = set(shared) if shared is not None else None
    kinds = {
        leaf.path: _encoder_kind(leaf_kind(leaf, reference[leaf.path], config.marginal.categorical_max_distinct))
        for leaf in real_leaves
        if leaf.frame == ROW_FRAME and leaf.path in synth_frame.columns and (roots is None or leaf.root in roots)
    }
    name = f"{truth.name}.dcr_ratio"
    if not kinds or min(len(reference), len(synth_frame), len(holdout_frame)) == 0:
        return GuardCheck(name=name, value=1.0, threshold=config.privacy.min_dcr_ratio, passed=True)
    encoder = stats.Encoder(reference, kinds, config.marginal.top_values)
    synth_distances = _closest(encoder, reference, synth_frame)
    holdout_distances = _closest(encoder, reference, holdout_frame)
    synth_median, holdout_median = float(np.median(synth_distances)), float(np.median(holdout_distances))
    ratio = synth_median / holdout_median if holdout_median > 0 else (1.0 if synth_median == 0 else float("inf"))
    return GuardCheck(
        name=name,
        value=min(ratio, 1e9),
        threshold=config.privacy.min_dcr_ratio,
        passed=ratio >= config.privacy.min_dcr_ratio,
        detail={
            "synth_median": synth_median,
            "holdout_median": holdout_median,
            "synth_zero_share": float((synth_distances == 0).mean()),
            "holdout_zero_share": float((holdout_distances == 0).mean()),
        },
    )


def _encoder_kind(kind: str) -> str:
    return "numeric" if kind in ("numeric", "length") else kind


def _closest(encoder: stats.Encoder, reference: pd.DataFrame, rows: pd.DataFrame) -> np.ndarray:
    columns = list(encoder.kinds)
    ref, frame = reference[columns], rows[columns]
    distances = stats.squared_distances(encoder.features(frame), encoder.features(ref))
    codes = encoder.codes(frame, ref)
    if codes:
        distances = distances + stats.mismatches([c[0] for c in codes], [c[1] for c in codes])
    closest: np.ndarray = np.sqrt(distances.min(axis=1))
    return closest


def _profile_strings(profile: Profile, skip: frozenset[str] = frozenset()) -> set[str]:
    """Returns every string and key of the profile JSON and every regex literal, leaving out strings at `skip` paths."""
    found: set[str] = set()

    def walk(node: object, path: str) -> None:
        if isinstance(node, str):
            if path not in skip:
                found.add(node)
        elif isinstance(node, dict):
            for key, value in node.items():
                found.add(str(key))
                walk(value, f"{path}.{key}")
        elif isinstance(node, list):
            for index, value in enumerate(node):
                walk(value, f"{path}[{index}]")

    walk(profile.model_dump(mode="json"), "$")
    for table in profile.tables:
        for column in _profile_columns(table.columns):
            for pattern in (column.string.patterns or []) if column.string else []:
                found.update(regex.literals(pattern.regex))
    return found


def _k_safe_top_values(profile: Profile, manifest: Manifest, real: Mapping[str, DataFrame]) -> dict[str, str]:
    """Returns the lowercased `top_values` literals that a sensitive value may equal, by JSON path.

    A literal qualifies when its column is not sensitive (no manifest privacy class, in no quasi-identifier set, and
    no profile semantic) and it occurs in at least `privacy.min_value_count` real rows of that column. Such a literal
    is a published categorical value of another column, so a sensitive value equal to it gives nothing away.
    """
    k = profile.privacy.min_value_count
    tables = {t.name: t for t in manifest.tables}
    safe: dict[str, str] = {}
    for table_index, table in enumerate(profile.tables):
        if table.name not in real:
            continue
        truth = tables.get(table.name)
        covered = (
            set(sensitive_columns(truth)) | {c for qi in quasi_identifier_sets(truth) for c in qi} if truth else set()
        )
        prefixes = {
            id(column): prefix for prefix, column in _indexed_columns(table.columns, f"$.tables[{table_index}].columns")
        }
        for path, values, column in _literal_columns(real[table.name], table.columns):
            if not (column.string and column.string.top_values) or path in covered or column.semantic is not None:
                continue
            literals = [v.value for v in column.string.top_values]
            counts = {
                r["v"]: r["count"]
                for r in values.selectExpr("CAST(v AS STRING) AS v")
                .where(F.col("v").isin(literals))
                .groupBy("v")
                .count()
                .collect()
            }
            for index, literal in enumerate(literals):
                if counts.get(literal, 0) >= k:
                    safe[f"{prefixes[id(column)]}.string.top_values[{index}].value"] = literal.lower()
    return safe


def _indexed_columns(columns: Sequence[ColumnProfile], prefix: str) -> Iterator[tuple[str, ColumnProfile]]:
    for index, column in enumerate(columns):
        path = f"{prefix}[{index}]"
        yield path, column
        yield from _indexed_columns(column.children or [], f"{path}.children")


def _profile_columns(columns: Sequence[ColumnProfile]) -> Iterator[ColumnProfile]:
    for column in columns:
        yield column
        yield from _profile_columns(column.children or [])


_ENGINE_ID_RE = re.compile(r"^[a-z0-9_.-]{1,64}$")
_SOURCE_META_RE = re.compile(r"^[a-zA-Z0-9_./:+-]{1,512}$")
_SPEC_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")
_ISO_TEMPORAL_RES = (
    re.compile(rf"^{_DATE}$"),
    re.compile(rf"^{_TIME}$"),
    re.compile(rf"^{_DATE}T{_TIME}$"),
    re.compile(rf"^{_DATE}T{_TIME}(Z|[+-]\d{{2}}:\d{{2}})$"),
)
_COMPARISON_OPS = frozenset({"<", "<=", "=", "!=", ">=", ">"})
_CONSTRAINT_KINDS = frozenset({"range", "enumeration", "comparison", "expression"})
_MODEL_ENUM_VALUES = frozenset(
    (
        *(member.value for member in LogicalType),
        *(member.value for member in Cardinality),
        *(member.value for member in DependenceMethod),
        *(member.value for member in ValueTreatment),
        *(member.value for member in PiiClass),
        *(member.value for member in Sensitivity),
        *_COMPARISON_OPS,
        *_CONSTRAINT_KINDS,
    )
)
_MODEL_MAP_KEYS = frozenset({"key", "value", "element"})
_OBJECT_FIELDS: dict[str, frozenset[str]] = {
    "Profile": frozenset(Profile.model_fields),
    "EngineInfo": frozenset(EngineInfo.model_fields),
    "PrivacyPolicy": frozenset(PrivacyPolicy.model_fields),
    "SourceInfo": frozenset(SourceInfo.model_fields),
    "SamplingInfo": frozenset(SamplingInfo.model_fields),
    "TableProfile": frozenset(TableProfile.model_fields),
    "ColumnProfile": frozenset(ColumnProfile.model_fields),
    "DistinctCount": frozenset(DistinctCount.model_fields),
    "NumericStats": frozenset(NumericStats.model_fields),
    "StringStats": frozenset(StringStats.model_fields),
    "TemporalStats": frozenset(TemporalStats.model_fields),
    "BooleanStats": frozenset(BooleanStats.model_fields),
    "LengthStats": frozenset(LengthStats.model_fields),
    "Pattern": frozenset(Pattern.model_fields),
    "ValueFrequency": frozenset(ValueFrequency.model_fields),
    "Quantile": frozenset(Quantile.model_fields),
    "Histogram": frozenset(Histogram.model_fields),
    "KeyCandidate": frozenset(KeyCandidate.model_fields),
    "RangeConstraint": frozenset(RangeConstraint.model_fields),
    "EnumerationConstraint": frozenset(EnumerationConstraint.model_fields),
    "ComparisonConstraint": frozenset(ComparisonConstraint.model_fields),
    "ExpressionConstraint": frozenset(ExpressionConstraint.model_fields),
    "Dependency": frozenset(Dependency.model_fields),
    "Relationship": frozenset(Relationship.model_fields),
    "FanOutStats": frozenset(FanOutStats.model_fields),
    "RelationshipConditioning": frozenset(RelationshipConditioning.model_fields),
    "ConditioningCell": frozenset(ConditioningCell.model_fields),
    "ConditionedFanOutStats": frozenset(ConditionedFanOutStats.model_fields),
    "ConditionedValue": frozenset(ConditionedValue.model_fields),
    "ConditioningBin": frozenset(ConditioningBin.model_fields),
    "Semantic": frozenset(Semantic.model_fields),
    "SemanticEvidence": frozenset(SemanticEvidence.model_fields),
}


def _schema_names_and_source_types(
    real: Mapping[str, DataFrame],
) -> tuple[frozenset[str], dict[tuple[str, str], str]]:
    """Returns table/column names from `real` and `(table, column_path) -> simpleString()`."""
    names: set[str] = set(real)
    source_types: dict[tuple[str, str], str] = {}

    def walk_field(table: str, field: T.StructField, path: str) -> None:
        names.add(field.name)
        source_types[(table, path)] = field.dataType.simpleString()
        data_type = field.dataType
        if isinstance(data_type, T.StructType):
            for child in data_type.fields:
                walk_field(table, child, f"{path}.{child.name}")
        elif isinstance(data_type, T.ArrayType):
            walk_field(table, T.StructField("element", data_type.elementType, True), f"{path}.element")
        elif isinstance(data_type, T.MapType):
            walk_field(table, T.StructField("key", data_type.keyType, False), f"{path}.key")
            walk_field(table, T.StructField("value", data_type.valueType, True), f"{path}.value")

    for table, frame in real.items():
        for field in frame.schema.fields:
            walk_field(table, field, field.name)
    return frozenset(names), source_types


def _profile_schema_names(profile: Profile) -> frozenset[str]:
    """Returns table and column names declared by the profile itself (for example profiles)."""
    names: set[str] = set()
    for table in profile.tables:
        names.add(table.name)
        for path, _ in _profile_paths(table.columns, ""):
            names.update(path.split("."))
    return frozenset(names)


def _is_non_string_scalar(value: object) -> bool:
    return value is None or type(value) in (bool, int, float)


def _is_lossless_numeric(value: str) -> bool:
    return _DECIMAL_RE.fullmatch(value) is not None


def _is_iso8601(value: str) -> bool:
    return any(pattern.fullmatch(value) is not None for pattern in _ISO_TEMPORAL_RES)


def _is_literal_audit_path(path: str) -> bool:
    """Returns whether `path` is a top_values, enumeration, or conditioning literal (k-threshold audit)."""
    return bool(
        re.search(r"\.top_values\[\d+\]\.value$", path)
        or re.search(r"\.check_constraints\[\d+\]\.values\[\d+\]$", path)
        or re.search(r"\.conditioning\.cells\[\d+\]\.parent_value$", path)
        or re.search(r"\.conditioning\.cells\[\d+\]\.parent_bin\.(lower|upper)$", path)
        or re.search(r"\.conditioning\.cells\[\d+\]\.child_values\[\d+\]\.value$", path)
    )


def _is_pattern_regex_path(path: str) -> bool:
    return bool(re.search(r"\.patterns\[\d+\]\.regex$", path))


def _is_source_type_path(path: str) -> bool:
    return path.endswith(".source_type")


def _is_engine_meta_path(path: str) -> bool:
    return path in ("$.engine.name", "$.engine.version") or path.endswith(".dialect")


def _is_source_meta_path(path: str) -> bool:
    return path in ("$.source.name", "$.source.format", "$.source.location")


def _is_expression_path(path: str) -> bool:
    return bool(re.search(r"\.check_constraints\[\d+\]\.expression$", path))


def _decode_profile_text(value: str) -> str:
    """Percent-decodes then unicode-unescapes `value`, returning `value` unchanged on failure."""
    try:
        decoded = unquote(value, errors="strict")
    except Exception:
        decoded = value
    try:
        return codecs.decode(decoded, "unicode_escape")
    except Exception:
        return decoded


def _profile_string_list(data: object) -> list[str]:
    """Returns every string value in `data` in document order (object values before later keys)."""
    found: list[str] = []

    def walk(node: object) -> None:
        if isinstance(node, str):
            found.append(node)
        elif isinstance(node, dict):
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(data)
    return found


def _scan_blobs(data: object, skip: frozenset[str] = frozenset()) -> list[str]:
    """Returns the text blobs searched for sensitive values: each string, each decoded string, and concatenations.

    Strings at the JSON paths in `skip` (structural text, see `_structural_paths`) are left out.
    """
    strings = [raw for path, raw in _string_entries(data) if path not in skip]
    decoded = [_decode_profile_text(s) for s in strings]
    blobs = [*strings, *decoded, "".join(strings), "".join(decoded)]
    return [blob.casefold().replace("\\", "") for blob in blobs]


_LIST_ITEM_FIELDS: dict[str, frozenset[str] | None] = {
    ".tables": _OBJECT_FIELDS["TableProfile"],
    ".columns": _OBJECT_FIELDS["ColumnProfile"],
    ".children": _OBJECT_FIELDS["ColumnProfile"],
    ".patterns": _OBJECT_FIELDS["Pattern"],
    ".top_values": _OBJECT_FIELDS["ValueFrequency"],
    ".quantiles": _OBJECT_FIELDS["Quantile"],
    ".check_constraints": None,
    ".dependencies": _OBJECT_FIELDS["Dependency"],
    ".relationships": _OBJECT_FIELDS["Relationship"],
    ".unique_keys": _OBJECT_FIELDS["KeyCandidate"],
    ".evidence": _OBJECT_FIELDS["SemanticEvidence"],
    ".cells": _OBJECT_FIELDS["ConditioningCell"],
    ".child_values": _OBJECT_FIELDS["ConditionedValue"],
}
_NESTED_OBJECT_FIELDS = {
    "engine": _OBJECT_FIELDS["EngineInfo"],
    "privacy": _OBJECT_FIELDS["PrivacyPolicy"],
    "source": _OBJECT_FIELDS["SourceInfo"],
    "sampling": _OBJECT_FIELDS["SamplingInfo"],
    "distinct_count": _OBJECT_FIELDS["DistinctCount"],
    "numeric": _OBJECT_FIELDS["NumericStats"],
    "string": _OBJECT_FIELDS["StringStats"],
    "temporal": _OBJECT_FIELDS["TemporalStats"],
    "boolean": _OBJECT_FIELDS["BooleanStats"],
    "collection_length": _OBJECT_FIELDS["LengthStats"],
    "length": _OBJECT_FIELDS["LengthStats"],
    "histogram": _OBJECT_FIELDS["Histogram"],
    "primary_key": _OBJECT_FIELDS["KeyCandidate"],
    "fan_out": _OBJECT_FIELDS["FanOutStats"],
    "conditioning": _OBJECT_FIELDS["RelationshipConditioning"],
    "parent_bin": _OBJECT_FIELDS["ConditioningBin"],
    "semantic": _OBJECT_FIELDS["Semantic"],
}


def _child_object_fields(key: str, parent_fields: frozenset[str] | None) -> frozenset[str] | None:
    """Returns the model fields for a nested object, resolving Relationship vs conditioning `fan_out`."""
    if key == "fan_out" and parent_fields == _OBJECT_FIELDS["ConditioningCell"]:
        return _OBJECT_FIELDS["ConditionedFanOutStats"]
    return _NESTED_OBJECT_FIELDS.get(key, parent_fields)


_CONSTRAINT_FIELDS = {
    "range": _OBJECT_FIELDS["RangeConstraint"],
    "enumeration": _OBJECT_FIELDS["EnumerationConstraint"],
    "comparison": _OBJECT_FIELDS["ComparisonConstraint"],
    "expression": _OBJECT_FIELDS["ExpressionConstraint"],
}


_MODEL_CLASSES = (
    Profile, EngineInfo, PrivacyPolicy, SourceInfo, SamplingInfo, TableProfile, ColumnProfile, DistinctCount,
    NumericStats, StringStats, TemporalStats, BooleanStats, LengthStats, Pattern, ValueFrequency, Quantile, Histogram,
    KeyCandidate, RangeConstraint, EnumerationConstraint, ComparisonConstraint, ExpressionConstraint, Dependency,
    Relationship, FanOutStats, RelationshipConditioning, ConditioningCell, ConditionedFanOutStats, ConditionedValue,
    ConditioningBin, Semantic, SemanticEvidence,
)  # fmt: skip
_REFERENCE_RE = re.compile(
    r"\.(columns|column|child_columns|parent_columns|child_column|parent_column|child_table|parent_table|left|right)"
    r"(\[\d+\])?$"
)


def _choices(annotation: object) -> frozenset[str]:
    """Returns the string values an annotation allows when it is an enum or a `Literal`, else nothing."""
    if isinstance(annotation, type) and issubclass(annotation, enum.Enum):
        return frozenset(str(member.value) for member in annotation)
    if typing.get_origin(annotation) is typing.Literal:
        return frozenset(a for a in typing.get_args(annotation) if isinstance(a, str))
    return frozenset().union(*(_choices(a) for a in typing.get_args(annotation)))


_FIELD_CHOICES: dict[tuple[frozenset[str], str], frozenset[str]] = {
    (frozenset(cls.model_fields), name): choices
    for cls in _MODEL_CLASSES
    for name, info in cls.model_fields.items()
    if (choices := _choices(info.annotation))
}


def _structural_paths(dump: object, real: Mapping[str, DataFrame]) -> frozenset[str]:
    """Returns JSON paths of profile strings that are canonical structural text, verified independently.

    A string is structural only when it is a table or column name equal to the real schema (including references
    to them), a `source_type` equal to the real column's `simpleString()`, a value the model defines for that
    enum or `Literal` field, or the engine name and version of the running engine. Every other string, including
    patterns, top values, enumerations, and extrema, is scanned.
    """
    if not real:
        return frozenset()
    names, source_types = _schema_names_and_source_types(real)
    referable = names | {path for _, path in source_types}
    engine = {"$.engine.name": "pyspark", "$.engine.version": pyspark.__version__}
    found: set[str] = set()

    def structural(path: str, value: str, fields: frozenset[str] | None, table: str | None, column: str | None) -> bool:
        key = path.rsplit(".", 1)[-1].split("[", 1)[0]
        if path in engine:
            return engine[path] == value
        if fields == _OBJECT_FIELDS["TableProfile"] and key == "name":
            return value in real
        if fields == _OBJECT_FIELDS["ColumnProfile"] and key == "name":
            return (table, column) in source_types
        if key == "source_type":
            return table is not None and column is not None and source_types.get((table, column)) == value
        if _REFERENCE_RE.search(path):
            return value in referable
        return fields is not None and value in _FIELD_CHOICES.get((fields, key), frozenset())

    def walk(
        node: object, path: str, fields: frozenset[str] | None, table: str | None, column: str | None, depth: int
    ) -> None:
        if isinstance(node, str):
            if structural(path, node, fields, table, column):
                found.add(path)
        elif isinstance(node, list):
            for index, item in enumerate(node):
                item_fields, item_depth = _list_item_context(path, fields, depth)
                walk(
                    item,
                    f"{path}[{index}]",
                    item_fields if isinstance(item, dict) else fields,
                    table,
                    column,
                    item_depth,
                )
        elif isinstance(node, dict):
            kind = node.get("kind")
            if fields is None and isinstance(kind, str) and kind in _CONSTRAINT_FIELDS:
                fields = _CONSTRAINT_FIELDS[kind]
            if fields == _OBJECT_FIELDS["TableProfile"] and isinstance(node.get("name"), str):
                table, column = node["name"], None
            if fields == _OBJECT_FIELDS["ColumnProfile"] and isinstance(node.get("name"), str):
                column = node["name"] if depth <= 1 else f"{column}.{node['name']}"
            for key, value in node.items():
                walk(value, f"{path}.{key}", _child_object_fields(key, fields), table, column, depth)

    walk(dump, "$", _OBJECT_FIELDS["Profile"], None, None, 0)
    return frozenset(found)


def _allow_closed_string(  # noqa: PLR0911
    path: str,
    value: str,
    source_type_key: tuple[str, str] | None,
    schema_names: frozenset[str],
    source_types: Mapping[tuple[str, str], str],
    *,
    allow_expressions: bool,
) -> bool:
    """Returns whether `value` at `path` is an allowed closed-string form."""
    if _is_literal_audit_path(path):
        return True
    if _is_pattern_regex_path(path):
        return regex.in_dialect(value)
    if _is_source_type_path(path):
        return source_type_key is not None and source_types.get(source_type_key) == value
    if _is_expression_path(path):
        return allow_expressions
    if _is_engine_meta_path(path):
        return _ENGINE_ID_RE.fullmatch(value) is not None
    if _is_source_meta_path(path):
        return _SOURCE_META_RE.fullmatch(value) is not None
    if re.search(r"\.evidence\[\d+\]\.method$", path):
        return _ENGINE_ID_RE.fullmatch(value) is not None
    if path == "$.spec_version":
        return _SPEC_VERSION_RE.fullmatch(value) is not None
    if value in _MODEL_ENUM_VALUES or value in _MODEL_MAP_KEYS:
        return True
    if _is_lossless_numeric(value) or _is_iso8601(value):
        return True
    return value in schema_names


def _list_item_context(
    path: str, allowed_keys: frozenset[str] | None, column_depth: int
) -> tuple[frozenset[str] | None, int]:
    for suffix, fields in _LIST_ITEM_FIELDS.items():
        if path.endswith(suffix):
            depth = column_depth + 1 if suffix in (".columns", ".children") else column_depth
            return fields, depth
    return allowed_keys, column_depth


def _walk_closed_strings(
    node: object,
    path: str,
    allowed_keys: frozenset[str] | None,
    table: str | None,
    column_path: str | None,
    column_depth: int,
    *,
    schema_names: frozenset[str],
    source_types: Mapping[tuple[str, str], str],
    allow_expressions: bool,
    paths: list[str],
) -> None:
    """Appends JSON paths of closed-string violations under `node` to `paths`."""
    if isinstance(node, str):
        source_key = (table, column_path) if table and column_path and path.endswith(".source_type") else None
        if not _allow_closed_string(
            path, node, source_key, schema_names, source_types, allow_expressions=allow_expressions
        ):
            paths.append(path)
        return
    if isinstance(node, list):
        for index, item in enumerate(node):
            item_allowed, item_depth = _list_item_context(path, allowed_keys, column_depth)
            _walk_closed_strings(
                item,
                f"{path}[{index}]",
                item_allowed,
                table,
                column_path,
                item_depth,
                schema_names=schema_names,
                source_types=source_types,
                allow_expressions=allow_expressions,
                paths=paths,
            )
        return
    if not isinstance(node, dict):
        return
    kind = node.get("kind") if isinstance(node.get("kind"), str) else None
    if allowed_keys is None and kind in _CONSTRAINT_FIELDS:
        allowed_keys = _CONSTRAINT_FIELDS[kind]
    current_table = table
    current_column = column_path
    if allowed_keys == _OBJECT_FIELDS["TableProfile"] and isinstance(node.get("name"), str):
        current_table = node["name"]
        current_column = None
    if allowed_keys == _OBJECT_FIELDS["ColumnProfile"] and isinstance(node.get("name"), str):
        name = node["name"]
        current_column = name if column_depth <= 1 else f"{column_path}.{name}"
    for key, value in node.items():
        child_path = f"{path}.{key}"
        if allowed_keys is not None and key not in allowed_keys:
            if not _is_non_string_scalar(value):
                paths.append(child_path)
            continue
        _walk_closed_strings(
            value,
            child_path,
            _child_object_fields(key, allowed_keys),
            current_table,
            current_column,
            column_depth,
            schema_names=schema_names,
            source_types=source_types,
            allow_expressions=allow_expressions,
            paths=paths,
        )


def _unexpected_profile_strings(
    profile: Profile, real: Mapping[str, DataFrame], data: object | None = None
) -> dict[str, float]:
    """Returns closed-string violations keyed by `unexpected_profile_string` and per-path detail keys.

    Detail keys name the JSON path and never include the offending value. `data` defaults to the profile dump; pass a
    raw dict when checking shipped examples that may carry unknown extension fields. Expression-constraint strings are
    allowed only when `privacy.allow_expression_constraints` is true; they remain subject to the raw-text and
    all-sensitive-value scans.
    """
    dump: object = profile.model_dump(mode="json") if data is None else data
    if real:
        schema_names, source_types = _schema_names_and_source_types(real)
    else:
        schema_names = _profile_schema_names(profile)
        source_types = {
            (table.name, path): column.source_type
            for table in profile.tables
            for path, column in _profile_paths(table.columns, "")
        }
    paths: list[str] = []
    _walk_closed_strings(
        dump,
        "$",
        _OBJECT_FIELDS["Profile"],
        None,
        None,
        0,
        schema_names=schema_names,
        source_types=source_types,
        allow_expressions=profile.privacy.allow_expression_constraints,
        paths=paths,
    )
    if not paths:
        return {}
    detail = {f"unexpected_profile_string:{path}": 1.0 for path in paths}
    detail["unexpected_profile_string"] = float(len(paths))
    return detail


@dataclass(frozen=True)
class _PatternRisk:
    """What a profile regex could give away.

    Attributes:
        compiled: The full regex, or a never-matching stand-in when the source is outside the dialect.
        pattern: The regex source.
        branches: Alternation branches to check independently on non-sensitive columns; the full pattern alone on
            sensitive columns (which use the structural rule instead).
        branch_compiled: Compiled forms of `branches`.
        literals: Per-branch required literals of length at least `privacy.min_literal_len`, flattened.
        json_path: Path of the pattern's `regex` field in the serialized profile JSON.
        budget_exceeded: Whether branch expansion or a length-cap probe exhausted the shared work budget.
        not_generalized: Whether a sensitive-column pattern failed the literal-free structural rule.
        not_in_dialect: Whether the raw source failed the allowlisted portable dialect check.
    """

    compiled: re.Pattern[str]
    pattern: str
    branches: tuple[str, ...]
    branch_compiled: tuple[re.Pattern[str], ...]
    literals: tuple[str, ...]
    json_path: str = ""
    budget_exceeded: bool = False
    not_generalized: bool = False
    not_in_dialect: bool = False


_NEVER = re.compile(r"(?!)")


def _pattern_risks(
    profile: Profile, config: MetricsConfig, sensitive: set[tuple[str, str]]
) -> dict[tuple[str, str, int], _PatternRisk]:
    """Returns the risk of every profile regex, keyed by table, column path, and pattern index."""
    limits = config.privacy
    risks = {}
    dump = profile.model_dump(mode="json")
    json_paths = _pattern_paths_from_dump(dump)
    for table in profile.tables:
        for path, column in _profile_paths(table.columns, ""):
            stats_ = column.string
            for i, pattern in enumerate((stats_.patterns or []) if stats_ else []):
                source = pattern.regex
                json_path = json_paths.get((table.name, path, i), "")
                if not regex.in_dialect(source):
                    risks[(table.name, path, i)] = _PatternRisk(
                        _NEVER, source, (), (), (), json_path, not_in_dialect=True
                    )
                    continue
                try:
                    compiled = re.compile(source)
                except re.error:
                    risks[(table.name, path, i)] = _PatternRisk(
                        _NEVER, source, (), (), (), json_path, not_in_dialect=True
                    )
                    continue
                on_sensitive = (table.name, path) in sensitive
                not_generalized = on_sensitive and not regex.is_generalized(source)
                budget_exceeded = False
                branches: tuple[str, ...]
                if on_sensitive:
                    branches = (source,)
                else:
                    expanded = regex.expand_branches(source, max_dfa_states=limits.max_dfa_states)
                    if isinstance(expanded, list):
                        branches = tuple(expanded)
                    else:
                        budget_exceeded = True
                        branches = (source,)
                    try:
                        probed = regex.count_matches(
                            source, 0, limits.max_regex_length, max_dfa_states=limits.max_dfa_states
                        )
                        budget_exceeded = budget_exceeded or probed is regex.BUDGET_EXCEEDED
                    except regex.UnsupportedForCount:
                        pass
                literals = tuple(
                    f
                    for branch in branches
                    for f in regex.required_literals(branch)
                    if len(f) >= limits.min_literal_len
                )
                branch_compiled = tuple(re.compile(branch) for branch in branches)
                risks[(table.name, path, i)] = _PatternRisk(
                    compiled,
                    source,
                    branches,
                    branch_compiled,
                    literals,
                    json_path,
                    budget_exceeded,
                    not_generalized,
                )
    return risks


def _pattern_paths_from_dump(dump: object) -> dict[tuple[str, str, int], str]:
    """Walks serialized profile JSON and maps each pattern to `(table, column_path, index) -> JSON path`."""
    found: dict[tuple[str, str, int], str] = {}
    if not isinstance(dump, dict):
        return found
    for table_index, table in enumerate(dump.get("tables") or []):
        if not isinstance(table, dict) or not isinstance(table.get("name"), str):
            continue
        table_name = table["name"]
        _walk_pattern_columns(table.get("columns"), "", f"$.tables[{table_index}].columns", table_name, found)
    return found


def _walk_pattern_columns(
    columns: object,
    prefix: str,
    base: str,
    table_name: str,
    found: dict[tuple[str, str, int], str],
) -> None:
    if not isinstance(columns, list):
        return
    for column_index, column in enumerate(columns):
        if not isinstance(column, dict) or not isinstance(column.get("name"), str):
            continue
        path = f"{prefix}{column['name']}"
        col_base = f"{base}[{column_index}]"
        string = column.get("string")
        patterns = string.get("patterns") if isinstance(string, dict) else None
        if isinstance(patterns, list):
            for pattern_index, _ in enumerate(patterns):
                found[(table_name, path, pattern_index)] = f"{col_base}.string.patterns[{pattern_index}].regex"
        _walk_pattern_columns(column.get("children"), f"{path}.", f"{col_base}.children", table_name, found)


def _sensitive_values_in_profile_text(
    profile: Profile,
    manifest: Manifest,
    real: Mapping[str, DataFrame],
    seed: int,
    config: MetricsConfig,
    structural: frozenset[str] = frozenset(),
    found: frozenset[str] = frozenset(),
) -> float:
    """Returns how many sampled sensitive values appear in the profile's string blobs.

    Searches each non-structural string alone and the concatenation of those strings in document order, after
    case-folding and backslash stripping, and again after percent-decoding and unicode-unescaping. Values shorter than
    `privacy.min_literal_len` are ignored, and so are values in `found`, which the full scan already counted.
    """
    if not real:
        return 0.0
    blobs = _scan_blobs(profile.model_dump(mode="json"), structural)
    min_len = config.privacy.min_literal_len
    cap = config.sampling.privacy_rows
    hits = 0
    seen: set[str] = set()
    for table in manifest.tables:
        if table.name not in real:
            continue
        for path, category in sensitive_columns(table).items():
            if category not in VALUE_LEAK_CATEGORIES:
                continue
            expr = ".".join(identifier(p) for p in path.split("."))
            values = real[table.name].selectExpr(f"CAST({expr} AS STRING) AS v").dropna()
            for value in _sample_values(values, cap, seed):
                if len(value) < min_len:
                    continue
                key = value.casefold().replace("\\", "")
                if key in seen or value.lower() in found:
                    continue
                seen.add(key)
                if any(key in blob for blob in blobs):
                    hits += 1
    return float(hits)


@dataclass(frozen=True)
class _TextCandidate:
    """One case-folded profile text blob tagged with the JSON path it came from."""

    text: str
    path: str


@dataclass
class _CandidateSet:
    """Bounded texts derived from the profile for the full sensitive-column scan."""

    texts: list[_TextCandidate]
    exacts: list[_TextCandidate]
    factors: list[_TextCandidate]
    budget_exceeded: bool = False


def _string_entries(data: object, path: str = "$") -> list[tuple[str, str]]:
    """Returns `(json_path, raw_string)` for every string value in document order."""
    found: list[tuple[str, str]] = []
    if isinstance(data, str):
        found.append((path, data))
    elif isinstance(data, dict):
        for key, value in data.items():
            found.extend(_string_entries(value, f"{path}.{key}"))
    elif isinstance(data, list):
        for index, value in enumerate(data):
            found.extend(_string_entries(value, f"{path}[{index}]"))
    return found


def _build_candidate_set(
    profile: Profile,
    risks: Mapping[tuple[str, str, int], _PatternRisk],
    config: MetricsConfig,
    structural: frozenset[str] = frozenset(),
) -> _CandidateSet:
    """Builds the bounded candidate set: decoded strings, concat, required literals, and small branch languages.

    Strings at the JSON paths in `structural` are left out of the decoded strings and the concatenation.
    """
    limits = config.privacy
    dump = profile.model_dump(mode="json")
    entries = [(path, raw) for path, raw in _string_entries(dump) if path not in structural]
    texts: list[_TextCandidate] = []
    for json_path, raw in entries:
        decoded = _decode_profile_text(raw).casefold().replace("\\", "")
        texts.append(_TextCandidate(decoded, json_path))
    joined = "".join(raw for _, raw in entries)
    texts.append(_TextCandidate(_decode_profile_text(joined).casefold().replace("\\", ""), "$"))
    exacts: list[_TextCandidate] = []
    factors: list[_TextCandidate] = []
    budget_exceeded = False
    for risk in risks.values():
        if risk.not_in_dialect or not risk.json_path:
            continue
        for factor in risk.literals:
            folded = factor.casefold().replace("\\", "")
            factors.append(_TextCandidate(folded, risk.json_path))
            texts.append(_TextCandidate(folded, risk.json_path))
        if risk.not_generalized:
            continue
        for branch in risk.branches:
            enumerated = regex.enumerate_matches(
                branch,
                max_strings=limits.max_enumerated_strings,
                max_length=limits.max_regex_length,
                max_dfa_states=limits.max_dfa_states,
            )
            if enumerated is regex.BUDGET_EXCEEDED:
                budget_exceeded = True
                continue
            if not isinstance(enumerated, list):
                continue
            for value in enumerated:
                folded = value.casefold().replace("\\", "")
                exacts.append(_TextCandidate(folded, risk.json_path))
                texts.append(_TextCandidate(folded, risk.json_path))
    return _CandidateSet(texts=texts, exacts=exacts, factors=factors, budget_exceeded=budget_exceeded)


def _record_profile_hit(detail: dict[str, float], key: str) -> None:
    if key in detail:
        return
    detail[key] = 1.0
    detail["sensitive_value_in_profile"] = detail.get("sensitive_value_in_profile", 0.0) + 1.0


def _candidate_substring_hits(
    values: DataFrame,
    session: SparkSession,
    exacts: list[tuple[str, str]],
    texts: list[tuple[str, str]],
    factors: list[tuple[str, str]],
    min_len: int,
) -> dict[str, set[str]]:
    """Returns, for each lowercased sensitive value (columns v, n) found in the candidate set, the JSON paths holding it.

    The concatenation (`$`) is kept for a value only when no single string holds it.
    """
    hits: dict[str, set[str]] = {}
    if exacts:
        exact_df = F.broadcast(session.createDataFrame(exacts, "text string, path string"))
        for row in values.join(exact_df, values.v == exact_df.text, "inner").select("v", "path").distinct().collect():
            hits.setdefault(row["v"], set()).add(row["path"])
    if texts:
        blob = "\x1e".join(text for text, _ in texts)
        matched = [
            r["v"]
            for r in values.where(F.col("n") >= min_len)
            .where(F.instr(F.lit(blob), F.col("v")) > 0)
            .select("v")
            .distinct()
            .limit(100)
            .collect()
        ]
        for value in matched:
            for text, json_path in texts:
                if value in text:
                    hits.setdefault(value, set()).add(json_path)
    if factors:
        factor_df = F.broadcast(session.createDataFrame(factors, "text string, path string"))
        joined = values.join(factor_df, F.instr(values.v, factor_df.text) > 0, "inner")
        for row in joined.select("v", "path").distinct().collect():
            hits.setdefault(row["v"], set()).add(row["path"])
    return {value: (paths - {"$"}) or paths for value, paths in hits.items()}


def _branch_length_pairs(
    values: DataFrame,
    risks: Mapping[tuple[str, str, int], _PatternRisk],
    max_regex_length: int,
) -> list[tuple[str, int, str, int]]:
    """Returns distinct `(json_path, branch_index, branch, length)` for sensitive values each branch fullmatches.

    Lengths are capped at `max_regex_length`. Matching uses Spark `rlike` with a full-anchor so every row is checked
    without collecting values to the driver.
    """
    pairs: set[tuple[str, int, str, int]] = set()
    for risk in risks.values():
        if risk.not_in_dialect or risk.not_generalized or not risk.json_path:
            continue
        for branch_index, branch in enumerate(risk.branches):
            anchored = f"^(?:{branch})$"
            lengths = (
                values.where(F.col("raw").rlike(anchored))
                .select(F.least(F.col("n"), F.lit(max_regex_length)).alias("n"))
                .distinct()
                .collect()
            )
            for row in lengths:
                pairs.add((risk.json_path, branch_index, branch, int(row["n"])))
    return sorted(pairs)


def _language_size_hits(
    pairs: Sequence[tuple[str, int, str, int]],
    *,
    column: str,
    limit: float,
    max_dfa_states: int,
    detail: dict[str, float],
) -> None:
    """Counts each distinct `(branch, length)` once under a shared budget; records small-language profile hits."""
    if not pairs:
        return
    work = regex._WorkBudget(max_dfa_states)
    cache: dict[tuple[str, int], int | regex._BudgetExceeded] = {}
    for json_path, branch_index, branch, length in pairs:
        key = (branch, length)
        if key not in cache:
            try:
                cache[key] = regex.count_matches(branch, 0, length, max_dfa_states=max_dfa_states, budget=work)
            except regex.UnsupportedForCount:
                cache[key] = 0
        counted = cache[key]
        if counted is regex.BUDGET_EXCEEDED:
            detail["regex_budget_exceeded"] = detail.get("regex_budget_exceeded", 0.0) + 1.0
            _record_profile_hit(detail, f"sensitive_value_in_profile:{column}:{json_path}:{branch_index}")
            return
        if isinstance(counted, int) and counted < limit:
            _record_profile_hit(detail, f"sensitive_value_in_profile:{column}:{json_path}:{branch_index}")


def _sensitive_values_in_profile(
    profile: Profile,
    manifest: Manifest,
    real: Mapping[str, DataFrame],
    risks: Mapping[tuple[str, str, int], _PatternRisk],
    config: MetricsConfig,
    structural: frozenset[str] = frozenset(),
    safe: Mapping[str, str] | None = None,
) -> tuple[dict[str, float], frozenset[str]]:
    """Checks every sensitive value (all rows) against the profile candidate set and small-language branches.

    Returns the hits and the lowercased sensitive values found in the candidate set. A hit counts once per sensitive
    column and JSON path, whatever the number of values behind it.

    Candidate-set exact and substring hits, plus pattern branches whose language at a matched value's length is
    smaller than max(k, `privacy.min_regex_language`), fail with `sensitive_value_in_profile` naming the sensitive
    column, JSON path, and (for language hits) branch index — never the value. Language counts are computed once per
    distinct `(branch, length)` under the shared regex work budget; exhaustion fails conservatively.

    A hit at a `safe` path whose literal equals every value found there is a cross-column collision with a k-safe
    categorical value; it is counted under `EXCUSED` instead (see `_k_safe_top_values`).
    """
    if not real:
        return {}, frozenset()
    safe = safe or {}
    candidates = _build_candidate_set(profile, risks, config, structural)
    found: set[str] = set()
    detail: dict[str, float] = {}
    if candidates.budget_exceeded:
        detail["regex_budget_exceeded"] = detail.get("regex_budget_exceeded", 0.0) + 1.0
        detail["sensitive_value_in_profile"] = detail.get("sensitive_value_in_profile", 0.0) + 1.0
    limits = config.privacy
    min_len = limits.min_literal_len
    limit = max(float(profile.privacy.min_value_count), limits.min_regex_language)
    session = next(iter(real.values())).sparkSession
    exacts = list({(c.text, c.path) for c in candidates.exacts if c.text})
    factors = list({(c.text, c.path) for c in candidates.factors if c.text})
    texts = list({(c.text, c.path) for c in candidates.texts if c.text})
    for table in manifest.tables:
        if table.name not in real:
            continue
        for path, category in sensitive_columns(table).items():
            if category not in VALUE_LEAK_CATEGORIES:
                continue
            column = f"{table.name}.{path}"
            expr = ".".join(identifier(p) for p in path.split("."))
            values = (
                real[table.name]
                .selectExpr(f"CAST({expr} AS STRING) AS raw")
                .dropna()
                .select(
                    F.col("raw"),
                    F.lower(F.col("raw")).alias("v"),
                    F.length("raw").alias("n"),
                )
            )
            hits = _candidate_substring_hits(values, session, exacts, texts, factors, min_len)
            found.update(hits)
            located = set().union(*hits.values())
            flagged = {p for value, paths in hits.items() for p in paths if safe.get(p) != value}
            for json_path in sorted(flagged):
                _record_profile_hit(detail, f"sensitive_value_in_profile:{column}:{json_path}")
            if located - flagged:
                detail[EXCUSED] = detail.get(EXCUSED, 0.0) + len(located - flagged)
            pairs = _branch_length_pairs(values, risks, limits.max_regex_length)
            _language_size_hits(
                pairs,
                column=column,
                limit=limit,
                max_dfa_states=limits.max_dfa_states,
                detail=detail,
            )
    return detail, frozenset(found)


def _language_vs_value(
    pattern: str,
    value: str,
    *,
    limit: float,
    max_length: int,
    max_dfa_states: int,
    cache: dict[tuple[str, int], int | regex._BudgetExceeded],
) -> str:
    """Returns `small`, `large`, or `budget` for `pattern` relative to a real value it fully matches.

    Counts distinct matches of length at most min(len(value), max_length). A count below `limit` is a leak; exhausting
    the shared work budget is reported as `budget`.
    """
    high = min(len(value), max_length)
    key = (pattern, high)
    if key not in cache:
        try:
            cache[key] = regex.count_matches(pattern, 0, high, max_dfa_states=max_dfa_states)
        except regex.UnsupportedForCount:
            cache[key] = 0
    counted = cache[key]
    if counted is regex.BUDGET_EXCEEDED:
        return "budget"
    return "small" if isinstance(counted, int) and counted < limit else "large"


def _profile_paths(columns: Sequence[ColumnProfile], prefix: str) -> Iterator[tuple[str, ColumnProfile]]:
    for column in columns:
        yield f"{prefix}{column.name}", column
        yield from _profile_paths(column.children or [], f"{prefix}{column.name}.")


def _rare_literals(rows: DataFrame, literals: set[str], k: int) -> set[str]:
    """Returns the literals contained in at least one but fewer than `k` of the rows' values (column `v`).

    Comparison is case-insensitive so single-letter case classes folded by `required_literals` still match.
    """
    if not literals:
        return set()
    text = rows.selectExpr("CAST(v AS STRING) AS v").dropna()
    counts = text.agg(
        *(
            F.sum((F.instr(F.lower("v"), F.lit(f.lower())) > 0).cast("long")).alias(f"l{i}")
            for i, f in enumerate(literals)
        )
    )
    row = counts.collect()[0]
    return {f for i, f in enumerate(literals) if 0 < (row[f"l{i}"] or 0) < k}


def _sample_values(values: DataFrame, cap: int, seed: int) -> list[str]:
    """Returns up to about `cap` distinct non-null values of column `v`, chosen by a seeded hash, as strings."""
    distinct = values.selectExpr("CAST(v AS STRING) AS v").dropna().distinct()
    return [r["v"] for r in bounded(distinct, distinct.count(), cap, seed).select("v").collect()]


def _profile_leaks(
    profile: Profile,
    manifest: Manifest,
    real: Mapping[str, DataFrame],
    risks: Mapping[tuple[str, str, int], _PatternRisk],
    seed: int,
    config: MetricsConfig,
    safe: Mapping[str, str] | None = None,
) -> dict[str, float]:
    """Counts sensitive real values the profile gives away, per column.

    A value leaks when it equals a string of the profile JSON, when any alternation branch of a non-structural profile
    regex fully matches it and that branch has fewer than max(k, `privacy.min_regex_language`) strings of length at
    most min(len(value), `privacy.max_regex_length`), or when it contains a rare required literal of such a branch.
    A value equal only to strings at `safe` paths (see `_k_safe_top_values`) is counted under `EXCUSED` instead.
    """
    k = profile.privacy.min_value_count
    limits = config.privacy
    limit = max(float(k), limits.min_regex_language)
    cap = config.sampling.privacy_rows
    strings = sorted(_profile_strings(profile))
    outside = _profile_strings(profile, frozenset(safe or {}))
    if not real:
        return {}
    session = next(iter(real.values())).sparkSession
    candidates = F.broadcast(session.createDataFrame([(s,) for s in strings], "c string"))
    branch_risks = [r for r in risks.values() if not r.not_generalized and not r.not_in_dialect]
    literals = {f for r in branch_risks for f in r.literals}
    cache: dict[tuple[str, int], int | regex._BudgetExceeded] = {}
    budget_hits = 0
    leaks: dict[str, float] = {}
    excused = 0
    for table in manifest.tables:
        if table.name not in real:
            continue
        for path, category in sensitive_columns(table).items():
            if category not in VALUE_LEAK_CATEGORIES:
                continue
            expr = ".".join(identifier(p) for p in path.split("."))
            rows = real[table.name].selectExpr(f"CAST({expr} AS STRING) AS v").dropna()
            values = rows.distinct()
            exact = {r["v"] for r in values.join(candidates, F.col("c") == F.col("v"), "left_semi").collect()}
            excused += len(exact - outside)
            exact &= outside
            sample = _sample_values(values, cap, seed)
            matched: set[str] = set()
            for value in sample:
                for risk in branch_risks:
                    for branch, compiled in zip(risk.branches, risk.branch_compiled, strict=True):
                        if not compiled.fullmatch(value):
                            continue
                        verdict = _language_vs_value(
                            branch,
                            value,
                            limit=limit,
                            max_length=limits.max_regex_length,
                            max_dfa_states=limits.max_dfa_states,
                            cache=cache,
                        )
                        if verdict == "budget":
                            budget_hits += 1
                        elif verdict == "small":
                            matched.add(value)
            present = {f for f in literals if any(f.lower() in v.lower() for v in sample)}
            rare = _rare_literals(rows, present, k)
            contained = {v for v in sample if any(f.lower() in v.lower() for f in rare)}
            leaks[f"{table.name}.{path}"] = float(len(exact | matched | contained))
    if budget_hits:
        leaks["regex_budget_exceeded"] = float(budget_hits)
    return {**leaks, **({EXCUSED: float(excused)} if excused else {})}


def _k_violations(
    profile: Profile,
    real: Mapping[str, DataFrame],
    risks: Mapping[tuple[str, str, int], _PatternRisk],
    seed: int,
    config: MetricsConfig,
    sensitive: set[tuple[str, str]],
) -> dict[str, float]:
    """Counts literal values of the profile held by fewer than `privacy.min_value_count` real rows, per source.

    Sources are `top_values`, enumeration constraints, relationship conditioning cell supports (parent cell size,
    contributing parents, child value rows and distinct parents), and — on non-sensitive columns — per-branch
    small-language matches and required literals (see `_PatternRisk`). Sensitive-column patterns are gated by the
    structural rule.
    """
    k = profile.privacy.min_value_count
    limits = config.privacy
    limit = max(float(k), limits.min_regex_language)
    cap = config.sampling.privacy_rows
    violations: dict[str, float] = {}
    cache: dict[tuple[str, int], int | regex._BudgetExceeded] = {}
    budget_hits = 0
    try:
        Profile.model_validate(profile.model_dump(mode="json"))
    except ValidationError as error:
        violations["profile validation"] = float(len(error.errors()))
    for table in profile.tables:
        if table.name not in real:
            continue
        df = real[table.name]
        listed: list[tuple[str, DataFrame, list[str]]] = []
        for path, values, column in _literal_columns(df, table.columns):
            if column.string and column.string.top_values:
                listed.append((f"{path} top_values", values, [v.value for v in column.string.top_values]))
            if (table.name, path) in sensitive:
                continue
            budget_hits += _pattern_k_sources(
                table.name,
                path,
                values,
                column,
                risks,
                seed,
                cap,
                k,
                limit,
                limits.max_regex_length,
                limits.max_dfa_states,
                cache,
                listed,
                violations,
            )
        top_level = {c.name for c in table.columns}
        for constraint in table.check_constraints or []:
            if isinstance(constraint, EnumerationConstraint) and constraint.column in top_level:
                values = df.selectExpr(f"{identifier(constraint.column)} AS v")
                literals = [str(v).lower() if isinstance(v, bool) else str(v) for v in constraint.values]
                listed.append((f"{constraint.column} enumeration", values, literals))
        for label, values, literals in listed:
            counts = {
                r["v"]: r["count"]
                for r in values.selectExpr("CAST(v AS STRING) AS v")
                .where(F.col("v").isin(literals))
                .groupBy("v")
                .count()
                .collect()
            }
            rare = float(sum(1 for literal in set(literals) if counts.get(literal, 0) < k))
            if rare:
                violations[f"{table.name}.{label}"] = float(rare)
    for key, rare in _conditioning_k_violations(profile, real, k).items():
        violations[key] = rare
    if budget_hits:
        violations["regex_budget_exceeded"] = float(budget_hits)
    return violations


def _parents_in_conditioning_cell(
    parent: DataFrame,
    column: str,
    cell: ConditioningCell,
    *,
    first_edge: object | None,
    last_edge: object | None,
    generalized_outer_edges: bool,
) -> DataFrame:
    """Returns parent rows that fall in `cell` (exact value, or histogram bin).

    Last bins are upper-inclusive. When `generalized_outer_edges` is true, the published first/last edges lie
    outside the data, so the first bin is unbounded below and the last bin unbounded above — otherwise a safe
    outer-bin cell can under-count and fail the k audit.
    """
    col = F.col(identifier(column))
    if cell.parent_value is not None:
        return parent.where(col == F.lit(cell.parent_value))
    assert cell.parent_bin is not None
    lower, upper = cell.parent_bin.lower, cell.parent_bin.upper
    if generalized_outer_edges and first_edge is not None and lower == first_edge:
        in_bin = col < F.lit(upper)
    elif generalized_outer_edges and last_edge is not None and upper == last_edge:
        in_bin = col >= F.lit(lower)
    else:
        in_bin = (col >= F.lit(lower)) & (col < F.lit(upper))
        if last_edge is not None and upper == last_edge:
            in_bin = in_bin | (col == F.lit(upper))
    return parent.where(in_bin)


def _conditioning_label(relationship: Relationship, index: int | None = None) -> str:
    base = f"{relationship.child_table}{list(relationship.child_columns)}->{relationship.parent_table}.conditioning"
    return base if index is None else f"{base}[{index}]"


def _conditioning_frames(
    relationship: Relationship, real: Mapping[str, DataFrame]
) -> tuple[DataFrame, DataFrame | None] | None:
    """Returns `(parent, child)` frames for a conditioned relationship, or None when a required table/column is missing."""
    conditioning = relationship.conditioning
    assert conditioning is not None
    parent_keys = list(relationship.parent_columns)
    child_keys = list(relationship.child_columns)
    needs_child = (
        any(cell.fan_out.contributing_parents is not None or cell.child_values for cell in conditioning.cells)
        or conditioning.child_column is not None
    )
    parent = real.get(relationship.parent_table)
    if parent is None or conditioning.parent_column not in parent.columns:
        return None
    if any(name not in parent.columns for name in parent_keys):
        return None
    if not needs_child:
        return parent, None
    child = real.get(relationship.child_table)
    needs_child_column = conditioning.child_column is not None and any(cell.child_values for cell in conditioning.cells)
    if child is None or any(name not in child.columns for name in child_keys):
        return None
    if needs_child_column and conditioning.child_column not in child.columns:
        return None
    return parent, child


def _conditioning_cell_rare(
    cell: ConditioningCell,
    *,
    parent: DataFrame,
    child: DataFrame | None,
    parent_column: str,
    child_column: str | None,
    parent_keys: Sequence[str],
    child_keys: Sequence[str],
    first_edge: object | None,
    last_edge: object | None,
    generalized_outer_edges: bool,
    k: int,
) -> int:
    """Returns how many k-supports fail for one conditioning cell against the real tables."""
    rare = 0
    parents_in_cell = _parents_in_conditioning_cell(
        parent,
        parent_column,
        cell,
        first_edge=first_edge,
        last_edge=last_edge,
        generalized_outer_edges=generalized_outer_edges,
    )
    if parents_in_cell.count() < k:
        rare += 1
    key_aliases = [f"__p{i}" for i in range(len(parent_keys))]
    parents_keyed = parents_in_cell.select(
        *(F.col(identifier(name)).alias(alias) for name, alias in zip(parent_keys, key_aliases, strict=True))
    )
    if cell.fan_out.contributing_parents is not None:
        assert child is not None
        child_keyed = child.select(
            *(F.col(identifier(name)).alias(alias) for name, alias in zip(child_keys, key_aliases, strict=True))
        ).dropna()
        contributing = parents_keyed.join(child_keyed, key_aliases, "inner").select(*key_aliases).distinct()
        if contributing.count() < k:
            rare += 1
    if cell.child_values:
        assert child is not None and child_column is not None
        child_frame = child.select(
            *(F.col(identifier(name)).alias(alias) for name, alias in zip(child_keys, key_aliases, strict=True)),
            F.col(identifier(child_column)).alias("__cv"),
        )
        joined = parents_keyed.join(child_frame, key_aliases, "inner")
        for item in cell.child_values:
            matched = joined.where(F.col("__cv") == F.lit(item.value))
            if matched.count() < k:
                rare += 1
            if matched.select(*key_aliases).distinct().count() < k:
                rare += 1
    return rare


def _conditioning_k_violations(profile: Profile, real: Mapping[str, DataFrame], k: int) -> dict[str, float]:
    """Counts conditioning cells whose real parent/child supports fall below `k`, per the model rules.

    Audits `parent_count`, optional `contributing_parents`, and each child value's row and distinct-parent counts
    against the real tables. Missing parent/child tables or columns fail closed. Declared sub-k cells are already
    rejected by profile validation.
    """
    tables = {table.name: table for table in profile.tables}
    violations: dict[str, float] = {}
    for relationship in profile.relationships or []:
        conditioning = relationship.conditioning
        if conditioning is None:
            continue
        frames = _conditioning_frames(relationship, real)
        if frames is None:
            violations[_conditioning_label(relationship)] = 1.0
            continue
        parent, child = frames
        parent_profile = tables.get(relationship.parent_table)
        column_profile = (
            next((c for c in parent_profile.columns if c.name == conditioning.parent_column), None)
            if parent_profile
            else None
        )
        histogram = column_profile.numeric.histogram if column_profile and column_profile.numeric else None
        first_edge = histogram.edges[0] if histogram and histogram.edges else None
        last_edge = histogram.edges[-1] if histogram and histogram.edges else None
        generalized = bool(histogram.generalized_outer_edges) if histogram else False
        for index, cell in enumerate(conditioning.cells):
            rare = _conditioning_cell_rare(
                cell,
                parent=parent,
                child=child,
                parent_column=conditioning.parent_column,
                child_column=conditioning.child_column,
                parent_keys=list(relationship.parent_columns),
                child_keys=list(relationship.child_columns),
                first_edge=first_edge,
                last_edge=last_edge,
                generalized_outer_edges=generalized,
                k=k,
            )
            if rare:
                violations[_conditioning_label(relationship, index)] = float(rare)
    return violations


def _pattern_k_sources(
    table: str,
    path: str,
    values: DataFrame,
    column: ColumnProfile,
    risks: Mapping[tuple[str, str, int], _PatternRisk],
    seed: int,
    cap: int,
    k: int,
    limit: float,
    max_length: int,
    max_dfa_states: int,
    cache: dict[tuple[str, int], int | regex._BudgetExceeded],
    listed: list[tuple[str, DataFrame, list[str]]],
    violations: dict[str, float],
) -> int:
    """Appends per-branch pattern k-audit sources for a non-sensitive column; returns budget-exceeded hits."""
    budget_hits = 0
    for i, _ in enumerate((column.string.patterns or []) if column.string else []):
        risk = risks.get((table, path, i))
        if risk is None or risk.not_generalized or risk.not_in_dialect:
            continue
        hits, hit_budget = _pattern_literals(
            values,
            risk,
            seed,
            cap,
            limit=limit,
            max_length=max_length,
            max_dfa_states=max_dfa_states,
            cache=cache,
        )
        budget_hits += hit_budget
        if hits:
            listed.append((f"{path} pattern {i}", values, hits))
        rare_literals = _rare_literals(values, set(risk.literals), k)
        if rare_literals:
            violations[f"{table}.{path} pattern {i} literals"] = float(len(rare_literals))
    return budget_hits


def _pattern_literals(
    values: DataFrame,
    risk: _PatternRisk,
    seed: int,
    cap: int,
    *,
    limit: float,
    max_length: int,
    max_dfa_states: int,
    cache: dict[tuple[str, int], int | regex._BudgetExceeded],
) -> tuple[list[str], int]:
    """Returns sampled values any small-language alternation branch matches, and a budget-exceeded hit count."""
    hits: list[str] = []
    budget_hits = 0
    for value in _sample_values(values, cap, seed):
        for branch, compiled in zip(risk.branches, risk.branch_compiled, strict=True):
            if not compiled.fullmatch(value):
                continue
            verdict = _language_vs_value(
                branch,
                value,
                limit=limit,
                max_length=max_length,
                max_dfa_states=max_dfa_states,
                cache=cache,
            )
            if verdict == "budget":
                budget_hits += 1
            elif verdict == "small":
                hits.append(value)
                break
    return hits, budget_hits


def _literal_columns(df: DataFrame, columns: Sequence[ColumnProfile]) -> Iterator[tuple[str, DataFrame, ColumnProfile]]:
    """Yields the literal-bearing columns of the profile that exist in `df`.

    A profile column the real table lacks has no real rows to audit; its name fails the closed-string check and its
    strings stay in the raw scans.
    """
    for column in columns:
        if column.name in df.columns:
            yield from _walk(df, column, identifier(column.name), column.name)


def _walk(
    frame: DataFrame, column: ColumnProfile, expr: str, path: str
) -> Iterator[tuple[str, DataFrame, ColumnProfile]]:
    yield path, frame.selectExpr(f"{expr} AS v"), column
    children = column.children or []
    if column.logical_type == LogicalType.STRUCT:
        for child in children:
            yield from _walk(frame, child, f"{expr}.{identifier(child.name)}", f"{path}.{child.name}")
    elif column.logical_type == LogicalType.ARRAY:
        exploded = frame.selectExpr(f"explode({expr}) AS element")
        for child in children:
            yield from _walk(exploded, child, "element", f"{path}.element")
    elif column.logical_type == LogicalType.MAP:
        exploded = frame.selectExpr(f"explode({expr}) AS (key, value)")
        for child in children:
            yield from _walk(exploded, child, child.name, f"{path}.{child.name}")
