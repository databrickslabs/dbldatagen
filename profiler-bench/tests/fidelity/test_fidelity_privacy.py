import json
import re
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from pydantic import ValidationError
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dbldatagen_profiler.engines.spark import profile_tables
from dbldatagen_profiler.model import (
    ConditionedFanOutStats,
    ConditioningBin,
    ConditioningCell,
    Profile,
    Relationship,
    RelationshipConditioning,
)
from profiler_bench.catalog import DATASETS, load, materialize
from profiler_bench.catalog.manifest import Column, Table
from profiler_bench.fidelity import PrivacyScore, privacy, regex, score_privacy, stats
from profiler_bench.fidelity.config import load_config


_EXAMPLES = Path(__file__).resolve().parents[3] / "profiler" / "spec" / "examples"


def _checks(score: PrivacyScore) -> dict[str, bool]:
    return {c.name: c.passed for c in score.checks}


@pytest.fixture(scope="module")
def real(spark: SparkSession) -> dict[str, DataFrame]:
    return load("retail", "xs", 0, spark)


@pytest.fixture(scope="module")
def profile(real: dict[str, DataFrame]) -> Profile:
    return profile_tables(real, detect_pii=False)


def test_independent_synth_passes(spark: SparkSession, real: dict[str, DataFrame], profile: Profile) -> None:
    score = score_privacy(
        real, load("retail", "xs", 0, spark, sample_seed=3), profile, materialize("retail", "xs", 0).manifest
    )
    assert score.passed, [c for c in score.checks if not c.passed]
    assert PrivacyScore.model_validate_json(score.model_dump_json()) == score


def test_copied_rows_fail_the_guard(real: dict[str, DataFrame], profile: Profile) -> None:
    score = score_privacy(real, real, profile, materialize("retail", "xs", 0).manifest)
    checks = _checks(score)
    assert not score.passed
    assert not checks["customers.copy_rate_excess"]
    assert not checks["customers.dcr_ratio"]
    assert not checks["customers.email.value_leak_rate_excess"]
    assert checks["profile.sensitive_value_leaks"]


def test_sensitive_values_in_the_profile_are_found(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    email = real["customers"].orderBy("customer_id").collect()[0]["email"]
    data = profile.model_dump(mode="json")
    customers = next(t for t in data["tables"] if t["name"] == "customers")
    column = next(c for c in customers["columns"] if c["name"] == "email")
    column["string"] = {
        "top_values": [{"value": email, "frequency": 0.5}],
        "patterns": [{"regex": re.escape(email.upper()) + "|" + re.escape(email), "coverage": 0.5}],
    }
    leaky = Profile.model_validate(data)
    score = score_privacy(
        real, load("retail", "xs", 0, spark, sample_seed=3), leaky, materialize("retail", "xs", 0).manifest
    )
    detail = {c.name: c for c in score.checks}
    assert detail["profile.sensitive_value_leaks"].detail["customers.email"] == 1.0
    assert detail["profile.k_threshold"].detail["customers.email top_values"] == 1.0
    assert detail["profile.sensitive_value_leaks"].detail["sensitive_pattern_not_generalized"] >= 1.0
    assert detail["profile.k_threshold"].detail["sensitive_pattern_not_generalized"] >= 1.0
    assert not score.passed


def test_regex_literals_leak_without_the_raw_value(real: dict[str, DataFrame]) -> None:
    email = real["customers"].collect()[0]["email"]
    assert email in privacy.regex.literals("x|" + re.escape(email))


def test_declared_quasi_identifier_sets_are_checked(spark: SparkSession) -> None:
    real = load("strings", "xs", 0, spark)
    truth = materialize("strings", "xs", 0).manifest
    profile = profile_tables(real, detect_pii=False)
    name = "contacts.quasi_identifiers[home_zip,birth_date,gender].match_rate_excess"
    assert not _checks(score_privacy(real, real, profile, truth))[name]
    independent = score_privacy(real, load("strings", "xs", 0, spark, sample_seed=3), profile, truth)
    assert independent.passed, [c for c in independent.checks if not c.passed]


def test_every_value_leak_class_is_checked(spark: SparkSession) -> None:
    real = load("strings", "xs", 0, spark)
    names = {
        c.name
        for c in score_privacy(
            real, real, profile_tables(real, detect_pii=False), materialize("strings", "xs", 0).manifest
        ).checks
    }
    assert "contacts.session_token.value_leak_rate_excess" in names
    assert "contacts.comment.value_leak_rate_excess" in names
    assert not any("home_zip.value_leak" in n for n in names)


def _independent(spark: SparkSession) -> dict[str, DataFrame]:
    return load("retail", "xs", 0, spark, sample_seed=3)


def _with_patterns(
    profile: Profile,
    table: str,
    column: str,
    regexes: list[str],
    *,
    length_max: int | None = None,
) -> Profile:
    data = profile.model_dump(mode="json")
    target = next(c for t in data["tables"] if t["name"] == table for c in t["columns"] if c["name"] == column)
    string = {**(target.get("string") or {}), "patterns": [{"regex": r, "coverage": 0.5} for r in regexes]}
    if length_max is not None:
        string["length"] = {**(string.get("length") or {}), "min": 0, "max": length_max}
    target["string"] = string
    return Profile.model_validate(data)


def test_empty_synth_fails_every_table(real: dict[str, DataFrame], profile: Profile) -> None:
    score = score_privacy(real, {}, profile, materialize("retail", "xs", 0).manifest)
    assert not score.passed
    assert {c.name for c in score.checks if not c.passed} >= {f"{t}.synth_table_present" for t in real}


def test_missing_and_retyped_columns_fail_explicitly(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    synth = _independent(spark)
    synth["orders"] = synth["orders"].drop("status")
    synth["customers"] = synth["customers"].drop("email")
    synth["products"] = synth["products"].select(
        *(F.encode(F.col(c).cast("string"), "utf-8").alias(c) for c in synth["products"].columns)
    )
    synth["order_items"] = synth["order_items"].limit(0)
    checks = {c.name: c for c in score_privacy(real, synth, profile, materialize("retail", "xs", 0).manifest).checks}
    assert not checks["orders.synth_columns_present"].passed
    assert not checks["customers.email.value_leak_rate_excess"].passed
    assert checks["customers.email.value_leak_rate_excess"].detail == {"unmeasured": 1.0}
    assert checks["products.synth_columns_present"].value == 0.0
    assert not checks["products.copy_rate_excess"].passed
    assert not checks["products.dcr_ratio"].passed
    assert not checks["order_items.synth_rows_present"].passed


def test_obfuscated_literal_regexes_fail_structural_on_sensitive(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    email = real["customers"].orderBy("customer_id").collect()[0]["email"]
    grouped = "".join(f"({c})" if c.isalnum() else re.escape(c) for c in email)
    classes = "".join(f"[{c}]" if c.isalnum() else re.escape(c) for c in email)
    for pattern in (grouped, classes):
        leaky = _with_patterns(profile, "customers", "email", [pattern])
        score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
        detail = {c.name: c for c in score.checks}
        assert detail["profile.sensitive_value_leaks"].detail["sensitive_pattern_not_generalized"] >= 1.0, pattern
        assert detail["profile.k_threshold"].detail["sensitive_pattern_not_generalized"] >= 1.0, pattern
        assert not score.passed


def test_rare_literal_in_a_pattern_fails_the_k_audit(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    sku = real["products"].orderBy("product_id").collect()[0]["sku"]
    pattern = "".join(f"({c})" for c in sku)
    leaky = _with_patterns(profile, "products", "sku", [pattern])
    score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
    detail = {c.name: c for c in score.checks}
    assert detail["profile.k_threshold"].detail == {
        "products.sku pattern 0": 1.0,
        "products.sku pattern 0 literals": 1.0,
    }
    assert detail["profile.sensitive_value_leaks"].passed


def test_broad_patterns_are_not_flagged(spark: SparkSession, real: dict[str, DataFrame], profile: Profile) -> None:
    broad = _with_patterns(profile, "products", "sku", [r"[A-Z]{3}-\d{4}"])
    broad = _with_patterns(broad, "customers", "email", [r"[^\s]+"])
    score = score_privacy(real, _independent(spark), broad, materialize("retail", "xs", 0).manifest)
    assert score.passed, [c for c in score.checks if not c.passed]


def test_literal_email_pattern_fails_structural_on_sensitive(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    leaky = _with_patterns(profile, "customers", "email", [r"[a-z0-9]{3,12}@[a-z]{2,8}\.[a-z]{2,3}"])
    score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
    detail = {c.name: c for c in score.checks}
    assert detail["profile.sensitive_value_leaks"].detail["sensitive_pattern_not_generalized"] >= 1.0
    assert detail["profile.k_threshold"].detail["sensitive_pattern_not_generalized"] >= 1.0
    assert not score.passed


def test_decoy_alternation_fails_structural_and_per_branch(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    decoy = r"(?:(j)(o)(h)(n)[@](x)[.](c)(o)(m)|[a-z0-9@.]{10})"
    sensitive = score_privacy(
        real,
        _independent(spark),
        _with_patterns(profile, "customers", "email", [decoy]),
        materialize("retail", "xs", 0).manifest,
    )
    detail = {c.name: c for c in sensitive.checks}
    assert detail["profile.sensitive_value_leaks"].detail["sensitive_pattern_not_generalized"] >= 1.0
    assert detail["profile.k_threshold"].detail["sensitive_pattern_not_generalized"] >= 1.0
    assert not sensitive.passed

    planted = real["products"].withColumn(
        "sku",
        F.when(F.row_number().over(Window.orderBy("product_id")) == 1, F.lit("john@x.com")).otherwise(F.col("sku")),
    )
    real_planted = {**real, "products": planted}
    non_sensitive = score_privacy(
        real_planted,
        _independent(spark),
        _with_patterns(profile, "products", "sku", [decoy]),
        materialize("retail", "xs", 0).manifest,
    )
    detail = {c.name: c for c in non_sensitive.checks}
    assert not non_sensitive.passed
    assert (
        detail["profile.k_threshold"].detail.get("products.sku pattern 0", 0.0) >= 1.0
        or detail["profile.k_threshold"].detail.get("products.sku pattern 0 literals", 0.0) >= 1.0
        or detail["profile.sensitive_value_leaks"].detail.get("customers.email", 0.0) >= 1.0
    ), detail["profile.k_threshold"].detail


def test_dfa_budget_rejects_adversarial_pattern(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    adversarial = r"(a|b)*a(a|b){25}"
    started = time.perf_counter()
    first = regex.count_matches(adversarial, 21, 29, max_dfa_states=10_000)
    second = regex.count_matches(adversarial, 21, 29, max_dfa_states=10_000)
    assert time.perf_counter() - started < 1.0
    assert first is regex.BUDGET_EXCEEDED
    assert second is regex.BUDGET_EXCEEDED

    # Sensitive column: literal `a` fails the structural rule.
    leaky = _with_patterns(profile, "customers", "email", [adversarial])
    score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
    detail = {c.name: c for c in score.checks}
    assert detail["profile.sensitive_value_leaks"].detail["sensitive_pattern_not_generalized"] >= 1.0
    assert detail["profile.k_threshold"].detail["sensitive_pattern_not_generalized"] >= 1.0
    assert not score.passed

    # Non-sensitive column: the length-cap probe still hits the shared budget.
    budgeted = score_privacy(
        real,
        _independent(spark),
        _with_patterns(profile, "products", "sku", [adversarial]),
        materialize("retail", "xs", 0).manifest,
    )
    detail = {c.name: c for c in budgeted.checks}
    assert detail["profile.sensitive_value_leaks"].detail["regex_budget_exceeded"] >= 1.0
    assert detail["profile.k_threshold"].detail["regex_budget_exceeded"] >= 1.0
    assert not budgeted.passed


def test_unbounded_declared_length_does_not_hide_or_iterate(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    broad = _with_patterns(profile, "products", "sku", [r"a*"], length_max=10**12)
    started = time.perf_counter()
    risks = privacy._pattern_risks(broad, load_config(), set())
    assert time.perf_counter() - started < 1.0
    sku_risks = [r for (table, path, _), r in risks.items() if table == "products" and path == "sku"]
    assert sku_risks and all(not r.budget_exceeded for r in sku_risks)
    score = score_privacy(real, _independent(spark), broad, materialize("retail", "xs", 0).manifest)
    assert score.passed, [c for c in score.checks if not c.passed]
    assert "regex_budget_exceeded" not in {c.name: c for c in score.checks}["profile.k_threshold"].detail


def test_case_class_pattern_fails_structural_on_sensitive(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    for pattern in (
        r"[jJ][oO][hH][nN][@][xX][.][cC][oO][mM]",
        r"[jJ][oO][hH][nN]@x\.com.*",
    ):
        leaky = _with_patterns(profile, "customers", "email", [pattern], length_max=10**12)
        score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
        detail = {c.name: c for c in score.checks}
        assert detail["profile.sensitive_value_leaks"].detail["sensitive_pattern_not_generalized"] >= 1.0, pattern
        assert not score.passed


def test_dialect_rejects_comments_flags_lookarounds_and_named_groups(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    for pattern in (
        r"(?#john@x.com)[^\s]+",
        r"(?i)JOHN@X\.COM",
        r"(?=john)[^\s]+",
        r"(?P<john_x_com>a)",
    ):
        leaky = _with_patterns(profile, "customers", "email", [pattern])
        score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
        detail = {c.name: c for c in score.checks}
        assert detail["profile.sensitive_value_leaks"].detail["pattern_not_in_dialect"] >= 1.0, pattern
        assert detail["profile.k_threshold"].detail["pattern_not_in_dialect"] >= 1.0, pattern
        assert not score.passed


def test_sensitive_value_in_non_regex_profile_field_fails_raw_scan(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    email = real["customers"].orderBy("customer_id").collect()[0]["email"]
    data = profile.model_dump(mode="json")
    products = next(t for t in data["tables"] if t["name"] == "products")
    sku = next(c for c in products["columns"] if c["name"] == "sku")
    sku["string"] = {**(sku.get("string") or {}), "top_values": [{"value": email, "frequency": 0.1}]}
    leaky = Profile.model_validate(data)
    score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
    _assert_counted_once_at_top_values(score)


def _assert_counted_once_at_top_values(score: PrivacyScore) -> None:
    """The full scan locates the planted email once, so the sampled text scan does not count it again."""
    detail = {c.name: c for c in score.checks}
    for name in ("profile.sensitive_value_leaks", "profile.k_threshold"):
        hits = detail[name].detail
        located = [k for k in hits if k.startswith("sensitive_value_in_profile:customers.email:")]
        assert located and all("top_values" in k for k in located), located
        assert hits["sensitive_value_in_profile"] == len(located)
        assert "sensitive_value_in_profile_text" not in hits
        assert detail[name].value >= 1.0
    assert not score.passed


def test_split_sensitive_value_across_source_types_fails_closed_strings(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    data = profile.model_dump(mode="json")
    email_col = next(
        c for t in data["tables"] if t["name"] == "customers" for c in t["columns"] if c["name"] == "email"
    )
    sku = next(c for t in data["tables"] if t["name"] == "products" for c in t["columns"] if c["name"] == "sku")
    email_col["source_type"] = "john"
    sku["source_type"] = "@x.com"
    leaky = Profile.model_validate(data)
    score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
    detail = {c.name: c for c in score.checks}
    assert detail["profile.sensitive_value_leaks"].detail["unexpected_profile_string"] >= 2.0
    assert detail["profile.k_threshold"].detail["unexpected_profile_string"] >= 2.0
    assert not score.passed


def test_percent_encoded_sensitive_value_fails_raw_scan(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    email = real["customers"].orderBy("customer_id").collect()[0]["email"]
    encoded = email.replace("@", "%40")
    data = profile.model_dump(mode="json")
    sku = next(c for t in data["tables"] if t["name"] == "products" for c in t["columns"] if c["name"] == "sku")
    sku["string"] = {**(sku.get("string") or {}), "top_values": [{"value": encoded, "frequency": 0.1}]}
    leaky = Profile.model_validate(data)
    score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
    _assert_counted_once_at_top_values(score)


def test_source_type_not_matching_schema_fails_closed_strings(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    data = profile.model_dump(mode="json")
    sku = next(c for t in data["tables"] if t["name"] == "products" for c in t["columns"] if c["name"] == "sku")
    sku["source_type"] = "varchar(32)"
    leaky = Profile.model_validate(data)
    score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
    detail = {c.name: c for c in score.checks}
    assert detail["profile.sensitive_value_leaks"].detail["unexpected_profile_string"] >= 1.0
    assert any(
        key.startswith("unexpected_profile_string:$") and key.endswith(".source_type")
        for key in detail["profile.sensitive_value_leaks"].detail
    )
    assert not score.passed


def _grouped_literal_pattern(value: str) -> str:
    return "".join(f"({c})" if c.isalnum() else re.escape(c) for c in value)


def test_unsampled_sensitive_value_in_non_sensitive_pattern_fails(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile, monkeypatch: pytest.MonkeyPatch
) -> None:
    email = real["customers"].orderBy("customer_id").collect()[0]["email"]
    monkeypatch.setattr(privacy, "_sample_values", lambda *args, **kwargs: [])
    for pattern in (_grouped_literal_pattern(email), f"[{email[0]}{email[0].upper()}]{re.escape(email[1:])}"):
        leaky = _with_patterns(profile, "products", "sku", [pattern])
        score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
        detail = {c.name: c for c in score.checks}
        assert detail["profile.sensitive_value_leaks"].detail["sensitive_value_in_profile"] >= 1.0, pattern
        assert any(
            key.startswith("sensitive_value_in_profile:customers.email:")
            for key in detail["profile.sensitive_value_leaks"].detail
        ), pattern
        assert detail["profile.sensitive_value_leaks"].detail.get("sensitive_value_in_profile_text", 0.0) == 0.0
        assert not score.passed


def _plant_email(real: dict[str, DataFrame], value: str) -> dict[str, DataFrame]:
    order = Window.orderBy("customer_id")
    customers = real["customers"].withColumn(
        "email", F.when(F.row_number().over(order) == 1, F.lit(value)).otherwise(F.col("email"))
    )
    return {**real, "customers": customers}


def test_unsampled_medium_two_choice_language_fails(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 2^14 = 16384 lies between max_enumerated_strings (10k) and min_regex_language (1e6).
    planted = "a" * 14
    pattern = "[ab]" * 14
    assert 10_000 < 2**14 < 1_000_000
    monkeypatch.setattr(privacy, "_sample_values", lambda *args, **kwargs: [])
    leaky = _with_patterns(profile, "products", "sku", [pattern])
    score = score_privacy(
        _plant_email(real, planted), _independent(spark), leaky, materialize("retail", "xs", 0).manifest
    )
    detail = {c.name: c for c in score.checks}
    assert detail["profile.sensitive_value_leaks"].detail["sensitive_value_in_profile"] >= 1.0
    assert any(
        key.startswith("sensitive_value_in_profile:customers.email:") and key.endswith(":0")
        for key in detail["profile.sensitive_value_leaks"].detail
    )
    assert not score.passed


def test_uppercase_only_branch_matches_raw_sensitive_value(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Dialect branches are case-sensitive; matching only folded values would miss this uppercase-only class.
    planted = "A" * 14
    pattern = "[AB]{14}"
    assert 10_000 < 2**14 < 1_000_000
    monkeypatch.setattr(privacy, "_sample_values", lambda *args, **kwargs: [])
    leaky = _with_patterns(profile, "products", "sku", [pattern])
    score = score_privacy(
        _plant_email(real, planted), _independent(spark), leaky, materialize("retail", "xs", 0).manifest
    )
    detail = {c.name: c for c in score.checks}
    assert detail["profile.sensitive_value_leaks"].detail["sensitive_value_in_profile"] >= 1.0
    assert any(
        key.startswith("sensitive_value_in_profile:customers.email:") and key.endswith(":0")
        for key in detail["profile.sensitive_value_leaks"].detail
    )
    assert not score.passed


def test_unsampled_huge_two_choice_language_passes_threshold(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 2^22 > min_regex_language (1e6): documents the language-size threshold.
    planted = "a" * 22
    pattern = "[ab]" * 22
    assert 2**22 > 1_000_000
    monkeypatch.setattr(privacy, "_sample_values", lambda *args, **kwargs: [])
    leaky = _with_patterns(profile, "products", "sku", [pattern])
    score = score_privacy(
        _plant_email(real, planted), _independent(spark), leaky, materialize("retail", "xs", 0).manifest
    )
    detail = {c.name: c for c in score.checks}
    assert detail["profile.sensitive_value_leaks"].detail.get("sensitive_value_in_profile", 0.0) == 0.0
    assert detail["profile.sensitive_value_leaks"].passed


def test_example_profiles_pass_closed_strings() -> None:
    for path in sorted(_EXAMPLES.glob("*.json")):
        raw = json.loads(path.read_text())
        profile = Profile.model_validate(raw)
        assert privacy._unexpected_profile_strings(profile, {}, data=raw) == {}, path.name


def test_baseline_profiles_of_every_xs_dataset_pass_closed_strings(spark: SparkSession) -> None:
    for name in DATASETS:
        real = load(name, "xs", 0, spark)
        profile = profile_tables(real, detect_pii=False)
        assert privacy._unexpected_profile_strings(profile, real) == {}, name


def test_partial_row_copying_is_detected(spark: SparkSession, real: dict[str, DataFrame], profile: Profile) -> None:
    synth = _independent(spark)
    copied = ["email", "signup_date", "country"]
    order = Window.orderBy("customer_id")
    kept = synth["customers"].drop(*copied).withColumn("__r", F.row_number().over(order))
    source = real["customers"].select(*copied, F.row_number().over(order).alias("__r"))
    synth["customers"] = kept.join(source, "__r").select(*real["customers"].columns)
    checks = {c.name: c for c in score_privacy(real, synth, profile, materialize("retail", "xs", 0).manifest).checks}
    assert checks["customers.copy_rate_excess"].passed
    partial = checks["customers.partial_copy_rate_excess"]
    assert not partial.passed
    assert partial.value > 0.9
    assert partial.detail["failed_pairs"] >= 3


def test_dcr_weights_each_column_at_most_about_one() -> None:
    reference = pd.DataFrame({"n": [0.0, 1.0, 2.0, 3.0], "c": ["a", "b", "a", "b"], "s": ["x1", "x2", "x3", "x4"]})
    kinds = {"n": "numeric", "c": "categorical", "s": "string"}
    encoder = stats.Encoder(reference, kinds, 20)
    row = reference.iloc[[0]]
    flipped = row.assign(c="b")
    distance = privacy._closest(encoder, flipped, row)
    assert distance[0] == pytest.approx(1.0)
    renamed = row.assign(s="zz")
    one_string = privacy._closest(encoder, renamed, row)[0] ** 2
    assert 1.0 <= one_string <= 2.0 + 1e-9
    shifted = row.assign(n=2.0)
    assert privacy._closest(encoder, shifted, row)[0] == pytest.approx(0.5)


def test_literal_split_across_groups_fails_structural_on_sensitive(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    email = real["customers"].orderBy("customer_id").collect()[0]["email"]
    local, domain = email.split("@")
    patterns = [
        "".join(f"({c})" for c in local[:4]) + r"[a-z.0-9]{0,30}@" + re.escape(domain),
        f"({email[0]}|{email[0].upper()})" + "".join(f"({c})" if c.isalnum() else re.escape(c) for c in email[1:]),
    ]
    for pattern in patterns:
        leaky = _with_patterns(profile, "customers", "email", [pattern])
        score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
        detail = {c.name: c for c in score.checks}
        assert detail["profile.sensitive_value_leaks"].detail["sensitive_pattern_not_generalized"] >= 1.0, pattern
        assert not score.passed


def test_generalized_sensitive_pattern_and_shared_sku_literal_pass(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    broad = _with_patterns(profile, "customers", "email", [r"[^\s]+"])
    # Non-sensitive SKU: a short shared punctuation literal is below min_literal_len and the language is large.
    broad = _with_patterns(broad, "products", "sku", [r"[A-Z]{3}-\d{4}"])
    score = score_privacy(real, _independent(spark), broad, materialize("retail", "xs", 0).manifest)
    assert score.passed, [c for c in score.checks if not c.passed]


def _country_counts(real: dict[str, DataFrame]) -> dict[str, int]:
    return {r["country"]: int(r["count"]) for r in real["customers"].groupBy("country").count().collect()}


def _status_counts(real: dict[str, DataFrame]) -> dict[str, int]:
    return {r["status"]: int(r["count"]) for r in real["orders"].groupBy("status").count().collect()}


def _with_conditioning(profile: Profile, real: dict[str, DataFrame]) -> Profile:
    """Returns a profile with k-safe orders→customers conditioning on country/status."""
    data = profile.model_dump(mode="json")
    countries = _country_counts(real)
    statuses = _status_counts(real)
    k = profile.privacy.min_value_count
    customers = next(t for t in data["tables"] if t["name"] == "customers")
    orders = next(t for t in data["tables"] if t["name"] == "orders")
    country_col = next(c for c in customers["columns"] if c["name"] == "country")
    status_col = next(c for c in orders["columns"] if c["name"] == "status")
    chosen_country = next(v for v, c in sorted(countries.items(), key=lambda item: -item[1]) if c >= k)
    chosen_status = next(v for v, c in sorted(statuses.items(), key=lambda item: -item[1]) if c >= k)
    country_n = countries[chosen_country]
    status_n = statuses[chosen_status]
    country_col["string"] = {
        **(country_col.get("string") or {}),
        "top_values": [{"value": chosen_country, "frequency": country_n / customers["row_count"]}],
    }
    status_col["string"] = {
        **(status_col.get("string") or {}),
        "top_values": [{"value": chosen_status, "frequency": status_n / orders["row_count"]}],
    }
    data["relationships"] = [
        {
            "child_table": "orders",
            "child_columns": ["customer_id"],
            "parent_table": "customers",
            "parent_columns": ["customer_id"],
            "coverage": 1.0,
            "conditioning": {
                "parent_column": "country",
                "child_column": "status",
                "cells": [
                    {
                        "parent_value": chosen_country,
                        "parent_count": country_n,
                        "fan_out": {"mean": 2.0, "contributing_parents": country_n, "stddev": 0.5},
                        "child_values": [{"value": chosen_status, "count": status_n, "parent_count": country_n}],
                    }
                ],
            },
        }
    ]
    return Profile.model_validate(data)


def test_safe_conditioning_passes_privacy_guard(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    conditioned = _with_conditioning(profile, real)
    assert privacy._unexpected_profile_strings(conditioned, real) == {}
    dump = conditioned.model_dump(mode="json")
    structural = privacy._structural_paths(dump, real)
    assert any(p.endswith(".conditioning.parent_column") for p in structural)
    assert any(p.endswith(".conditioning.child_column") for p in structural)
    assert not any(".parent_value" in p or ".child_values[" in p for p in structural)
    score = score_privacy(real, _independent(spark), conditioned, materialize("retail", "xs", 0).manifest)
    assert score.passed, [c for c in score.checks if not c.passed]


def test_conditioning_fake_column_fails_closed_strings(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    safe = _with_conditioning(profile, real)
    data = safe.model_dump(mode="json")
    data["relationships"][0]["conditioning"]["parent_column"] = "not_a_real_column"
    unexpected = privacy._unexpected_profile_strings(safe, real, data=data)
    assert unexpected["unexpected_profile_string"] >= 1.0
    assert any(
        key.endswith(".conditioning.parent_column")
        for key in unexpected
        if key.startswith("unexpected_profile_string:")
    )
    structural = privacy._structural_paths(data, real)
    assert not any(p.endswith(".conditioning.parent_column") for p in structural)


def test_conditioning_planted_sensitive_value_fails(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    email = real["customers"].orderBy("customer_id").collect()[0]["email"]
    data = _with_conditioning(profile, real).model_dump(mode="json")
    cell = data["relationships"][0]["conditioning"]["cells"][0]
    cell["parent_value"] = email
    customers = next(t for t in data["tables"] if t["name"] == "customers")
    country = next(c for c in customers["columns"] if c["name"] == "country")
    country["string"]["top_values"] = [{"value": email, "frequency": 1.0}]
    leaky = Profile.model_validate(data)
    score = score_privacy(real, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
    detail = {c.name: c for c in score.checks}
    assert not detail["profile.sensitive_value_leaks"].passed
    assert not score.passed


def test_conditioning_sub_k_cell_fails_k_threshold(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    data = _with_conditioning(profile, real).model_dump(mode="json")
    customers = next(t for t in data["tables"] if t["name"] == "customers")
    country = next(c for c in customers["columns"] if c["name"] == "country")
    rare = "ZZ"
    k = profile.privacy.min_value_count
    country["string"]["top_values"] = [{"value": rare, "frequency": max(k, 10) / customers["row_count"]}]
    cell = data["relationships"][0]["conditioning"]["cells"][0]
    cell["parent_value"] = rare
    cell["parent_count"] = k
    cell["fan_out"]["contributing_parents"] = k
    cell["child_values"][0]["parent_count"] = k
    planted = real["customers"].withColumn(
        "country",
        F.when(F.row_number().over(Window.orderBy("customer_id")) == 1, F.lit(rare)).otherwise(F.col("country")),
    )
    frames = {**real, "customers": planted}
    leaky = Profile.model_validate(data)
    score = score_privacy(frames, _independent(spark), leaky, materialize("retail", "xs", 0).manifest)
    detail = {c.name: c for c in score.checks}
    assert not detail["profile.k_threshold"].passed
    assert any("conditioning" in key for key in detail["profile.k_threshold"].detail)
    assert not score.passed


def test_conditioning_unpublished_value_fails_validation(real: dict[str, DataFrame], profile: Profile) -> None:
    data = _with_conditioning(profile, real).model_dump(mode="json")
    data["relationships"][0]["conditioning"]["cells"][0]["parent_value"] = "unpublished-country"
    with pytest.raises(ValidationError):
        Profile.model_validate(data)


def _bin_conditioning_profile(
    *,
    edges: list[int],
    generalized_outer_edges: bool,
    parent_count: int,
    k: int = 2,
    first_bin: bool = False,
) -> Profile:
    """Minimal profile with one parent_bin conditioning cell on a histogram bin.

    Attaches conditioning via `model_copy` so the guard can be tested independently of the feat-tip
    `zip(..., strict=True)` histogram-bin check (fixed in rsi-0018).
    """
    lower, upper = (edges[0], edges[1]) if first_bin else (edges[-2], edges[-1])
    encoded = [str(edge) for edge in edges]
    bins = len(edges) - 1
    counts = [parent_count] + [2] * (bins - 1) if first_bin else [2] * (bins - 1) + [parent_count]
    base = Profile.model_validate(
        {
            "spec_version": "0.4.0",
            "created_at": "2024-01-01T00:00:00Z",
            "engine": {"name": "pyspark", "version": "4.0.0"},
            "privacy": {"min_value_count": k},
            "tables": [
                {
                    "name": "parent",
                    "row_count": parent_count + 2,
                    "columns": [
                        {
                            "name": "id",
                            "logical_type": "int64",
                            "source_type": "bigint",
                            "nullable": False,
                            "null_fraction": 0.0,
                        },
                        {
                            "name": "bucket",
                            "logical_type": "int64",
                            "source_type": "bigint",
                            "nullable": False,
                            "null_fraction": 0.0,
                            "numeric": {
                                "histogram": {
                                    "edges": encoded,
                                    "counts": counts,
                                    "generalized_outer_edges": generalized_outer_edges,
                                }
                            },
                        },
                    ],
                    "primary_key": {"columns": ["id"], "confidence": 1.0},
                },
                {
                    "name": "child",
                    "row_count": parent_count,
                    "columns": [
                        {
                            "name": "parent_id",
                            "logical_type": "int64",
                            "source_type": "bigint",
                            "nullable": False,
                            "null_fraction": 0.0,
                        }
                    ],
                },
            ],
        }
    )
    cell = ConditioningCell(
        parent_bin=ConditioningBin(lower=str(lower), upper=str(upper)),
        parent_count=parent_count,
        fan_out=ConditionedFanOutStats(mean=1.0, contributing_parents=parent_count, stddev=0.0),
    )
    relationship = Relationship(
        child_table="child",
        child_columns=["parent_id"],
        parent_table="parent",
        parent_columns=["id"],
        coverage=1.0,
        conditioning=RelationshipConditioning(parent_column="bucket", cells=[cell]),
    )
    return base.model_copy(update={"relationships": [relationship]})


def test_conditioning_histogram_bin_last_edge_and_missing_column(spark: SparkSession) -> None:
    """Last-bin cells count the inclusive edge; generalized outer edges stay unbounded; missing columns fail closed."""
    k = 2
    # Exact last edge: value == upper must count in the last bin.
    exact = _bin_conditioning_profile(edges=[0, 10, 20], generalized_outer_edges=False, parent_count=3, k=k)
    parents = spark.createDataFrame([(i, 20 if i < 3 else 5) for i in range(5)], "id long, bucket long")
    children = spark.createDataFrame([(i,) for i in range(3)], "parent_id long")
    assert privacy._conditioning_k_violations(exact, {"parent": parents, "child": children}, k) == {}

    # Generalized last edge lies above the data; unbounded-above counting still covers the cell.
    generalized = _bin_conditioning_profile(edges=[0, 10, 30], generalized_outer_edges=True, parent_count=3, k=k)
    wide = spark.createDataFrame([(i, 12 + i) for i in range(3)] + [(3, 5), (4, 5)], "id long, bucket long")
    assert privacy._conditioning_k_violations(generalized, {"parent": wide, "child": children}, k) == {}

    # A value past the published upper still counts when outer edges are generalized (no false under-count).
    past = spark.createDataFrame([(0, 12), (1, 35), (2, 35), (3, 5), (4, 5)], "id long, bucket long")
    assert privacy._conditioning_k_violations(generalized, {"parent": past, "child": children}, k) == {}

    # Generalized first bin is unbounded below so values under the published lower edge still count.
    first = _bin_conditioning_profile(
        edges=[10, 20, 30], generalized_outer_edges=True, parent_count=3, k=k, first_bin=True
    )
    low = spark.createDataFrame([(0, -1), (1, 0), (2, 15), (3, 25), (4, 25)], "id long, bucket long")
    assert privacy._conditioning_k_violations(first, {"parent": low, "child": children}, k) == {}

    missing = privacy._conditioning_k_violations(exact, {"parent": parents.drop("bucket"), "child": children}, k)
    assert missing and all("conditioning" in key for key in missing)


def test_dcr_collects_full_synth_rows_before_projecting(spark: SparkSession, monkeypatch: pytest.MonkeyPatch) -> None:
    """DCR must hash full synth rows; projecting to shared columns first reintroduces the sampling bias."""
    n = 400
    real_pdf = pd.DataFrame({"id": np.arange(n), "group": np.arange(n) % 4, "value": np.linspace(0, 1, n)})
    synth_pdf = real_pdf.assign(noise=np.arange(n) * 0.01)
    holdout_pdf = real_pdf.iloc[::-1].reset_index(drop=True)
    truth = Table(
        name="t",
        row_count=n,
        columns=(
            Column(name="id", type="bigint", unique=True),
            Column(name="group", type="bigint"),
            Column(name="value", type="double"),
        ),
    )
    seen: list[list[str]] = []
    real_collect = privacy.collect

    def wrapped(df: DataFrame, truth: Table | None, rows: int, cap: int, seed: int) -> object:
        seen.append(list(df.columns))
        return real_collect(df, truth, rows, cap, seed)

    monkeypatch.setattr(privacy, "collect", wrapped)
    real_df = spark.createDataFrame(real_pdf)
    synth_df = spark.createDataFrame(synth_pdf)
    holdout_df = spark.createDataFrame(holdout_pdf)
    check = privacy._dcr(
        truth, real_df, synth_df, holdout_df, seed=0, config=load_config(), shared=["id", "group", "value"]
    )
    assert check.name.endswith(".dcr_ratio")
    # collect order: real, synth, holdout — synth must still include the non-shared column.
    assert any("noise" in cols for cols in seen), seen


def _collision(
    real: dict[str, DataFrame], profile: Profile, email: str | None = None
) -> tuple[dict[str, DataFrame], dict, str]:
    """Returns real frames whose first customer's email is a k-safe `orders.status` value published as a top value."""
    k = profile.privacy.min_value_count
    status = next(v for v, n in sorted(_status_counts(real).items(), key=lambda i: -i[1]) if n >= k and len(v) >= 5)
    planted = real["customers"].withColumn(
        "email",
        F.when(F.row_number().over(Window.orderBy("customer_id")) == 1, F.lit(email or status)).otherwise(
            F.col("email")
        ),
    )
    data = profile.model_dump(mode="json")
    orders = next(t for t in data["tables"] if t["name"] == "orders")
    column = next(c for c in orders["columns"] if c["name"] == "status")
    column["string"] = {**(column.get("string") or {}), "top_values": [{"value": status, "frequency": 0.5}]}
    return {**real, "customers": planted}, data, status


def _profile_check(spark: SparkSession, frames: dict[str, DataFrame], data: dict) -> dict:
    score = score_privacy(
        frames, _independent(spark), Profile.model_validate(data), materialize("retail", "xs", 0).manifest
    )
    return {c.name: c for c in score.checks}


def test_k_safe_cross_column_collision_is_excused(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    frames, data, _ = _collision(real, profile)
    detail = _profile_check(spark, frames, data)
    for name in ("profile.sensitive_value_leaks", "profile.k_threshold"):
        assert detail[name].passed, detail[name].detail
        assert detail[name].detail[privacy.EXCUSED] >= 1.0
    assert detail["profile.sensitive_value_leaks"].detail[privacy.EXCUSED] >= 2.0


def test_collision_with_a_sub_k_literal_fails(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    email = real["customers"].orderBy("customer_id").collect()[0]["email"]
    frames, data, _ = _collision(real, profile, email)
    orders = next(t for t in data["tables"] if t["name"] == "orders")
    column = next(c for c in orders["columns"] if c["name"] == "status")
    column["string"]["top_values"] = [{"value": email, "frequency": 0.5}]
    planted = real["orders"].withColumn(
        "status",
        F.when(F.row_number().over(Window.orderBy("order_id")) == 1, F.lit(email)).otherwise(F.col("status")),
    )
    detail = _profile_check(spark, {**frames, "orders": planted}, data)
    leaks = detail["profile.sensitive_value_leaks"]
    assert not leaks.passed
    assert any(k.startswith("sensitive_value_in_profile:customers.email:") and "top_values" in k for k in leaks.detail)
    assert privacy.EXCUSED not in leaks.detail


def test_collision_in_a_pattern_fails(spark: SparkSession, real: dict[str, DataFrame], profile: Profile) -> None:
    frames, data, status = _collision(real, profile)
    orders = next(t for t in data["tables"] if t["name"] == "orders")
    column = next(c for c in orders["columns"] if c["name"] == "status")
    column["string"]["patterns"] = [{"regex": re.escape(status), "coverage": 0.5}]
    leaks = _profile_check(spark, frames, data)["profile.sensitive_value_leaks"]
    assert not leaks.passed
    assert any(k.startswith("sensitive_value_in_profile:customers.email:") and "patterns" in k for k in leaks.detail)


def test_collision_with_the_sensitive_columns_own_top_value_fails(
    spark: SparkSession, real: dict[str, DataFrame], profile: Profile
) -> None:
    frames, data, status = _collision(real, profile)
    customers = next(t for t in data["tables"] if t["name"] == "customers")
    column = next(c for c in customers["columns"] if c["name"] == "email")
    column["string"] = {**(column.get("string") or {}), "top_values": [{"value": status, "frequency": 0.1}]}
    leaks = _profile_check(spark, frames, data)["profile.sensitive_value_leaks"]
    assert not leaks.passed
    own = f"sensitive_value_in_profile:customers.email:$.tables[{data['tables'].index(customers)}].columns["
    assert any(k.startswith(own) and "top_values" in k for k in leaks.detail)


def test_substring_of_a_k_safe_literal_fails(spark: SparkSession, real: dict[str, DataFrame], profile: Profile) -> None:
    _, _, status = _collision(real, profile)
    frames, data, _ = _collision(real, profile, status[:-1])
    leaks = _profile_check(spark, frames, data)["profile.sensitive_value_leaks"]
    assert not leaks.passed
    assert any(k.startswith("sensitive_value_in_profile:customers.email:") and "top_values" in k for k in leaks.detail)
