# dbldatagen-profiler

`dbldatagen-profiler` profiles one or more datasets into a portable JSON **profile**. A profile records the
structure needed to generate realistic synthetic data (schema, null rates, distributions, string patterns, keys,
constraints, and relationships between tables) without storing raw rows. dbldatagen, or any other generator, can
read the profile to produce benchmark data.

The package is a separate distribution that lives next to the `dbldatagen` source and is a member of the repository's
uv workspace. It does not change the `dbldatagen` package.

## Layout

```
profiler/
  pyproject.toml                  distribution `dbldatagen-profiler`
  src/dbldatagen_profiler/
    model/                        profile spec as pydantic models
    engines/spark/                baseline PySpark profiling engine
    engines/streaming/            incremental profiling with Spark Structured Streaming
    cli.py                        `dbldatagen-profile` command
  spec/
    profile.schema.json           JSON Schema generated from the model
    examples/                     hand-written example profiles
  tests/
```

## Running

From the repository root:

```bash
uv run --package dbldatagen-profiler dbldatagen-profile validate profiler/spec/examples/single_table.json
uv run --package dbldatagen-profiler dbldatagen-profile schema
make profiler-test
make profiler-lint
```

Profile one or more local datasets with PySpark:

```bash
uv run --package dbldatagen-profiler --all-extras dbldatagen-profile profile \
  --table customers=data/customers.parquet \
  --table orders=data/orders.parquet \
  --format parquet -o profile.json
```

The input format may be `parquet`, `csv`, or `delta`. PySpark is an optional extra; install
`dbldatagen-profiler[spark]` when using the engine as a library.

### Streaming

`dbldatagen_profiler.engines.streaming` profiles data as it arrives. Each micro-batch is reduced to a mergeable
state (one Spark aggregate per nesting level, like the batch engine), and states are merged on the driver:

```python
from dbldatagen_profiler.engines.streaming import StreamingProfiler, merge_states, profile_states, state_for_dataframe

profiler = StreamingProfiler({"orders": spark.readStream.schema(schema).parquet(path)}, checkpoint_dir="ckpt")
profiler.start()               # writeStream.foreachBatch, trigger "availableNow" (default) or e.g. "30 seconds"
snapshot = profiler.profile()  # spec-valid profile of every batch merged so far; callable at any time
profiler.await_termination()
profiler.stop()

state = merge_states(state_for_dataframe(df_a), state_for_dataframe(df_b))  # a batch DataFrame as one micro-batch
profile = profile_states({"orders": state})
```

From the command line, for file sources:

```bash
uv run --package dbldatagen-profiler --all-extras dbldatagen-profile stream \
  --table orders=data/orders --format parquet --checkpoint ckpt --trigger availableNow -o profile.json
```

With an interval trigger the command runs until interrupted and rewrites `profile.json` every 10 seconds.

The streaming engine requires pyspark 3.5 or later (for Spark's `hll_sketch_agg`); `StreamingProfiler` and
`dbldatagen-profile stream` fail with a clear error on older versions. The batch engine still supports pyspark 3.4.1.
Quantiles and cross-column dependencies are batch-only because streaming checkpoints do not retain mergeable
percentile sketches or cross-column moments. Discovered primary and unique keys, relationships (with fan-out and
`conditioning`), and the literal suppression on key and foreign-key columns are also batch-only: the streaming engine
does no key or foreign-key discovery, so its key columns keep min/max literals. Streaming parity for these fields is
follow-up P3.1b.

A snapshot equals the batch profile of the same rows on these statistics: row count, null fraction, nested
`value_count`, numeric and temporal min/max (lossless for decimal and int64), string and collection length
min/max/mean, and boolean true fraction. Numeric mean/stddev and collection length stddev are merged in floating
point (Chan et al.) and match to rounding error. Distinct counts come from Spark's built-in HyperLogLog sketch
(Apache DataSketches HLL, lgConfigK 12) and are marked `exact: false`. Merging sketches is order-independent, so
the estimate does not depend on how rows are split into batches. DataSketches documents the relative standard error
of a merged HLL sketch as about 1.04/√K with K = 2^lgConfigK, which is 1.63% at lgConfigK 12 (`DISTINCT_RELATIVE_ERROR`).
The tests check estimates over 200,000 distinct values against three times that error.

State is written atomically, as versioned JSON, to `<checkpoint>/<table>/state.json` after every batch, with the set
of merged batch ids; the file and its directory are fsynced. Spark's own checkpoint is `<checkpoint>/<table>/spark`.
A batch whose id is already merged (a replay after a crash) is skipped, so restarts neither double-count nor lose
batches, in whatever order batches arrive. Loading a checkpoint never executes code; a tampered file or an unknown
version fails with a clear error. In the file, sketches are base64, int64, decimal, and exact length totals are
decimal strings, and floats are `float.hex` strings. The checkpoint must be on a local filesystem.

PII detection runs on the first `pii_warmup_rows` rows (default 10,000) in arrival order. Once a table has seen that
many rows the detection result is frozen, so later batches do not change semantic labels, and the raw rows are
dropped from the checkpoint. Arrival order is the micro-batch id, then, within a batch, the file sort key (file
modification time, file path) and the row position in the file. A stream cannot wait for data that might arrive
later, so rows in a later batch never enter the warmup set, even if their file has an earlier name or modification
time. A file that arrives after the freeze is still profiled into every statistic, but it never changes the frozen
labels. Spark's file source takes files in modification-time order, so for files present when the stream starts the
frozen labels do not depend on how the files are split into micro-batches. Row position is the Parquet row index;
for JSON, rows within a file are ordered by the batch engine's xxhash64 sampling key. For non-file sources, rows
within a batch are ordered by that sampling key alone. When a table has no more rows than the warmup, the sample is every row, as in the batch engine, so semantics
and quasi-identifier sets equal the batch profile's. Until the warmup ends the checkpoint holds those raw rows as
JSON; keep the checkpoint directory as private as the source data. Values of interval (other than day-time),
variant, and spatial types are not kept in the sample. Snapshots follow the same privacy rules as batch profiles. A
PII handling policy (`pii_policy`) is not supported yet.

## The profile spec

The spec is defined by the pydantic models in `dbldatagen_profiler.model`. `profiler/spec/profile.schema.json` is
generated from them so that engines in other languages can validate their output. After changing the model,
regenerate it with:

```bash
uv run --package dbldatagen-profiler dbldatagen-profile schema -o profiler/spec/profile.schema.json
```

A test fails if the committed schema is out of date.

A profile contains:

- `spec_version`, `created_at`, `engine` (name and version), a `privacy` block, and optional `source` metadata.
  Source metadata describes where the data came from and how it was sampled; it never holds data values.
- `tables`: each table has a `row_count` and at least one column, plus optional `primary_key` and `unique_keys`
  candidates with a confidence, `check_constraints` (range, enumeration, column comparison, or SQL expression with a
  `dialect`, each with the fraction of rows that satisfy it), and pairwise `dependencies` (Pearson, Spearman,
  Cramér's V, correlation ratio).
- `columns`: each column has a `logical_type`, the `source_type` string, `nullable`, and `null_fraction`. Optional
  blocks add the distinct count, a cardinality bucket, and type-specific statistics: `numeric` (min, max, mean,
  stddev, quantiles, histogram), `string` (lengths, regex patterns with coverage, top values), `temporal`, `boolean`,
  and `collection_length` for arrays and maps. Struct, array, and map columns describe their nested fields in
  `children`.
- `relationships`: foreign keys from child columns to parent columns, with coverage, confidence, and fan-out. Fan-out
  counts child rows for every parent key, including keys with none; child keys that match no parent are left out and
  show up in `coverage` instead.
- The batch Spark engine verifies a bounded, name-led set of primary and unique-key candidates using exact non-null
  uniqueness. It then verifies type-compatible, name-matched inclusion dependencies across tables. Only complete
  inclusion dependencies are emitted; fan-out is omitted unless at least `privacy.min_value_count` parent keys support
  it. Exact numeric, temporal, and string literals are suppressed on discovered key and foreign-key columns. Names
  must tie the child column to the parent key or table (`customer_id` for `customers`, a shared `_sk` stem); bare
  `id`/`key` columns never match across tables. At most 16 key candidates are checked per table. Spark work: single-column
  keys come from the profile's exact distinct counts (no job); composite candidates take one aggregate per table, and
  only when no single-column key holds; all name-matched child candidates of one parent key are verified (inclusion,
  coverage, fan-out) in one Spark action.
- `relationships[].conditioning`: for each discovered foreign key, the Spark engine scores up to 8 parent columns whose
  values the parent already publishes (string `top_values` or integer histogram bins) and up to 8 published child
  categoricals, in one grouped Spark action per parent key, shared by every relationship that references it. It keeps the parent column with the largest effect
  that passes a test at the 0.001 level: one-way ANOVA (exact F test) of `log1p(fan-out)` across cells, or chi-square of the child
  categorical's distinct-parent counts across cells. The log scale and parent counts keep a few heavy parents from
  passing as an attribute effect. Each cell covers at least `privacy.min_value_count` parents and carries the mean
  fan-out. A cell is dropped, and its parents fall back to the global fan-out, when fewer than `min_value_count` of
  its parents have children or one parent holds more than half of its children. `contributing_parents` and `stddev`
  are added only when at least `2 * min_value_count` parents in the cell have children. Child values need
  `min_value_count` child rows and distinct parents, must be published child `top_values`, and are kept for a cell
  only when they cover at least 90% of its non-null children.
- `dependencies`: the Spark engine computes Pearson correlation for at most 64 top-level numeric/temporal pairs in a
  separate aggregate: one additional Spark job per table when candidate pairs exist, with at most 128 expressions.
  Keeping those expressions out of the marginal aggregate prevents wide tables from exhausting the driver. Pairs are
  selected deterministically by increasing distance in schema order, then by the left column's schema position, so
  adjacent columns are considered first and a 200-column table does not generate every possible pair.
  Temporal-temporal and conventionally named ID/key pairs are not candidates, and correlations with absolute value
  above 0.999 are omitted. A dependency requires at least
  `privacy.min_value_count` paired finite values and a finite correlation. Numeric values are converted to doubles;
  dates to UTC epoch days; timestamps, timestamp-without-time-zone, and times to UTC epoch seconds. The profile
  contains only the aggregate coefficient and column names, never source values or row samples. Dependencies are
  batch-only.
- `semantic`: optional PII class, sensitivity, confidence, and value-free detection evidence. Each evidence entry is a
  `method` from a fixed set (`EvidenceMethod`, e.g. `column_name`, `email`, `luhn`, `sample_uniqueness`) and its sampled
  `match_rate`; unknown methods are rejected. Tables may also record sampled pairs and triples that behave as
  quasi-identifiers.

Only the basic schema, row count, and null information are required; engines can add the other blocks over time.

### Value encoding

Literal values (min, max, quantiles, histogram edges, range bounds, enumeration values) follow the column's
`logical_type`:

| Logical type | Encoding | Example |
|---|---|---|
| `decimal`, `int64`, `uint64` | canonical decimal string, so no precision is lost | `"9223372036854775807"`, `"-0.50"` |
| other integers | JSON integer | `42` |
| `float32`, `float64` | JSON number | `1.5` |
| `date` | `YYYY-MM-DD` | `"2026-11-06"` |
| `time` | `HH:MM:SS[.fffffffff]` | `"08:30:00"` |
| `timestamp` | `YYYY-MM-DDTHH:MM:SS[.f]` with `Z` or `±HH:MM` | `"2026-11-06T08:30:00Z"` |
| `timestamp_ntz` | the same without an offset | `"2026-11-06T08:30:00"` |
| `string` | JSON string | `"gold"` |
| `boolean` | JSON boolean | `true` |

Producers emit exactly six fractional digits when a temporal value has a non-zero sub-second
component (e.g. `"2024-02-04T16:27:43.791440Z"`) and omit the fraction otherwise. Consumers parse
1–9 fractional digits via `parse_temporal` so odd lengths from older profiles still load on Python 3.10.

The Spark profiler emits numeric and temporal quantiles on the fixed grid
`[0, 0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99, 1]` using `percentile_approx` accuracy 10,000. When
`privacy.extremes` is `suppressed`, it omits the `q=0` and `q=1` points along with min and max.
Quantiles require at least six times `privacy.min_value_count` (k) non-null values, one k-sized support interval per
core grid step. A tail point `q` also needs k rows beyond it (`non_null * min(q, 1 - q) >= k`); otherwise it is dropped.

Integer columns with 2 to 64 distinct values get an exact histogram instead of quantiles, from one extra grouped Spark
job per table (or nested level: all sibling fields of a struct/map share that job). Each bin starts as one value and
merges with its upper neighbour until it holds at least k rows. When `privacy.extremes` is `suppressed`, the outer
edges are widened to the nearest multiples, strictly outside the data, of a power of ten one digit shorter than the
value range, and `generalized_outer_edges` is true; the histogram is omitted if the widened edges fall outside the
integer type.

`mean` and `stddev` are always approximate JSON numbers. Histogram bins are `[lo, hi)` except the last, which is
`[lo, hi]`. The edges span every profiled value, and `counts` are row counts, with `sampled: true` when they come from
a sample.

### Privacy

The `privacy` block records the policy the producer applied:

- `min_value_count` (default 10): a value may appear in `top_values` or an enumeration constraint only if at least this
  many rows hold it. The model checks `top_values` frequencies against the table's row count and null fraction, and
  each enumeration's `min_value_count` (the row count of its rarest value). String `patterns` must also cover at least
  this many values, and each histogram bin count must be at least this many (with absolute counts summing to the
  column's non-null count unless `sampled`). For nested columns, counts come from the column's `value_count` (the
  number of nested values its statistics cover); struct fields inherit their parent's count. A nested array or map
  child that has `patterns`, `top_values`, or a `histogram` but no `value_count` is rejected. Literals embedded in
  regexes are checked by the benchmark's privacy guard, not by the model.
- `extremes` and `enumerations`: `exact`, `generalized`, or `suppressed`. When suppressed, min/max statistics and
  range bounds (for `extremes`), or `top_values` and enumeration constraints (for `enumerations`), must be absent.

All raw-literal fields are optional, so a strict-privacy producer can leave them out.

PII detection is enabled during Spark profiling by default. Full-column validators require an 80% sampled match
rate; free-text span detection requires 20%; account IDs require 90% sampled uniqueness. A column-name hint alone
has confidence 0.30. Quasi-identifier search considers at most 12 moderate-cardinality columns and reports sampled
pairs or triples with at least 80% unique rows. Detection samples at most 10,000 rows using a seeded content hash.
Direct identifiers and secrets never retain literal-bearing statistics in the resulting profile.

Detection and keyed substitution can also run independently:

```bash
dbldatagen-profile pii detect --table customers=customers.parquet -o semantic.json
dbldatagen-profile pii substitute --table customers=customers.parquet \
  --profile profile.json --key-file key.bin --policy policy.yaml -o shareable
```

Substitution uses HMAC-SHA256 domains. Relationship-linked columns share a domain, preserving equality and joins;
nulls and empty strings are unchanged. Email domains are replaced by default because they may identify a group.

The default PII policy substitutes every sensitivity, including quasi-identifiers. Postal codes, cities, and other
categorical quasi-identifiers receive keyed surrogates that preserve equality, frequencies, distinct counts, and
joins. Dates of birth use an entity-keyed date shift. This keeps those statistical properties, but discards the
original geography and ordering semantics; choose `generalize` or `keep` when those semantics are required. Print the
default policy with `dbldatagen-profile pii policy --default`.

Date-of-birth surrogates changed from the previous release: the entity-keyed shift now excludes zero, so a substituted
DOB is always changed when `date_shift_days` is positive.

Policies are JSON or YAML mappings. A fully-qualified column rule (including nested paths) wins over a PII-class rule,
which wins over a sensitivity rule. The default `min_confidence` is 0.25, so name-only detections are substituted.
Direct identifiers and secrets are never skipped for low confidence. Other detections below the configured threshold
are reported as `skipped_low_confidence` and left unchanged unless a class or column override names them. Linked FK
columns use one action for the whole substitution domain
(`drop` > `suppress` > `substitute` > `perturb` > `generalize` > `keep`); conflicting explicit rules are rejected.
One explicit `keep` in an FK group is therefore overridden by a stricter action elsewhere in that group. Dropping one
detected member also drops linked columns with no detected semantic, just as other FK-group actions propagate to
preserve join consistency. Available actions are `substitute`, `perturb`, `generalize`, `suppress`, `drop`, and
`keep`. Generalization parameters include `prefix_length`, `date_granularity` (`month` or `year`), and `bucket_width`.
`perturb` is opt-in only (absent from the default policy) and keeps Pearson correlations on sensitive numeric and
temporal columns. It is allowed on quasi-identifiers, or via an explicit column rule when detection missed a column,
for int/long/short/byte/float/double/decimal and date/timestamp/timestamp_ntz types. It is rejected on direct
identifiers, secrets, free text, primary/unique keys, any column in an FK-linked substitution domain (perturbing either
side would break joins), and on strings, booleans, binary, or nested containers. Nested numeric/temporal leaves stay
rejected for now (follow-up). Modes: `noise` (default) adds keyed Gaussian noise with
`sigma = noise_ratio × population_stddev` (`0 < noise_ratio ≤ 1`, default `0.1`), drawn from
`HMAC(key, domain, entity)` where `entity` is the table primary key when present, otherwise a row content hash plus an
occurrence counter so duplicate rows still get independent noise; equality is not preserved. Without a primary key the
perturbed multiset is deterministic across reshuffles, though the row order of exact duplicates may vary. Expected
Pearson attenuation is stated per column as `1/sqrt(1+noise_ratio²)`. A pairwise correlation between two perturbed
columns is scaled by the product of those per-column factors (`r/(1+ratio²)` when both use the same ratio). Column stddev is computed with Spark aggregates (double; it only scales
sigma). Integer and decimal columns then apply noise/affine in exact Decimal/int arithmetic without collecting the
column to the driver (affine `a` is a rational with a bounded denominator). Exact-type Gaussian noise fills digits
below float precision from extra HMAC bytes so low-order digits cannot pass through when sigma is large. Values are
then rounded or quantized to the column type, with overflow clamped only to the type range, never to the observed
min/max. Affine on float/double preserves Pearson exactly (sign-preserving); on
integer/decimal columns it preserves Pearson only up to rounding. Affine is reversible if two real values are known —
a weaker mode when exact correlations are required. Dates/timestamps shift in days/seconds; NaN/Inf pass through. For
example:

```yaml
min_confidence: 0.25
sensitivity:
  direct_identifier: {action: substitute}
  quasi_identifier: {action: substitute}
  secret: {action: substitute}
  free_text: {action: substitute}
pii_class:
  postal_code:
    action: generalize
    parameters: {prefix_length: 3}
columns:
  customers.notes: {action: suppress}
  customers.unclassified_contact: {action: substitute, pii_class: email}
```

A fully-qualified column rule also applies when detection found no semantic class. For `substitute`, an optional
`pii_class` selects class-specific formatting. Without it, substitution uses a generic opaque keyed surrogate while
preserving numeric, decimal, date, and timestamp types. This behavior also applies to nested fields. Generic boolean
substitution is rejected because two values cannot be replaced injectively while preserving the boolean type; choose
`suppress` instead. Generic integer and decimal surrogates do not preserve the original values' magnitudes. Generic
floating-point substitution supports only finite values; NaN and positive or negative infinity are rejected with a
column-specific error.

The same file can be passed to `dbldatagen-profile profile --policy policy.yaml`. At profile time, policy rules may
only remove or coarsen emitted information. They cannot weaken the spec 0.2.0 floor for direct identifiers and
secrets; a conflicting `keep` or `perturb` rule on those floors is rejected. Profile-time `generalize` and `drop`
strip sensitive statistics just like `suppress`; they do not change the source schema or calculate generalized
statistics. `perturb` is substitution-time only: at profile time it behaves like `keep` for statistics (computed from
the data given). Profiling the original data is preferred; profiling already-perturbed output yields attenuated
correlations.

JSON policy files always work. YAML policy files and `pii policy --default` require the optional
`dbldatagen-profiler[yaml]` extra.

Format preservation also preserves value length, so length remains visible. HMAC substitution of low-entropy values
such as SSNs and phone numbers is safe only while the key remains secret: keep the key under restricted custody and
rotate it when access changes. The CLI requires a key of at least 32 bytes in a file unreadable by group or other
users unless `--allow-insecure-key-file` is explicitly supplied. Names and street addresses embedded in free text are
not currently detected or replaced; validator-shaped spans such as emails, phones, cards, IDs, and IP addresses are.

### Versioning

`spec_version` follows `major.minor.patch`, and the major version is fixed by the JSON Schema (`^0\.` for this
release):

- **patch**: documentation or clarification only; no change to the schema.
- **minor**: adds optional fields. Readers ignore fields they do not know, and the JSON Schema accepts them, so older
  readers keep working with newer minor versions.
- **major**: any other change, including new enum values or constraint kinds. A reader rejects a profile whose major
  version differs from its own.

Before 1.0 the major version stays at 0, so a minor bump may also narrow the spec, for example by turning a string
field into an enum. Profiles the profiler wrote under an earlier minor version still load.

Spec changes:

- **0.3.0**: `semantic.evidence[].method` is the `EvidenceMethod` enum instead of a free string. Every method earlier
  profilers wrote is in the enum, so their profiles still load; an unknown method is rejected.
- **0.2.0**: adds `semantic` and table quasi-identifier sets.

Producers should validate their output strictly, which rejects any field the spec does not define:

```bash
uv run --package dbldatagen-profiler dbldatagen-profile validate --strict profile.json
```

In Python, use `dbldatagen_profiler.model.load_profile(text, strict=True)`.
