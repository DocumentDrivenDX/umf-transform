# umf-quality

Portable declarative data quality for canonical **UMF 0.10.0** documents: baseline expectation synthesis, staged evaluation, row profiling, and Great Expectations (GX) JSON import and export. The quality code is Python and Connect-safe; documents are read through the native `umf-core` wheel; Spark support is an optional extra.

## Install

```sh
pip install umf-quality            # core: depends on umf-core (a native abi3 wheel) and, through it, pydantic
pip install "umf-quality[spark]"   # adds pyspark>=3.5 for the Spark executor and profiler
```

`pyspark` is imported lazily, only when a Spark DataFrame is evaluated or profiled, so the core never needs it.

## What it does

| Entry point | Input | Output | Engine needed |
|---|---|---|---|
| `generate_baseline_suite` | UMF document (mapping, path, or JSON/YAML text); optional `module_id`, `context`, `suite_name` | Deduplicated, canonically ordered `ExpectationSuite` from records, fields, keys, `allowedValues`, `facets.range`, and `extensions["umf.quality"]` | None |
| `TabularQualityExecutor.evaluate` (satisfies the `QualityExecutor` protocol, the seam through which a host supplies execution) | `ExpectationSuite` + row mappings; `stage` | `SuiteResult` with one `ExpectationResult` per expectation | None (pure Python) |
| `TabularQualityExecutor.profile_rows` | Row mappings | `TableProfile` of `ColumnProfile` (counts, distinct count, min/max, samples) | None |
| `profile_to_expectations` | Any `TableProfile` | Deterministic list of `Expectation` | None |
| `export_gx_suite` / `import_gx_suite` | `ExpectationSuite` or GX suite JSON mapping | GX suite mapping or `ExpectationSuite` | None |
| `SparkNativeQualityExecutor` (optional reference executor) | `ExpectationSuite` + Spark DataFrame (classic or Connect) | `SuiteResult`; `profile_rows` also accepts a DataFrame | `[spark]` extra |
| `SparkNativeProfiler.profile` (optional reference profiler) | Spark DataFrame | `TableProfile` | `[spark]` extra |

## Behaviour

- **Contextual nullability.** `contextualNullability` in `extensions["umf.quality"]` is a map from caller-supplied context names to booleans. It selects whether a not-null expectation is generated for that context. A value that is not a boolean, such as the string `"false"`, is refused with an error naming the field and context. A context name never selects a stage: the not-null expectation is always in the `ingested` stage, even for a context named `raw`, `ingested`, `curated` or `any`. To place an expectation in another stage, declare it in `extensions["umf.quality"]` with an explicit `stage`.
- **Severity.** Each expectation has a `Severity`: `critical`, `error`, `warning`, or `info`.
- **Stages.** Each expectation has a `QualityStage`: `raw`, `ingested`, `curated`, or `any`. Evaluating a stage runs the expectations of that stage plus every `any` expectation. Evaluating with `any` runs the whole suite.
- **Supported expectation types.** `expect_column_to_exist`, `expect_column_values_to_not_be_null`, `expect_column_values_to_be_in_set`, `expect_column_values_to_be_between`, `expect_column_values_to_match_regex`, `expect_column_values_to_be_unique`, and `expect_table_row_count_to_be_between`. Any other type yields a failed result with an `unsupported expectation` error in `details`.
- **GX JSON.** `export_gx_suite` writes deterministic GX suite JSON with the stage, severity, description, and source in each expectation's `meta`. `import_gx_suite` reads it back; missing stage and severity default to `ingested` and `error`, and a missing `source` defaults to `gx_import`.
- **Spark.** `SparkNativeQualityExecutor` and `SparkNativeProfiler` are an optional reference executor and profiler; a host can supply its own through `QualityExecutor`. They use only DataFrame API calls and pick `pyspark.sql.connect.functions` for Connect DataFrames (`is_connect_dataframe`, `select_spark_functions`), so they need no JVM-only access.

## Document loading

- `load_umf_document` returns a UMF document dict. A mapping is shallow-copied. A `.json` `Path` is read as JSON, and any other `Path` or text as YAML 1.2, by the `umf-core` reader (`umf.read_json_value`): bare `on`, `off`, `yes`, and `no` stay strings. The reader refuses non-string mapping keys (quote a YAML `1:` or `true:` key), duplicate keys, YAML aliases, non-finite numbers, and integers outside the safe binary64 range (beyond 2^53 - 1 in magnitude); its `UmfCoreError` is a `ValueError`.
- Canonical helpers, interim until the UMF core provides them: `decode_umf_literal`, `extract_baseline_expectations`, `extract_declared_expectations`, and `is_field_nullable`.

## Limits

- The pure-Python executor holds all rows in memory; use the Spark executor for DataFrames.
- Only the seven expectation types above are evaluated, by both executors.
- The package targets canonical UMF 0.10.0 documents; the `umf.quality` extension schema lives upstream in `DocumentDrivenDX/umf`.
