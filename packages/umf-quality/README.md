# umf-quality

Portable declarative data quality for canonical **UMF 0.10.0** documents: baseline expectation synthesis, staged evaluation, row profiling, and Great Expectations (GX) JSON import and export. The core is pure Python and Connect-safe; Spark support is an optional extra.

## Install

```sh
pip install umf-quality            # core: depends only on pyyaml
pip install "umf-quality[spark]"   # adds pyspark>=3.5 for the Spark executor and profiler
```

`pyspark` is imported lazily, only when a Spark DataFrame is evaluated or profiled, so the core never needs it.

## What it does

| Entry point | Input | Output | Engine needed |
|---|---|---|---|
| `generate_baseline_suite` | UMF document (mapping, path, or JSON/YAML text); optional `module_id`, `context`, `suite_name` | Deduplicated, canonically ordered `ExpectationSuite` from records, fields, keys, `allowedValues`, `facets.range`, and `extensions["umf.quality"]` | None |
| `TabularQualityExecutor.evaluate` (satisfies the `QualityExecutor` protocol) | `ExpectationSuite` + row mappings; `stage` | `SuiteResult` with one `ExpectationResult` per expectation | None (pure Python) |
| `TabularQualityExecutor.profile_rows` | Row mappings | `TableProfile` of `ColumnProfile` (counts, distinct count, min/max, samples) | None |
| `profile_to_expectations` | Any `TableProfile` | Deterministic list of `Expectation` | None |
| `export_gx_suite` / `import_gx_suite` | `ExpectationSuite` or GX suite JSON mapping | GX suite mapping or `ExpectationSuite` | None |
| `SparkNativeQualityExecutor` | `ExpectationSuite` + Spark DataFrame (classic or Connect) | `SuiteResult`; `profile_rows` also accepts a DataFrame | `[spark]` extra |
| `SparkNativeProfiler.profile` | Spark DataFrame | `TableProfile` | `[spark]` extra |
| `load_umf_document` | Mapping, `Path`, or JSON/YAML text | UMF document dict, parsed with YAML 1.2 scalar rules | None |

## Behaviour

- **Contextual nullability.** `contextualNullability` in `extensions["umf.quality"]` maps a caller-supplied `context` string to a nullability flag. The context names are not interpreted by the package; `is_field_nullable` and `generate_baseline_suite` take whatever string the caller passes.
- **Stages.** Each expectation has a `QualityStage`: `raw`, `ingested`, `curated`, or `any`. Evaluating a stage runs the expectations of that stage plus every `any` expectation. Evaluating with `any` runs the whole suite.
- **Supported expectation types.** `expect_column_to_exist`, `expect_column_values_to_not_be_null`, `expect_column_values_to_be_in_set`, `expect_column_values_to_be_between`, `expect_column_values_to_match_regex`, `expect_column_values_to_be_unique`, and `expect_table_row_count_to_be_between`. Any other type yields a failed result with an `unsupported expectation` error in `details`.
- **GX JSON.** `export_gx_suite` writes deterministic GX suite JSON with the stage, severity, description, and source in each expectation's `meta`. `import_gx_suite` reads it back; missing stage and severity default to `ingested` and `error`.
- **Spark.** `SparkNativeQualityExecutor` and `SparkNativeProfiler` use only DataFrame API calls and pick `pyspark.sql.connect.functions` for Connect DataFrames (`is_connect_dataframe`, `select_spark_functions`), so they need no JVM-only access.
- **YAML 1.2.** `load_umf_document` parses text with a PyYAML safe loader that follows YAML 1.2 core-schema scalars, so bare `on`, `off`, `yes`, and `no` stay strings.

## Limits

- The pure-Python executor holds all rows in memory; use the Spark executor for DataFrames.
- Only the seven expectation types above are evaluated, by both executors.
- The package targets canonical UMF 0.10.0 documents; the `umf.quality` extension schema lives upstream in `DocumentDrivenDX/umf`.
