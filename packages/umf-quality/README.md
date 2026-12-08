# umf-quality

Portable, pure-Python data quality baseline synthesis, staged expectation evaluation, and Connect-safe row profiling for canonical **UMF 0.10.0** documents (`extensions["umf.quality"]`).

## Features

- **Baseline synthesis**: Derives deterministic `ExpectationSuite` checks from UMF 0.10.0 records, fields, keys, `allowedValues`, `facets.range`, and `extensions["umf.quality"]`.
- **Generic contextual nullability**: Resolves `contextualNullability` (`context -> bool`) without domain-specific assumptions.
- **Staged evaluation & profiling**: Evaluates expectations via `QualityExecutor` / `TabularQualityExecutor` filtered by `raw`, `ingested`, `curated`, or `any`, and profiles tabular rows into `TableProfile` / `ColumnProfile`.
