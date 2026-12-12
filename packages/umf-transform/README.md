# umf-transform

Target-agnostic medallion pipeline IR, canonical **UMF 0.10.0** adapter, sibling SQL and dbt emitters, and deterministic committed-artifact compile orchestrator.

## Architecture

- `umf_transform.ir`: Target-agnostic dependency graph (`LogicalPlan`, `PlanNode`, `LogicalEdge`, `topological_order()`, `fanout()`, `detect_cycle()`).
- `umf_transform.schema_facts`: Engine-agnostic `ColumnTest` and `ColumnContract` derivation with zero emitter imports.
- `umf_transform.adapter`: Parses canonical UMF 0.10.0 documents (`extensions["umf.transform"]` and `extensions["umf.quality"]`) into typed pipeline specs and validated `LogicalPlan` graphs.
- `umf_transform.emitters`: Sibling `sql` and `dbt` emitters sharing projection/cast semantics while keeping core completely encapsulated.
- `umf_transform.compile`: Deterministic `compile_documents()` orchestrator emitting `sql/`, `dbt/`, `ldp/`, native + GX `quality/` suites, and a SHA-256 `manifest.json`.

## What it does

| Entry point | Input | Output | Engine needed |
|---|---|---|---|
| `umf-transform migrate-tablespec` (`legacy_tablespec.convert_legacy_tablespec_with_report`) | Legacy TableSpec v1.0 YAML/JSON; optional repeatable `--domain-pack` | Canonical UMF 0.10.0 JSON plus a diagnostics status | None |
| `umf-transform bootstrap` (`bootstrap.bootstrap_from_rows`; also `bootstrap_from_duckdb`, `bootstrap_from_spark_df`) | Table name + sample rows, a DuckDB connection, or a Spark DataFrame | Inferred UMF document with ingested-stage expectations | None / DuckDB / Spark |
| `umf-transform compile` (`compile.compile_documents`) | Canonical UMF 0.10.0 YAML/JSON documents | Deterministic `sql/`, `dbt/`, `ldp/`, native + GX `quality/` suites, and SHA-256 `manifest.json` | None (pure Python) |
| `umf-transform verify` (`backbone.verify_manifest_digests`) | Artifact directory containing `manifest.json` | Verified manifest; fail-closed error on any missing file or digest mismatch | None |
| `run_committed_artifacts` | Committed artifact directory + raw input rows | `BackboneRunResult` with per-node quality gates and materialized rows | DuckDB by default; Spark via `engine=SparkSqlEngine(session)` |
| `run_conformance_suite` | Artifact directory + raw inputs + two or more named engines | Canonical row-parity report across engines | Two SQL engines (e.g. DuckDB + Spark) |
| `umf-transform validate` | UMF document + JSON rows | Stage-filtered quality result JSON; exit code reflects pass/fail | None (pure-Python executor) |
| `generate_sample_rows` | UMF document, count, seed, context | Deterministic constraint-aware sample rows | None |
| `umf-transform export-excel` / `import-excel` (`excel.export_umf_to_workbook` / `import_workbook_to_umf`) | UMF document ↔ reviewed workbook | Four-sheet `.xlsx` ↔ canonical UMF JSON (partial round-trip; see Limits) | openpyxl |
| `parse_ingestion_source` / `emit_source_read_plan` | Source spec dict or typed source spec | Validated source spec + deterministic read plan; literal secrets rejected | None |

## Limits

- Formatted casts read only the date or timestamp pattern: `adapter._extract_cast_pattern` accepts a plain string or a cast object's `pattern` member, and the SQL emitters try each pattern with `TRY_TO_TIMESTAMP`. Other cast options such as `dialect`, `locale`, `timezone`, `version`, and `failurePolicy` stay uninterpreted metadata.
- The Excel review keeps only part of the settings. Kept: Overview identifiers, record/table names, stage, primary key, source kind and relation, ingestion mode, and `legacyTableSpec`; per column, scalar type, nullability, primary-key flag, allowed values, range bounds, cast format and fallbacks, derivation expression, contextual nullability, and description; quality rows (id, type, stage, severity, full kwargs, description); and foreign-key triples. Changed: a source `location` comes back as `relation`. Lost: source delimiter/header/encoding/pattern/projection, ingestion `orderBy`/`partitionBy`/`keyFields`/`exclusionRules`/`postUpsertRules`, column length/precision/scale facets, non-expression derivations (candidates, survivorship), module joins/dependencies/where/group-by/column overrides/materialization, foreign-key `crossPipeline` flags, and secondary keys.
- No upstream UMF package is needed at run time: the runtime depends only on `umf-quality`, the released transform schema is pinned under `tests/schemas/` from tag `umf-v0.10.18` instead of being imported from an upstream package, and vocabulary versions are not enforced.
