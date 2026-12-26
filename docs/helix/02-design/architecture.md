---
ddx:
  id: umf-transform.architecture
  type: architecture
  activity: design
  authoring:
    home: repo
  links:
    - id: umf-transform.prd
      kind: derived_from
    - id: ADR-001
      kind: governed_by
---

# Architecture: `umf-transform` & `umf-quality`

![Platform Architecture](../visuals/ecosystem.svg)

*Rendered with `@documentdrivendx/umf-visual` `0.9.0` from [`../visuals/src/ecosystem.umf.visual.json`](../visuals/src/ecosystem.umf.visual.json) · [Interactive HTML explorer](../visuals/architecture.html)*

## Architectural Overview (Option 3 Split)

The UMF transformation and quality architecture splits specification ownership from runtime packaging:

1. **Upstream specifications in `DocumentDrivenDX/umf`**:
   - `umf.transform` `0.2.0` (`CONTRACT-086`, `spec/extensions/transform/`): declarative medallion pipeline vocabulary (source landing metadata, column casts/formats, derivations, survivorship, dependencies).
   - `umf.quality` `0.1.0` (`CONTRACT-085`, `spec/extensions/quality/`): declarative data quality vocabulary (staged expectations, severities, generic `contextualNullability` maps, profiling hints).
   - `umf.tables` `0.1.0` (`CONTRACT-081`, `spec/extensions/tables/`): operational table lifecycle, native constraints, seeds, and command policies (kept independent of medallion batch transforms).
2. **Two-wheel runtime workspace in `DocumentDrivenDX/umf-transform`**:
   - `packages/umf-quality` (`umf-quality`): standalone Python package for baseline suite synthesis, staged evaluation, and Connect-safe profiling. It depends on the native `umf-core` wheel (and through it pydantic), which reads its documents.
   - `packages/umf-transform` (`umf-transform`): depends on `umf-quality`, providing the target-agnostic pipeline IR, canonical UMF 0.10.0 adapter, sibling emitters, and deterministic compile spine.

```mermaid
flowchart LR
  UMF["Canonical UMF 0.10.0 + umf.transform / umf.quality"] --> ADAPTER["umf_transform.adapter"]
  UMF --> QCANON["umf_quality.canonical"]
  QCANON --> QBASE["umf_quality.baseline"]
  QBASE --> QEXEC["umf_quality.evaluator (QualityExecutor)"]
  QMODELS["umf_quality.models"] --> GX["umf_quality.gx_suite"]
  QEXEC --> SPEXEC["umf_quality.spark_executor"]
  SPEXEC --> SPPROF["umf_quality.spark_profiler"]

  ADAPTER --> IR["umf_transform.ir (LogicalPlan)"]
  ADAPTER --> FACTS["umf_transform.schema_facts"]
  PROV["umf_transform.provenance"] --> ADAPTER
  PROV --> SQL
  IR --> SQL["umf_transform.emitters.sql"]
  ADAPTER --> SQL
  IR --> DBT["umf_transform.emitters.dbt"]
  FACTS --> DBT
  SQL --> DBT
  IR --> LDP["umf_transform.emitters.ldp"]
  SQL --> LDP
  QBASE --> LDP
  IR --> COMPILE["umf_transform.compile"]
  SQL --> COMPILE
  DBT --> COMPILE
  LDP --> COMPILE
  QBASE --> COMPILE
  GX --> COMPILE

  SQLRT["umf_transform.sql_runtime (SqlEngine, TransactionalEngine)"] --> INCR["umf_transform.incremental"]
  PROV --> INCR
  PROV --> RAWROWS["umf_transform.raw_rows"]
  RAWROWS --> SQLRT
  QEXEC --> BACKBONE
  INCR --> BACKBONE["umf_transform.backbone"]
  PROV --> BACKBONE
  SQLRT --> BACKBONE
  BACKBONE --> CONF["umf_transform.conformance"]
  RAWROWS --> CONF
  SQLRT --> CONF
  SPEXEC --> CONF
  SPPROF --> BOOT["umf_transform.bootstrap"]
  QEXEC --> BOOT
```

## Target-Agnostic Core Seam & Encapsulation

- `umf_transform.ir` defines `NodeRole`, `LogicalEdge`, `PlanNode`, and `LogicalPlan` (`topological_order()`, `fanout()`, `detect_cycle()`). It contains zero SQL dialect strings and zero dbt references.
- `umf_transform.schema_facts` derives `ColumnTest` (`relationship`, `accepted_values`, `unique`) and `ColumnContract` directly from canonical UMF 0.10.0 records, fields, relationships, and `umf.quality` expectations. Target model resolution uses an injected `ResolveTarget` callback so core never constructs `ref(...)`, `ingested_`, or `gold_` names directly.
- Encapsulation invariant (verified by AST import tests): neither `ir.py` nor `schema_facts.py` may import `umf_transform.emitters` or any `dbt` package.
- Layering rule: core (`ir`, `schema_facts`) imports no emitters and no `dbt`; every other module except `adapter`, `compile`, `cli`, the package `__init__`, the emitters and the Excel review module (`excel_review`) imports none of `adapter`, emitters or `compile`; `umf_quality` never imports `umf_transform`. `tests/test_import_boundaries.py` verifies this with an AST walk that resolves relative imports.

## Sibling Emitters

- **Direct SQL emitter (`emitters/sql.py`)**: builds raw-to-ingested cast expressions (formatted dates and timestamps try each `castFormat` and `fallbackFormats` pattern with `TRY_TO_TIMESTAMP` and take the first non-null result with `COALESCE`, wrapped in `CAST(... AS DATE)` for dates; unformatted columns use `TRY_CAST`, or `CAST` for typed sources) and curated/gold derivation & survivorship SQL (`COALESCE`, joins, group-by, filters) directly from `TableTransformSpec` and `LogicalPlan`.
- **dbt emitter (`emitters/dbt.py`)**: sibling emitter consuming `LogicalPlan`, `schema_facts`, `adapter`, and shared `emitters.sql` projection helpers to emit `dbt_project.yml`, `models/schema.yml` (with type-faithful `accepted_values` scalars, `relationships` tests, and `unique` tests for single-column record keys), and `models/<node_id>.sql` using `{{ source(...) }}` and `{{ ref(...) }}`.
- **Databricks LDP emitter (`emitters/ldp.py`)**: sibling emitter producing `pipeline.json` and `ldp/sql/<node_id>.sql` with `CREATE OR REFRESH` datasets and inline `CONSTRAINT ... EXPECT (...) ON VIOLATION` clauses derived from each node's quality suite; it imports only core IR, adapter, shared SQL helpers, and `umf_quality`. It refuses tables with ingestion mode `merge`.

## Quality executor seam

`umf_quality.evaluator` isolates execution behind a `QualityExecutor` protocol: the protocol is how a host supplies execution, and there is no router that chooses between executors.

- `TabularQualityExecutor` is the pure-Python executor. It runs every supported expectation (`expect_column_to_exist`, `expect_column_values_to_not_be_null`, `expect_column_values_to_be_in_set`, `expect_column_values_to_be_between`, `expect_column_values_to_match_regex`, `expect_column_values_to_be_unique`, `expect_table_row_count_to_be_between`) and `profile_rows()` over `Sequence[Mapping[str, Any]]`.
- `SparkNativeQualityExecutor` (`umf_quality.spark_executor`) and `SparkNativeProfiler` (`umf_quality.spark_profiler`) are optional reference executors for Spark and Spark Connect DataFrames, behind the `[spark]` extra, so `umf-quality`'s core dependency graph stays free of `pyspark`.
- Stage filtering (`raw`, `ingested`, `curated`, `any`) lets hosts run structural/presence checks before casting and semantic/relational checks after casting.

## Committed-Artifact Compile Spine

`umf_transform.compile.compile_documents(documents, output_dir, *, project_name="umf_pipeline", outputs=OUTPUTS)` writes the outputs chosen with `outputs` (`sql`, `dbt`, `quality`, `ldp`; default all four). Artifact filenames map every logical name through `artifact_names.artifact_stem`: a name that is already a safe lowercase identifier (`[a-z0-9_][a-z0-9_-]*`, excluding Windows device names like `con` and the reserved `_umf_` prefix) keeps its spelling; any other UMF-legal name becomes `_umf_` followed by the UTF-8 hex encoding of its bytes, so stems stay injective and portable across filesystems. Below, `<stem>` denotes `artifact_stem` applied to the referenced name:

1. Parses all input documents via `adapter.parse_documents` and builds a validated, cycle-checked `LogicalPlan`.
2. Emits deterministic `sql/<stem of node_id>.sql` files in topological order.
3. Emits a complete `dbt/` project (`dbt_project.yml`, `models/sources.yml`, `models/schema.yml`, `models/<stem of node_id>.sql`).
4. Synthesizes `quality/<stem of table_name>.json` expectation suites and matching `quality/<stem of table_name>.gx.json` Great Expectations exports via `umf_quality.baseline` and `umf_quality.gx_suite`.
5. Emits a Databricks LDP project (`ldp/pipeline.json` plus `ldp/sql/<stem of node_id>.sql` with inline dataset constraints).
6. Writes `manifest.json` sorted by relative path with SHA-256 checksums for every emitted artifact. Each non-source node records its `table_name`, whose stem names its `quality/<stem of table_name>.json` suite; node ids and table names must be unique, ignoring case, and no table name may be the node id of another model; no two models may write the same quality file. Each ingested node records `raw_types`: the declared SQL type of each raw column that a plain model column reads, or `null` for a source that arrives as text.

## Incremental Load and Provenance

- **Provenance columns**: `umf_transform.provenance.PROVENANCE_COLUMNS` lists `meta_source_checksum` (`STRING`), `meta_source_offset` (`BIGINT`), `meta_snapshot_dt` and `meta_load_dt` (`TIMESTAMP`). The shared raw-to-ingested projection in `emitters/sql.py` appends them to every ingested model, so the SQL, dbt and LDP outputs carry them. A model that declares a column with the reserved `meta_` prefix is rejected by the adapter (`reject_reserved_columns`). `provenance.read_delimited_file` fills them from a delimited file: the SHA-256 of the file bytes, the zero-based data row position, the file modification time and a load time shared by the call. Rows from any other input get NULL (`with_provenance`).
- **Transactions**: `sql_runtime.TransactionalEngine` is an optional capability of a `SqlEngine`: `transaction()` (commit on success, roll back on error) and `table_columns()`. `require_transactions` returns the engine or raises `NotImplementedError` naming the supported engines. Only `DuckDbEngine` implements it; `SparkSqlEngine` does not.
- **Load plan**: when a model's load mode is merge (`incremental` or `merge`) or `append`, read from `source.mode` or else `ingestion.mode` (the released schema allows `append` only as `ingestion.mode`), `compile` records a `load` entry for the node in `manifest.json`; `LoadPlan.from_manifest` rebuilds it. `backbone.run_committed_artifacts` then calls `incremental.load_batch` for that node instead of replacing the table, and a node without a `load` entry is replaced as before.
- **Atomic load**: `load_batch` builds the would-be result in side tables, runs the ingested-stage quality gate on it and only then swaps it in, all in one transaction. When the gate rejects the result it raises `GateRefusedError` inside the transaction to roll back, and the outcome carries the unchanged target and the failed gate.
- **Hash ledger**: batch identity is the upstream file hash `meta_source_checksum`, and both modes refuse a row without it. Only merge keeps a ledger table (`<node_id>__loaded`), because a loaded batch whose rows all lost to later ones leaves no trace in the target. Append keeps no ledger: it skips batch hashes already present in the target.
- **Schema changes**: a load into an existing target adds new model columns (NULL on old rows) but refuses a removed column or a changed column type, with a message telling the operator to migrate the table first.
- **Covering tests**: `tests/test_incremental_load.py` (`test_merge_ignores_late_older_row_and_replaces_with_newer`, `test_rerun_of_same_batch_changes_nothing`, `test_append_adds_rows_and_skips_known_file_hash`, `test_load_without_upstream_hash_is_refused`, `test_gate_failure_leaves_target_intact`, `test_new_model_column_is_added_with_null_on_old_rows`, `test_changed_type_and_removed_column_fail_with_migration_message`, `test_unsupported_engine_is_refused_and_lists_supported`) and `tests/test_provenance_columns.py` (`test_file_input_gets_four_provenance_columns`, `test_declared_meta_column_is_rejected`, `test_duckdb_transaction_commits_on_success_and_rolls_back_on_error`, `test_engine_without_transactions_is_refused_with_supported_list`).

## Runtime and Authoring Modules

- `ingestion`: typed, validated source specs (delimited, Parquet, JSON, JDBC) with literal secrets rejected, and deterministic read plans. Runtime layer; imports nothing else in the package.
- `sql_runtime`: the `SqlEngine` and `TransactionalEngine` protocols, `DuckDbEngine`, and the Spark-to-DuckDB SQL adaptation. Runtime layer.
- `raw_rows`: the column types and converted cells of a raw table, from the `raw_types` of the manifest. Both engines build their raw tables from it. Runtime layer.
- `provenance`: reserved provenance columns, the reserved-prefix check and `read_delimited_file`. Imported by the adapter and the SQL emitter as well as the runtime.
- `incremental`: atomic append and merge loads into an existing target (`LoadPlan`, `load_batch`). Runtime layer.
- `backbone`: verifies the manifest digests and runs the committed SQL and quality suites through a `SqlEngine`. Runtime layer.
- `conformance`: `SparkSqlEngine` and the cross-engine row-parity suite over the committed artifacts. Runtime layer.
- `bootstrap`: infers a UMF document with ingested-stage expectations from sample rows, DuckDB or a Spark DataFrame. Authoring layer.
- `legacy_tablespec`: converts a legacy TableSpec into canonical UMF with a diagnostics report. Authoring layer, interim: it duplicates the TableSpec adapter in the UMF Rust core and is to be replaced by it (see Execution and Semantics Boundary).
- `sample_data`: deterministic, constraint-aware sample rows from a UMF document. Authoring layer.
- `excel_review`: the workbook review format behind `excel` (see Excel Review). Authoring layer, and one of the modules allowed to import the adapter.

## Execution and Semantics Boundary

Execution stays in this workspace as the host-side runtime (ADR-001; the upstream `transform` package definition assigns compilation and execution to `umf-transform`): the backbone, incremental loads, conformance, the hash ledger and transactions.

Pure document semantics are to come from the UMF Rust core through the `umf-core` wheel under UMF ADR-010: document loading and validation, canonical parsing, `orderBy` normalisation, survivorship, nullability and baseline synthesis. TableSpec import is the core's `tablespec` adapter. Documents are read by the core (`umf_quality.canonical.load_umf_document` delegates to `umf.read_json_value`), and the Excel import's schema check is evaluated by the core (`excel_schema` runs `umf.schema_validator` over each `umf.transform` payload with the vendored released schema). Whole-document validation (`umf.validate_document` with `umf.transform` and `umf.quality` registered) is not used yet: the core skips extension checks in a document whose core structure has errors, and the Excel review still writes shapes the core refuses (a length facet without `unit`, a unique key without `name`, relationships without multiplicities). Until then the remaining Python implementations here (`umf_quality.canonical` helpers, the payload walk in `excel_schema`, `legacy_tablespec` for TableSpec import, and `umf_quality.baseline` and `adapter` for semantics) are interim and are meant to be replaced, not extended.

## Excel Review

The workbook stores the whole document in a hidden `Original` sheet, checksummed together with the selected module, and the visible sheets are views of it (`umf_transform.excel_review`). Import rebuilds the views from the original and applies only the cells and rows that differ, so an untouched cell leaves its member exactly as it was, including members this package does not know.

- **Which wins**: a changed cell wins over the original; an emptied cell removes the member; the `Original` sheet is not editable.
- **Row identity**: the `row_ref` column alone ties a row to its item. Each review sheet is an Excel table so a sort carries it. Identity is never guessed from a row's contents.
- **Refused, not guessed**: a row without `row_ref` while an original row is missing, changed cells that hold what other changed cells of their column held, a rename or removal while the old name or id appears anywhere else, emptying required data, a formula, a number that may have been rounded, and a changed `Original` sheet or copied review sheet.
- **Schema**: the import checks the edited settings against the released transform schema shipped in the package, evaluated by the UMF core (`excel_schema`), and refuses only problems the original did not have.
- **Survives other programs**: every value is text, because LibreOffice saves native booleans as formulas.
- **Older workbooks** are read by the previous importer, unchanged. New ones require a `Review Overview` sheet, so that importer refuses them.

## Entry Points & Execution Surface

`umf_transform.backbone.run_committed_artifacts(artifact_dir, raw_inputs)` consumes only `manifest.json`, committed `sql/*.sql` scripts, and committed `quality/*.json` suites after verifying SHA-256 digests, and executes them through the `SqlEngine` protocol, refusing a non-source node without a `table_name` or a listed suite and an ingested node without `raw_types`: `DuckDbEngine` by default or `conformance.SparkSqlEngine(session, use_temp_views=True)` for a Spark / Spark Connect session. Without `use_temp_views=True`, `SparkSqlEngine` writes tables and needs a catalog that supports table replacement, such as Delta on Databricks. `run_conformance_suite` replays the same artifacts on two or more named engines and compares canonicalized rows.

The full list of commands and entry functions, their inputs, outputs, and required engines lives in the [What it does](../../../packages/umf-transform/README.md#what-it-does) table; its [Limits](../../../packages/umf-transform/README.md#limits) list states where support stops, including what the Excel review cannot edit and the uninterpreted cast options.
