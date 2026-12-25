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
   - `packages/umf-quality` (`umf-quality`): standalone pure-Python package for baseline suite synthesis, staged evaluation, and Connect-safe profiling.
   - `packages/umf-transform` (`umf-transform`): depends on `umf-quality`, providing the target-agnostic pipeline IR, canonical UMF 0.10.0 adapter, sibling emitters, and deterministic compile spine.

```mermaid
flowchart LR
  UMF["Canonical UMF 0.10.0 + umf.transform / umf.quality"] --> ADAPTER["umf_transform.adapter"]
  UMF --> QCANON["umf_quality.canonical"]
  QCANON --> QBASE["umf_quality.baseline"]
  QBASE --> QEXEC["umf_quality.evaluator (QualityExecutor)"]

  ADAPTER --> IR["umf_transform.ir (LogicalPlan)"]
  ADAPTER --> FACTS["umf_transform.schema_facts"]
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
```

## Target-Agnostic Core Seam & Encapsulation

- `umf_transform.ir` defines `NodeRole`, `LogicalEdge`, `PlanNode`, and `LogicalPlan` (`topological_order()`, `fanout()`, `detect_cycle()`). It contains zero SQL dialect strings and zero dbt references.
- `umf_transform.schema_facts` derives `ColumnTest` (`relationship`, `accepted_values`, `unique`) and `ColumnContract` directly from canonical UMF 0.10.0 records, fields, relationships, and `umf.quality` expectations. Target model resolution uses an injected `ResolveTarget` callback so core never constructs `ref(...)`, `ingested_`, or `gold_` names directly.
- Encapsulation invariant (verified by AST import tests): neither `ir.py` nor `schema_facts.py` may import `umf_transform.emitters` or any `dbt` package.
- Layering rule: core (`ir`, `schema_facts`) imports no emitters and no `dbt`; every other module except `adapter`, `compile`, `cli`, the package `__init__`, the emitters and the Excel review module (`excel_review`) imports none of `adapter`, emitters or `compile`; `umf_quality` never imports `umf_transform`. `tests/test_import_boundaries.py` verifies this with an AST walk that resolves relative imports.

## Sibling Emitters

- **Direct SQL emitter (`emitters/sql.py`)**: builds raw-to-ingested cast expressions (formatted dates and timestamps try each `castFormat` and `fallbackFormats` pattern with `TRY_TO_TIMESTAMP` and take the first non-null result with `COALESCE`, wrapped in `CAST(... AS DATE)` for dates; unformatted columns use `TRY_CAST`, or `CAST` for typed sources) and curated/gold derivation & survivorship SQL (`COALESCE`, joins, group-by, filters) directly from `TableTransformSpec` and `LogicalPlan`.
- **dbt emitter (`emitters/dbt.py`)**: sibling emitter consuming `LogicalPlan`, `schema_facts`, `adapter`, and shared `emitters.sql` projection helpers to emit `dbt_project.yml`, `models/schema.yml` (with type-faithful `accepted_values` scalars, `relationships` tests, and `unique` tests for single-column record keys), and `models/<node_id>.sql` using `{{ source(...) }}` and `{{ ref(...) }}`.
- **Databricks LDP emitter (`emitters/ldp.py`)**: sibling emitter producing `pipeline.json` and `ldp/sql/<node_id>.sql` with `CREATE OR REFRESH` datasets and inline `CONSTRAINT ... EXPECT (...) ON VIOLATION` clauses derived from each node's quality suite; it imports only core IR, adapter, shared SQL helpers, and `umf_quality`.

## Connect-Safe Quality Router

`umf_quality.evaluator` isolates execution behind a `QualityExecutor` protocol:

- `TabularQualityExecutor` executes every supported expectation (`expect_column_to_exist`, `expect_column_values_to_not_be_null`, `expect_column_values_to_be_in_set`, `expect_column_values_to_be_between`, `expect_column_values_to_match_regex`, `expect_column_values_to_be_unique`, `expect_table_row_count_to_be_between`) and `profile_rows()` in pure Python over `Sequence[Mapping[str, Any]]`.
- Stage filtering (`raw`, `ingested`, `curated`, `any`) lets hosts run structural/presence checks before casting and semantic/relational checks after casting.
- Hosts running on Databricks Connect or Spark may plug in a Connect-safe executor via the optional `[spark]` extra without polluting `umf-quality`'s core dependency graph.

## Committed-Artifact Compile Spine

`umf_transform.compile.compile_documents(documents, output_dir, *, project_name="umf_pipeline")`:

1. Parses all input documents via `adapter.parse_documents` and builds a validated, cycle-checked `LogicalPlan`.
2. Emits deterministic `sql/<node_id>.sql` files in topological order.
3. Emits a complete `dbt/` project (`dbt_project.yml`, `models/sources.yml`, `models/schema.yml`, `models/<node_id>.sql`).
4. Synthesizes `quality/<table_name>.json` expectation suites and matching `quality/<table_name>.gx.json` Great Expectations exports via `umf_quality.baseline` and `umf_quality.gx_suite`.
5. Emits a Databricks LDP project (`ldp/pipeline.json` plus `ldp/sql/<node_id>.sql` with inline dataset constraints).
6. Writes `manifest.json` sorted by relative path with SHA-256 checksums for every emitted artifact. Each non-source node records its `table_name`, which names its `quality/<table_name>.json` suite; node ids and table names must be unique, ignoring case, and no table name may be the node id of another model; no two models may write the same quality file, and the source relation of an ingested model must not be the node id of a model.

## Excel Review

The workbook stores the whole document in a hidden `Original` sheet, checksummed together with the selected module, and the visible sheets are views of it (`umf_transform.excel_review`). Import rebuilds the views from the original and applies only the cells and rows that differ, so an untouched cell leaves its member exactly as it was, including members this package does not know.

- **Which wins**: a changed cell wins over the original; an emptied cell removes the member; the `Original` sheet is not editable.
- **Row identity**: the `row_ref` column alone ties a row to its item. Each review sheet is an Excel table so a sort carries it. Identity is never guessed from a row's contents.
- **Refused, not guessed**: a row without `row_ref` while an original row is missing, changed cells that hold what other changed cells of their column held, a rename or removal while the old name or id appears anywhere else, emptying required data, a formula, a number that may have been rounded, and a changed `Original` sheet or copied review sheet.
- **Schema**: the import checks the edited settings against the released transform schema shipped in the package (`excel_schema`), and refuses only problems the original did not have.
- **Survives other programs**: every value is text, because LibreOffice saves native booleans as formulas.
- **Older workbooks** are read by the previous importer, unchanged. New ones require a `Review Overview` sheet, so that importer refuses them.

## Entry Points & Execution Surface

`umf_transform.backbone.run_committed_artifacts(artifact_dir, raw_inputs)` consumes only `manifest.json`, committed `sql/*.sql` scripts, and committed `quality/*.json` suites after verifying SHA-256 digests, and executes them through the `SqlEngine` protocol, refusing a non-source node without a `table_name` or a listed suite: `DuckDbEngine` by default or `conformance.SparkSqlEngine(session, use_temp_views=True)` for a Spark / Spark Connect session. Without `use_temp_views=True`, `SparkSqlEngine` writes tables and needs a catalog that supports table replacement, such as Delta on Databricks. `run_conformance_suite` replays the same artifacts on two or more named engines and compares canonicalized rows.

The full list of commands and entry functions, their inputs, outputs, and required engines lives in the [What it does](../../../packages/umf-transform/README.md#what-it-does) table; its [Limits](../../../packages/umf-transform/README.md#limits) list states where support stops, including what the Excel review cannot edit and the uninterpreted cast options.
