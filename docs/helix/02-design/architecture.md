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
   - `umf.transform` `0.2.0` (`CONTRACT-084`, `spec/extensions/transform/`): declarative medallion pipeline vocabulary (source landing metadata, column casts/formats, derivations, survivorship, dependencies).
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
  IR --> COMPILE["umf_transform.compile"]
  SQL --> COMPILE
  DBT --> COMPILE
  QBASE --> COMPILE
```

## Target-Agnostic Core Seam & Encapsulation

- `umf_transform.ir` defines `NodeRole`, `LogicalEdge`, `PlanNode`, and `LogicalPlan` (`topological_order()`, `fanout()`, `detect_cycle()`). It contains zero SQL dialect strings and zero dbt references.
- `umf_transform.schema_facts` derives `ColumnTest` (`relationship`, `accepted_values`, `unique`) and `ColumnContract` directly from canonical UMF 0.10.0 records, fields, relationships, and `umf.quality` expectations. Target model resolution uses an injected `ResolveTarget` callback so core never constructs `ref(...)`, `ingested_`, or `gold_` names directly.
- Encapsulation invariant (verified by AST import tests): neither `ir.py` nor `schema_facts.py` may import `umf_transform.emitters` or any `dbt` package.

## Sibling Emitters

- **Direct SQL emitter (`emitters/sql.py`)**: builds raw-to-ingested cast expressions (honoring `castFormat` and `fallbackFormats` via `COALESCE(TRY_CAST/CAST(...))` patterns) and curated/gold derivation & survivorship SQL (`COALESCE`, joins, group-by, filters) directly from `TableTransformSpec` and `LogicalPlan`.
- **dbt emitter (`emitters/dbt.py`)**: sibling emitter consuming `LogicalPlan`, `schema_facts`, `adapter`, and shared `emitters.sql` projection helpers to emit `dbt_project.yml`, `models/schema.yml` (with type-faithful `accepted_values` scalars, `relationships` tests, and `unique` tests for single-column record keys), and `models/<node_id>.sql` using `{{ source(...) }}` and `{{ ref(...) }}`.

## Connect-Safe Quality Router

`umf_quality.evaluator` isolates execution behind a `QualityExecutor` protocol:

- `TabularQualityExecutor` executes every supported expectation (`expect_column_to_exist`, `expect_column_values_to_not_be_null`, `expect_column_values_to_be_in_set`, `expect_column_values_to_be_between`, `expect_column_values_to_match_regex`, `expect_column_values_to_be_unique`, `expect_table_row_count_to_be_between`) and `profile_rows()` in pure Python over `Sequence[Mapping[str, Any]]`.
- Stage filtering (`raw`, `ingested`, `curated`, `any`) lets hosts run structural/presence checks before casting and semantic/relational checks after casting.
- Hosts running on Databricks Connect or Spark may plug in a Connect-safe executor via the optional `[spark]` extra without polluting `umf-quality`'s core dependency graph.

## Committed-Artifact Compile Spine

`umf_transform.compile.compile_documents(documents, output_dir)`:

1. Parses all input documents via `adapter.parse_documents` and builds a validated, cycle-checked `LogicalPlan`.
2. Emits deterministic `sql/<node_id>.sql` files in topological order.
3. Emits a complete `dbt/` project (`dbt_project.yml`, `models/sources.yml`, `models/schema.yml`, `models/<node_id>.sql`).
4. Synthesizes `quality/<table_name>.json` expectation suites for each stage/model via `umf_quality.baseline`.
5. Writes `manifest.json` sorted by relative path with SHA-256 checksums for every emitted artifact.
