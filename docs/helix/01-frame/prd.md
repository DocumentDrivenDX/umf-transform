---
ddx:
  id: umf-transform.prd
  type: prd
  activity: frame
  authoring:
    home: repo
  links:
    - id: umf-transform.architecture
      kind: informs
---

# Product Requirements Document: `umf-transform` & `umf-quality`

## Summary

`umf-transform` provides a cleanroom, domain-independent runtime workspace for compiling canonical **UMF 0.10.0** documents into deterministic medallion pipelines (SQL, dbt, and Databricks LDP) alongside portable, Connect-safe data quality suites (`umf-quality`).

All schemas for `umf.transform` (`0.2.0`) and `umf.quality` (`0.1.0`) remain governed in `DocumentDrivenDX/umf`. This repository implements the Python runtime (reading documents through the native `umf-core` wheel), compiler IR, sibling emitters, quality evaluator, and deterministic artifact spine.

## Problem

1. **Coupled quality & transformation runtimes**: Applications like `batten`, `ashlar`, and `ux-builder-studio` need UMF-driven expectation synthesis, contextual nullability, and row profiling without importing batch SQL/dbt pipeline compilers.
2. **Emitters leaking into core IR**: Generating SQL and dbt from rendered strings or letting dbt conventions leak into core plan/fact derivation creates circular dependencies and drift between direct SQL and dbt output.
3. **Nondeterministic build outputs**: Unsorted plans, unstable YAML rendering, and unhashed build artifacts make diff review and reproducible CI gates unreliable.
4. **Domain coupling**: Legacy pipeline tooling embedded domain-specific schemas, nullability contexts, and proprietary heuristics rather than generic UMF 0.10.0 records, fields, keys, and `context -> bool` maps.

## Goals

- **G-1**: Ship `umf-quality` as a lightweight, zero-Spark-driver-required standalone wheel reusable across `batten`, `ashlar`, `ux-builder-studio`, and `umf-transform`.
- **G-2**: Ship `umf-transform` with an explicit dependency-graph IR (`LogicalPlan`), target-agnostic `schema_facts`, canonical UMF 0.10.0 adapter, and sibling SQL and dbt emitters.
- **G-3**: Enforce strict one-way encapsulation (`emitters -> core`, never `core -> emitters`).
- **G-4**: Produce byte-identical committed artifacts (`sql/`, `dbt/`, `ldp/`, `quality/`, and SHA-256 `manifest.json`) from canonical UMF 0.10.0 inputs.
- **G-5**: Maintain strict cleanroom `MIT OR Apache-2.0` provenance with fabricated domain-independent examples (`customers`, `orders`, `line_items`).

## Non-Goals

- Redefining UMF core metamodel semantics or `umf.tables` (`CONTRACT-081`) operational lifecycle rules.
- Embedding Spark Connect / warehouse client drivers directly in `umf-quality` core (only an optional `[spark]` extra and pluggable `QualityExecutor` protocol).
- Providing domain-specific rules, industry-specific nullability vocabularies, or credential/connection management.

## Functional Requirements

- **FR-1 (`umf-quality` baseline synthesis)**: Derive deduplicated, canonically ordered `ExpectationSuite` objects from canonical UMF 0.10.0 `record`, `field`, `key`, `facets`, `allowedValues`, and `extensions["umf.quality"]`.
- **FR-2 (Generic contextual nullability)**: Resolve `contextualNullability` (`dict[str, bool]`) for any caller-supplied `context` string without hardcoding domain context names.
- **FR-3 (Staged evaluation & profiling)**: Evaluate suites via a pluggable `QualityExecutor` protocol (`TabularQualityExecutor` in pure Python) with stage filtering (`raw`, `ingested`, `curated`, `any`) and produce `TableProfile` / `ColumnProfile` summaries.
- **FR-4 (`umf-transform` IR & facts)**: Build validated acyclic `LogicalPlan` graphs (`NodeRole`, `LogicalEdge`, `PlanNode`, `topological_order()`, `fanout()`, `detect_cycle()`) and neutral `ColumnTest` / `ColumnContract` facts with zero emitter imports.
- **FR-5 (Sibling emitters)**: Emit raw-to-ingested cast SQL (honoring `castFormat` and `fallbackFormats`) and curated/gold derivation & survivorship SQL (`COALESCE`, joins, dependencies), plus sibling dbt `dbt_project.yml`, `models/schema.yml`, and `models/<node_id>.sql`, and a Databricks Lakeflow Declarative Pipelines project (`pipeline.json` plus `ldp/sql/<node_id>.sql` with inline `CONSTRAINT` clauses derived from the node's quality suite).
- **FR-6 (Deterministic compile orchestrator)**: `compile_documents(documents, output_dir, *, project_name="umf_pipeline", outputs=OUTPUTS)` emits, unless `outputs` chooses fewer, `sql/`, `dbt/`, `ldp/`, native and GX JSON `quality/` suites, and `manifest.json` with SHA-256 checksums, producing byte-identical outputs across repeated runs.

The remaining entry-point surface — committed-artifact execution over the DuckDB or Spark backbone, cross-engine conformance, legacy TableSpec migration, schema bootstrap, Excel review, deterministic sample generation, and typed ingestion source specs — is listed with its inputs, outputs, and required engines in the [What it does](../../../packages/umf-transform/README.md#what-it-does) table.
