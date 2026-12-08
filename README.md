# umf-transform

Declarative medallion pipelines (`umf-transform`) and portable data quality (`umf-quality`) for canonical **UMF 0.10.0** documents.

This repository follows **Option 3 (Spec-in-UMF + One Multi-Package Runtime Workspace)**:

- Declarative extension schemas (`umf.transform` `0.1.0` and `umf.quality` `0.1.0`) and operational table lifecycles (`umf.tables`, `CONTRACT-081`) live upstream in `DocumentDrivenDX/umf`.
- This `uv` workspace ships two paired Python 3.11+ wheels at one shared version (`0.1.0a1`) under `MIT OR Apache-2.0`.

## Packages

| Package | PyPI / Distribution | Import | Role |
|---|---|---|---|
| [`packages/umf-quality`](packages/umf-quality/README.md) | `umf-quality` | `umf_quality` | Baseline expectation generation, generic contextual nullability, staged tabular & Connect-safe Spark evaluation (`SparkNativeQualityExecutor`), JVM-free Spark-SQL profiling (`SparkNativeProfiler`), and GX JSON suite export/import. |
| [`packages/umf-transform`](packages/umf-transform/README.md) | `umf-transform` | `umf_transform` | Target-agnostic pipeline IR, canonical UMF 0.10.0 adapter, sibling SQL, dbt, and Databricks LDP emitters, deterministic compile orchestrator, ADR-012 committed-artifact DuckDB backbone, legacy TableSpec v1.0 migrator, deterministic sample generator, and CLI. Depends on `umf-quality`. |

## Quickstart

```bash
uv sync --all-packages
uv run python scripts/check_versions.py
uv run ruff check . && uv run ruff format --check .
uv run pytest -q
```

Compile canonical UMF 0.10.0 documents into deterministic SQL, dbt, Databricks LDP, quality suites (native + GX JSON), and a SHA-256 `manifest.json`, then execute only the committed artifacts via the DuckDB backbone:

```python
from pathlib import Path
from umf_transform import compile_documents, run_committed_artifacts

manifest = compile_documents(documents, Path("build/out"))
result = run_committed_artifacts(Path("build/out"), raw_inputs={"raw_customers": rows})
assert result.success
```

Or via the `umf-transform` CLI:

```bash
uv run umf-transform compile models/*.umf.json --out build/out
uv run umf-transform verify build/out
uv run umf-transform validate models/orders.umf.json --data rows.json --stage ingested
uv run umf-transform bootstrap --table orders --data rows.json --out orders.umf.json
uv run umf-transform export-excel orders.umf.json --out orders.xlsx
uv run umf-transform import-excel orders.xlsx --out orders.reviewed.umf.json
uv run umf-transform migrate-tablespec legacy_table.yaml --out canonical.umf.json
```

Evaluate a generated or declarative quality suite in pure Python (no Spark driver or warehouse connection required):

```python
from umf_quality.baseline import generate_baseline_suite
from umf_quality.evaluator import TabularQualityExecutor

suite = generate_baseline_suite(customer_umf, context="ingested")
result = TabularQualityExecutor().evaluate(suite, rows, stage="ingested")
assert result.passed
```

## Ecosystem

```mermaid
flowchart TB
  UMF["umf (0.10.0 metamodel + spec/extensions: umf.tables, umf.transform, umf.quality)"]
  WEFT["weft (universal UMF-powered SQL compiler)"]
  UMF_Q["umf-quality (portable baseline + staged quality & profiling)"]
  UMF_T["umf-transform (medallion IR, SQL/dbt/LDP emitters, DuckDB backbone)"]
  TRUSS["truss (PostgreSQL property-oriented graph store)"]
  ASHLAR["ashlar (Databricks/Delta property graph adapters)"]
  ARRAS["arras (ontology interface & read/action runtime)"]
  BATTEN["batten (application SDK & local host)"]
  UXB["ux-builder-studio (design-first UI platform)"]
  TS["tablespec (legacy Spark/Delta pipeline precursor)"]

  UMF --> WEFT
  UMF --> UMF_Q
  UMF --> UMF_T
  UMF_Q --> UMF_T
  WEFT --> TRUSS
  WEFT --> ASHLAR
  TRUSS --> ARRAS
  ASHLAR --> ARRAS
  UMF_Q --> BATTEN
  UMF_Q --> ASHLAR
  UMF_Q --> UXB
  ARRAS --> BATTEN
  UXB -. optional UI binding .-> BATTEN
  TS -. cleanroom lineage .-> UMF_T
```

| Repository / Package | Responsibility | Relationship to `umf-transform` |
|---|---|---|
| `umf` | Authoritative UMF 0.10.0 metamodel, core schema validation, extension schemas (`spec/extensions/transform/`, `spec/extensions/quality/`), and `umf.tables` (`CONTRACT-081`). | Upstream schema authority; `umf-transform` and `umf-quality` consume canonical UMF 0.10.0 documents without redefining metamodel semantics. |
| `umf.tables` | Operational PostgreSQL/Delta table lifecycle extension (`CONTRACT-081`) inside `umf`. | Separate operational lifecycle surface; `umf.transform` models medallion pipelines, while `umf.tables` governs operational tables, seeds, and commands. |
| `umf-quality` | Standalone data quality expectation synthesis, contextual nullability, staged evaluation, and profiling. | Shipped here (`packages/umf-quality`); consumed by `umf-transform` and reusable standalone by `batten`, `ashlar`, and `ux-builder-studio`. |
| `umf-transform` | Medallion pipeline IR, canonical UMF 0.10.0 adapter, sibling SQL + dbt + Databricks LDP emitters, deterministic compile orchestrator, committed-artifact DuckDB backbone, legacy TableSpec v1.0 migrator, and CLI. | Shipped here (`packages/umf-transform`); depends on `umf-quality`. |
| `weft` | Universal UMF-powered SQL dialect and logical query compiler. | Sibling compiler for ad-hoc/query lowering; `umf-transform` focuses on batch/medallion ingestion, derivation, and dbt packaging. |
| `truss` | Embeddable PostgreSQL 18 property-oriented graph store driven by UMF. | Sibling consumer of `umf` and `weft`. |
| `ashlar` | Domain-independent property graphs on Unity Catalog managed Delta tables. | Can reuse `umf-quality` for Connect-safe data validation and profiling over Delta sources. |
| `arras` | Ontology interface (UMF types, actions, freshness-aware reads) over Truss and Ashlar. | Downstream runtime in the UMF ecosystem. |
| `batten` | Application SDK with UMF/Weft/PostgreSQL local host, ASGI registry, and object store. | Can embed `umf-quality` directly without pulling in medallion SQL/dbt emitters. |
| `ux-builder-studio` | Design-first UI platform and component/blueprint studio. | Can inspect `umf-quality` profiles and expectation results as portable JSON/dataclasses. |
| `tablespec` | Legacy domain-heavy Spark/Databricks pipeline toolkit. | Historical inspiration only; `umf-transform` is a cleanroom `MIT OR Apache-2.0` rebuild over canonical UMF 0.10.0 with zero domain-specific assumptions. |

## Documentation

Design and governance artifacts live under [`docs/helix/`](docs/helix/README.md).
