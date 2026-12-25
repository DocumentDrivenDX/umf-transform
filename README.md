# umf-transform

Declarative medallion pipelines (`umf-transform`) and portable data quality (`umf-quality`) for canonical **UMF 0.10.0** documents.

This repository follows **Option 3 (Spec-in-UMF + One Multi-Package Runtime Workspace)**:

- Declarative extension schemas (`umf.transform` `0.2.0` and `umf.quality` `0.1.0`) and operational table lifecycles (`umf.tables`, `CONTRACT-081`) live upstream in `DocumentDrivenDX/umf`.
- This `uv` workspace ships two paired Python 3.11+ wheels at one shared version (`0.1.0a1`) under `MIT OR Apache-2.0`.

## Packages

| Package | PyPI / Distribution | Import | Role |
|---|---|---|---|
| [`packages/umf-quality`](packages/umf-quality/README.md) | `umf-quality` | `umf_quality` | Baseline expectation generation, generic contextual nullability, staged tabular & Connect-safe Spark evaluation (`SparkNativeQualityExecutor`), JVM-free Spark-SQL profiling (`SparkNativeProfiler`), and GX JSON suite export/import. |
| [`packages/umf-transform`](packages/umf-transform/README.md) | `umf-transform` | `umf_transform` | Target-agnostic pipeline IR, canonical UMF 0.10.0 adapter, sibling SQL, dbt, and Databricks LDP emitters, deterministic compile orchestrator, committed-artifact DuckDB backbone (`umf_transform.backbone`), legacy TableSpec v1.0 migrator, deterministic sample generator, and CLI. Depends on `umf-quality`. |

The [What it does](packages/umf-transform/README.md#what-it-does) table lists every command and entry function with its input, output, and required engine; the [Limits](packages/umf-transform/README.md#limits) list states where support stops.

## Quickstart

```bash
uv sync --all-packages
uv run python scripts/check_versions.py
uv run ruff check . && uv run ruff format --check .
uv run pytest -q
```

Routine tests use DuckDB for committed-artifact and ingestion execution. A local
[Sail](https://docs.lakesail.com/sail/latest/introduction/getting-started/) server
uses the Spark Connect client for Spark SQL parity, DataFrame quality checks,
profiling, and schema bootstrap. This setup needs no JVM. The scheduled CI job
uses Apache Spark to check SQL parity, temporal parsing, catalog behavior,
quality, profiling, and schema bootstrap.
You can reproduce that selection with Java 21 installed locally.

```bash
UMF_TEST_SPARK=apache uv run --python 3.12 --all-packages --no-group sail --with pyspark==4.3.0 \
  pytest -q -m apache_spark
```

See the [engine comparison](docs/helix/04-build/implementation-plan.md#test-engine-selection)
for the measured tradeoffs. To execute compiled models from Python with a Spark
or Spark Connect session, pass `engine=SparkSqlEngine(session, use_temp_views=True)`
to `run_committed_artifacts`. The adapter is available from `umf_transform`.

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
# or, with ingestion mode merge, choose the outputs without ldp:
# uv run umf-transform compile models/*.umf.json --out build/out --outputs sql dbt quality
uv run umf-transform verify build/out
uv run umf-transform validate models/orders.umf.json --data rows.json --stage ingested
uv run umf-transform bootstrap --table orders --data rows.json --out orders.umf.json
uv run umf-transform export-excel orders.umf.json --out orders.xlsx
uv run umf-transform import-excel orders.xlsx --out orders.reviewed.umf.json
uv run umf-transform migrate-tablespec legacy_table.yaml --out canonical.umf.json
```

`migrate-tablespec` prints a JSON status whose `diagnostics` list every native TableSpec value it retained without interpreting. Column `domain_type` annotations have no canonical UMF equivalent: CONTRACT-078 forbids inferring a core `semanticTypes` reference from them. The migrator keeps them verbatim in the module-scope `umf.transform` member `legacyTableSpec`:

```json
"legacyTableSpec": {
  "domainTypes": {"weight_kg": "mass_kg"},
  "domainTypeDefinitions": {"mass_kg": {"description": "Gross package mass in kilograms."}}
}
```

`domainTypes` maps column name to the native `domain_type`. Domain type definitions (descriptions) live in the domain registry, not in the table. Pass `--domain-pack pack.json` to copy the definitions of the types the table uses into `domainTypeDefinitions`. Without it, the migrator warns that the definitions were not supplied. `--domain-pack` may be repeated to merge several packs (a type defined differently by two packs is an error); pack type names must be strings. UMF documents, domain packs and legacy specs are read with YAML 1.2 scalar rules, so `no`, `on`, `yes` and `off` stay strings; only `true` and `false` are booleans (a boolean type name is rejected). A `domain_type` that is blank is ignored, and one that is not a string is reported and not retained. `export-excel` and `import-excel` show `legacyTableSpec` as JSON in the `legacy_table_spec` row on the Review Overview sheet. Nothing in the compiler reads `legacyTableSpec`.

Bootstrap and TableSpec migration write `umf.transform` vocabulary `0.2.0`, which registers `legacyTableSpec` at module scope; Excel import keeps the document's own declaration (an older workbook gets `0.2.0`). The document marker remains `umf: "0.10.0"` and `umf.quality` remains `0.1.0`. The shipped transform schema is the released `umf-v0.10.24` schema; see [`tests/schemas/README.md`](tests/schemas/README.md).

Documents that declare `umf.transform` 0.1.0 still compile, and new documents are written as 0.2.0.

Evaluate a generated or declarative quality suite in pure Python (no Spark driver or warehouse connection required):

```python
from umf_quality.baseline import generate_baseline_suite
from umf_quality.evaluator import TabularQualityExecutor

suite = generate_baseline_suite(customer_umf, context="ingested")
result = TabularQualityExecutor().evaluate(suite, rows, stage="ingested")
assert result.passed
```

## Ecosystem

![Platform Architecture](docs/helix/visuals/ecosystem.svg)

*Rendered with `@documentdrivendx/umf-visual` `0.9.0` from [`docs/helix/visuals/src/ecosystem.umf.visual.json`](docs/helix/visuals/src/ecosystem.umf.visual.json) · [Live interactive explorer](https://documentdrivendx.github.io/architecture.html) ([full-screen](https://documentdrivendx.github.io/architecture/explorer.html))*

| Repository / Package | Responsibility | Relationship to `umf-transform` |
|---|---|---|
| `umf` | Authoritative UMF 0.10.0 metamodel, core schema validation, extension schemas (`spec/extensions/transform/`, `spec/extensions/quality/`), and `umf.tables` (`CONTRACT-081`). | Upstream schema authority; `umf-transform` and `umf-quality` consume canonical UMF 0.10.0 documents without redefining metamodel semantics. |
| `umf.tables` | Operational PostgreSQL/Delta table lifecycle extension (`CONTRACT-081`) inside `umf`. | Separate operational lifecycle surface; `umf.transform` models medallion pipelines, while `umf.tables` governs operational tables, seeds, and commands. |
| `umf-access` | Typed operational table query/mutation DSL and `umf-codegen` (`CONTRACT-079`, `CONTRACT-081`) inside `umf`. | Runtime execution layer for `umf.tables` consumed by `batten`, `lintel`, and `truss`; complements `umf-transform` medallion batch pipelines. |
| `umf-quality` | Standalone data quality expectation synthesis, contextual nullability, staged evaluation, and profiling. | Shipped here (`packages/umf-quality`); consumed by `umf-transform` and reusable standalone by `batten`, `ashlar`, and `ux-builder-studio`. |
| `umf-transform` | Medallion pipeline IR, canonical UMF 0.10.0 adapter, sibling SQL + dbt + Databricks LDP emitters, deterministic compile orchestrator, committed-artifact DuckDB backbone, legacy TableSpec v1.0 migrator, and CLI. | Shipped here (`packages/umf-transform`); depends on `umf-quality`. |
| `weft` | Universal UMF-powered SQL dialect and logical query compiler. | Sibling compiler for ad-hoc/query lowering; `umf-transform` focuses on batch/medallion ingestion, derivation, and dbt packaging. |
| `truss` | Embeddable PostgreSQL 18 property-oriented graph store driven by UMF. | Sibling consumer of `umf` and `weft`. |
| `ashlar` | Domain-independent property graphs on Unity Catalog managed Delta tables. | Can reuse `umf-quality` for Connect-safe data validation and profiling over Delta sources. |
| `arras` | Ontology interface (UMF types, actions, freshness-aware reads) over Truss and Ashlar. | Downstream runtime in the UMF ecosystem. |
| `batten` | Application SDK with UMF/Weft/PostgreSQL local host, ASGI registry, and object store. | Hosts apps built by `ux-builder-studio`; can embed `umf-quality` directly without pulling in medallion SQL/dbt emitters. |
| `lintel` | Dynamic GraphQL (Relay connections, DataLoader batching, global node IDs) and OpenAPI 3.1 API layer generated from UMF (`lintel-api`, `CONTRACT-001`–`006`). | Exposes UMF schemas over HTTP/GraphQL for `batten` and published apps using `umf-access` executors. |
| `tether` | Agent harness interface (`novirhiza-tether` `0.3.2`) with typed tools, policy/approval gates, durable sessions, Web UI, TUI, and Databricks Apps carrier. | Connects operators and agents to Arras MCP tools and planned `batten.tether` app operations. |
| `ux-builder-studio` | Conversational app authoring studio (`umf.app`, `umf.ux`, `umf.connect`, `ux-builder`, OUI). | Builds declarative UMF business apps that run on `batten`; can inspect `umf-quality` profiles and expectation results. |
| `tablespec` | Legacy domain-heavy Spark/Databricks pipeline toolkit. | Historical inspiration only; `umf-transform` is a cleanroom `MIT OR Apache-2.0` rebuild over canonical UMF 0.10.0 with zero domain-specific assumptions. |

## Documentation

Design and governance artifacts live under [`docs/helix/`](docs/helix/README.md).
