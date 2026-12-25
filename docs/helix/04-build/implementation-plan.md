---
ddx:
  id: umf-transform.implementation-plan
  type: implementation-plan
  activity: build
  authoring:
    home: repo
  links:
    - id: umf-transform.prd
      kind: governed_by
    - id: umf-transform.architecture
      kind: governed_by
---

# Implementation plan

## Scope

Close verification and documentation gaps in the [PRD](../01-frame/prd.md) and [architecture](../02-design/architecture.md). Preserve the core import boundary, paired wheels, and upstream ownership of UMF schemas.

FR-1–4 have implementation and direct tests for baseline suites, contextual nullability, staged execution and profiling, graph order and cycles, and core imports. FR-5–6 have end-to-end coverage for casts, joins, survivorship, SQL and dbt output, and repeatable artifacts. The compiler also emits LDP and GX JSON. DuckDB execution, optional Spark paths, schema bootstrap, Excel review, and TableSpec migration and sample generation extend beyond the original PRD. Excel review keeps the whole input and applies the edited cells. Formatted casts use date and timestamp patterns; the adapter extracts the pattern from a cast object and leaves options such as locale and failure policy uninterpreted.

## Upstream status

The shipped transform schema matches `umf` commit [`e76b9ee7c`](https://github.com/DocumentDrivenDX/umf/blob/e76b9ee7c897be7b16295453486a6e56066e1f67/spec/extensions/transform/schema.json), originally taken from git tag `umf-v0.10.18`, which upstream has since removed. The latest release, [UMF v0.10.24](https://github.com/DocumentDrivenDX/umf/releases/tag/umf-v0.10.24), keeps the core marker at `0.10.0` and quality at `0.1.0`. Its transform schema differs from the shipped copy: a module needs `stage`, `role` or `layer` rather than `stage` alone; modules gain `tableName` and `survivorship`, which elements may not carry; `source.mode` is an enum of snapshot, incremental and merge; and `ingestion.orderBy` is an array of strings. [`tests/schemas/README.md`](../../../tests/schemas/README.md) records both checksums. Transform 0.2.0 adds typed module model and source settings and element-level `sourceColumn` and `expression`. Strict validation can now reject formerly open members with the wrong scope or shape, including lowercase join types accepted by the adapter. The runtime does not depend on an upstream UMF package or enforce the vocabulary version.

The legacy registration request is already shipped. [CONTRACT-086](https://github.com/DocumentDrivenDX/umf/blob/umf-v0.10.24/docs/helix/02-design/contracts/CONTRACT-086-transform.md) and [the schema](https://github.com/DocumentDrivenDX/umf/blob/umf-v0.10.24/spec/extensions/transform/schema.json) register optional module-level `legacyTableSpec` and exclude it from the element branch. It is a nonempty object. Its optional nonempty `domainTypes` map takes nonempty column keys to nonempty native strings, and `domainTypeDefinitions` takes nonempty type keys to definition objects. The package descriptor embeds the schema and declares transform 0.2.0. These values remain opaque metadata with no core semantic type or quality rule inferred.

Adopting the `umf-core` wheel for document loading, validation and TableSpec import is pending under the stack decision for one shared Rust core (UMF ADR-010); it is queued as slice 11 in [alignment-2026-12-24](../06-iterate/alignment-2026-12-24.md).

## Implementation slices

| Order | Work and rationale | Size / small-model ready | Files and proof |
|---|---|---|---|
| 1 | Execute committed SQL and Spark DataFrame tests on real engines. | Small / yes | DuckDB covers the existing artifact runner and ingestion SQL. Sail serves Spark Connect for SQL parity, quality, profiling, and schema bootstrap. The scheduled Apache Spark job runs the compatibility marker for SQL, temporal casts, quality, profiling, and schema bootstrap. |
| 2 | Exercise the pinned transform contract so output declarations cannot drift from emitted payloads. | Medium / yes | Copy the transform extension schema from `umf` commit `e76b9ee7c` (`spec/extensions/transform/schema.json`, originally taken from tag `umf-v0.10.18`) into `packages/umf-transform/src/umf_transform/transform.schema.json`, recording the commit, path, and SHA-256 in `tests/schemas/README.md`; add `jsonschema` to the workspace dev group only, with no package under `packages/` depending on it. Add `tests/test_released_transform_schema.py`, which checks the pinned checksum, validates every module- and element-level payload emitted by the commerce shipment, retained-domain-types, and gold-summary legacy fixtures against the schema, and refuses a module payload carrying `castFormat` plus list-shaped and empty `domainTypes` maps. Tests do not use the network. This slice is built. |
| 3 | Reconcile the supported feature list and limits so users can choose an entry point and engine. | Small / yes | Added the "What it does" table and "Limits" list to `packages/umf-transform/README.md`, covering every CLI subcommand and exported entry function with its input, output, and required engine. Corrected `README.md`, `docs/helix/01-frame/prd.md`, and `docs/helix/02-design/architecture.md` where the table showed gaps (LDP and GX outputs, backbone execution), linked them to the table instead of repeating it, and replaced the unresolved ADR-012 label with the `umf_transform.backbone` reference. Output claims checked against `test_compile_e2e_emits_ldp_and_gx_suites` and `test_duckdb_end_to_end_committed_artifact_execution`. This slice is built. |
| 4 | Keep every setting through the Excel review, so a review cannot silently discard one (owner decision, 2026-12-12). | Medium / no | The `excel_*.py` modules keep the source document in the workbook and apply only edited cells and rows; `excel.py` still reads older workbooks as before. `tests/test_excel_fidelity.py` takes its list of settings from the pinned transform schema, requires a fixture value and a single-cell edit for each, validates the imported result against the schema, and covers row and cell edge cases with openpyxl on real files. `tests/test_excel_review_findings.py` covers import refusals and edge cases, including a headless LibreOffice save where LibreOffice is installed. Behaviour and limits are in the package README. This slice is built. A second model reviewed it in four rounds before pull request 9 merged on 2026-12-12. Behaviour in Excel itself is unverified. |
| 5 | Select one row per key by SQL-style ordering and refuse duplicate keys, so a merge is deterministic. | Medium / yes | `orderBy` entries carry a direction and null placement. That object form goes beyond the released transform schema, which types `orderBy` as an array of column-name strings; it is a pending upstream proposal ([transform-order-by](../../upstream/transform-order-by.md)), not settled contract. A merge run fails on a duplicate key it cannot order. `tests/test_merge_ordering.py` covers ordering, empty string keys, and emitter output. This slice is built. |
| 6 | Record where each ingested row came from and load batches into an existing target without deleting rows. | Large / no | `provenance.py` defines the provenance columns; the emitters add them to the ingested layer and the file reader (`read_delimited_file`) fills them, `sql_runtime.py` gives engines a transaction capability, and `incremental.py` runs atomic append and merge loads into an existing target. Append skips batch hashes already present in the target; only merge keeps a ledger table of loaded hashes. Execution stays in this workspace because it is the host-side runtime (ADR-001). `tests/test_provenance_columns.py` and `tests/test_incremental_load.py` cover them. This slice is built. |

## Test engine selection

The probe ran on forseti under Python 3.12 on x86-64 Linux with four CPUs. First
query includes imports, startup, and `SELECT 1`. Total covers a tiny workload with
window deduplication, a join and aggregate, temp views, formatted dates and
timestamps, invalid casts, and DataFrame predicates and profiling operations
where available. Installed sizes include the dependencies used by each probe
and exclude the Python interpreter. Wheel availability comes from release
files for Python 3.11 and 3.12.

| Engine | First query / total | Installed MiB | Linux / macOS wheels | Licence | Result |
|---|---:|---:|---|---|---|
| Sail 0.8.0 and Spark Connect client 4.3.0 | 0.83 / 0.98 s | 499 | Sail wheels on x86-64 and ARM64 for both OSes. The universal Python client builds from a source archive. | Apache-2.0 | Ran temp-view SQL, window deduplication, joins, aggregates, `TRY_CAST`, and formatted timestamp fallback. Spark Connect ran filters, set and regex predicates, null and distinct counts, min/max, samples, and schema inspection. Sail lacks `TRY_TO_DATE`. [Sail](https://pypi.org/project/pysail/0.8.0/) · [client](https://pypi.org/project/pyspark-client/4.3.0/) |
| DuckDB 2.0.1 SQL | 0.15 / 0.16 s | 67 | x86-64 and ARM64 on both OSes | MIT | Retain for committed artifacts and ingestion. The existing DuckDB adapter translates Spark-style formatted casts. [DuckDB](https://pypi.org/project/duckdb/2.0.1/) |
| DuckDB 2.0.1 Spark API | 0.25 / 0.72 s | 67 | Same DuckDB wheel | MIT | Can register and filter DataFrames, but lacks `DataFrame.agg` for profiling. [DuckDB](https://pypi.org/project/duckdb/2.0.1/) |
| SQLFrame 4.11.1 with DuckDB | 0.46 / 0.84 s | 168 | Universal Python wheel plus DuckDB wheels | MIT | Passed the DataFrame probe. The SQL translator passed ordinary formatted casts, but the emitted `TRY_TO_TIMESTAMP` fallback failed on DuckDB. [SQLFrame](https://pypi.org/project/sqlframe/4.11.1/) |
| DataFusion 55.0.0 | 0.47 / 0.49 s | 286 | x86-64 and ARM64 on both OSes | Apache-2.0 | Passed the window, join and aggregate query and `TRY_CAST`. Lacks temporary views and Spark-format parsing in this probe. [DataFusion](https://pypi.org/project/datafusion/55.0.0/) |
| Embedded PostgreSQL via pgserver 0.1.4 and Psycopg 3.3.10 | 0.86 / 0.87 s | 41 | Linux x86-64 and macOS x86-64/ARM64 for pgserver | Apache-2.0 for pgserver, PostgreSQL for server, LGPL-3.0 for driver | Passed the window, join and aggregate query and temp views. Rejects the emitted `TRY_CAST` syntax. [pgserver](https://pypi.org/project/pgserver/0.1.4/) · [Psycopg](https://pypi.org/project/psycopg/3.3.10/) |

Sail is the only probed option that ran both the quality DataFrame calls through
Spark Connect and the adapted Spark SQL. DuckDB remains the reference for the
existing portable artifact runner. The existing `SqlEngine` protocol,
`DuckDbEngine` and `SparkSqlEngine` already support caller-supplied engines.

The scripted SQL engine returned rows based on model names, so invalid emitted
SQL could pass. The Spark session, DataFrame, and Row imitations echoed DuckDB
outputs and skipped planning, schema inference, temp-view resolution and actual
Row conversion. The quality and bootstrap imitations also supplied Python
predicates, aggregates and schema metadata. The tests now use real Spark
operations and schemas. Row-level mismatch reporting still has direct coverage
using fabricated input data.

The old SQL used `TRY_TO_DATE`, which Sail rejects and older Spark versions
lack. Formatted dates now try each format with `TRY_TO_TIMESTAMP`, then cast the
first non-null result to `DATE`. The committed commerce artifacts verify both
the primary and fallback date formats on DuckDB, Sail and Apache Spark.
[Spark SQL built-in functions](https://spark.apache.org/docs/4.1.4/api/sql/index.html)

CI runs the full suite on Python 3.11 and 3.12 and runs the Apache Spark marker daily.

`tests/test_conformance.py` covers suite-level divergence
(`test_conformance_suite_reports_divergence_after_quality_failure`) and catalog writes
(`test_spark_sql_engine_default_writes_table`), and `tests/test_temporal_casts.py` compares date and timestamp parsers across engines. The tests document the DuckDB adapter's current NULL result for zoned formats
and Sail's rejection of quoted pattern literals. Apache Spark parses the same
zoned timestamp successfully.

## Execution contract

Use local commits and a different-model review. Run slice-specific tests while editing and the full suite once at closeout. Token usage is unknown and no spending ceiling was supplied. Use fabricated commerce or logistics fixtures.

## Continuation evidence

The local alignment writes `umf.transform` 0.2.0 from bootstrap, migration, and the import of older Excel workbooks. Existing compiler inputs declaring 0.1.0 remain usable. The package version stays 0.1.0a1. The real-engine checks replace the imitation that failed in the [previous scheduled job](https://github.com/DocumentDrivenDX/umf-transform/actions/runs/48892852457/job/150363647277).

## Validation plan

Use the slice gates above and the existing `test_core_modules_never_import_emitters_or_dbt` boundary test. Run the workspace version, lint, format, and full-suite checks at closeout.

## Risks and rollbacks

Transform 0.2.0 types keys that were formerly open. Use a release-pinned validator to distinguish schema compatibility from permissive runtime parsing. Revert producer declaration changes as one commit if a downstream consumer requires the older vocabulary.

## Exit criteria

The scheduled test path passes locally with PySpark, representative producer output validates against the release contract, and documented behavior matches the tested capabilities. Record the workbook scope and independent review outcome.
