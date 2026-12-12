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
| `umf-transform export-excel` / `import-excel` (`excel.export_umf_to_workbook` / `import_workbook_to_umf`) | UMF document ↔ reviewed workbook | Review `.xlsx` ↔ canonical UMF JSON; everything is kept and only edited cells and rows change (see Excel review) | openpyxl |
| `parse_ingestion_source` / `emit_source_read_plan` | Source spec dict or typed source spec | Validated source spec + deterministic read plan; literal secrets rejected | None |

## Excel review

`export-excel` writes `Review Overview` (identifiers and module settings, one per row), `Columns`, `Quality`, `Relationships`, `Joins`, `Overrides`, `Candidates`, `Survivorship`, `Keys` (keys other than the primary one), a `Read me` sheet of instructions, and a hidden `Original` sheet holding the document. Each review sheet is an Excel table, and every value is written as text, booleans included (`true`, `false`).

- A changed cell wins over the original. An emptied cell removes the setting; a cell that was empty and stays empty adds nothing. Required data (such as a column's type or a key's fields) cannot be emptied. Lists are comma-separated, or a JSON array when an item holds a comma; structured values are JSON and must have the shape the transform schema gives them.
- `row_ref` says which item a row is, and identity is never guessed. To add a row, leave it empty. To remove one, delete the whole row. A sheet with both a row without `row_ref` and a missing original row is refused, so remove and add in two passes: import, then export again.
- Sort or filter with the buttons in a table header, or select whole rows. **Sorting only some columns can put hidden settings on the wrong row.** The import refuses a row whose names now belong to another row's `row_ref`, but it cannot tell such a sort from ordinary edits when the sorted cells leave each row's identifying cells (such as `table` and `alias`, or `name`) where they were.
- Change the primary key in `Review Overview`; the `Columns` flags only show it.
- Cells are formatted as text, so leading zeros and dates stay as typed. A number or date that would change the text is refused, including a number where an exact decimal is needed. A formula is refused; in a cell not formatted as text, start `=` text with an apostrophe.
- The import also refuses renaming a column that has settings attached or is still named elsewhere, removing a column that is still referenced, a missing or altered `Original` sheet, and a copy of a review sheet. Other extra sheets are ignored.

## Limits

- Formatted casts read only the date or timestamp pattern: `adapter._extract_cast_pattern` accepts a plain string or a cast object's `pattern` member, and the SQL emitters try each pattern with `TRY_TO_TIMESTAMP`. Other cast options such as `dialect`, `locale`, `timezone`, `version`, and `failurePolicy` stay uninterpreted metadata.
- The Excel review keeps every member, but not every member has a cell. Members without one (unknown members, other modules and records, the module description, core relationship metadata, the `rowCountBetween` and `pattern` quality shorthands, facets other than range, length, precision and scale) are carried in the workbook unchanged and are edited in the source document. So is text a cell cannot hold exactly (over 32,767 characters, or with control characters, carriage returns or `_xHHHH_` sequences): its cell shows a `[kept in workbook: …]` notice that can be replaced or emptied, not edited in part.
- Renaming a column does not rewrite what refers to it, including SQL expressions; the import refuses instead. Removing a column checks structured references, not names inside `where`, join `on` or other expressions. Both look only at known places, never at unknown members.
- A workbook made by an earlier released version imports as before and holds only that version's subset. Earlier versions refuse a new workbook because it has no `Overview` sheet.
- A decimal written as a plain JSON number with more digits than a float holds is already rounded when the source file is loaded, before any export.
- The workbook is tested with openpyxl and with a headless LibreOffice save (where LibreOffice is installed). It has not been tested in Excel.
- No upstream UMF package is needed at run time: the runtime depends only on `umf-quality`, the released transform schema is pinned under `tests/schemas/` from tag `umf-v0.10.18` instead of being imported from an upstream package, and vocabulary versions are not enforced.
