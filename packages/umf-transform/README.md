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

- A changed cell wins over the original. An emptied cell removes the setting; a cell that was empty and stays empty adds nothing. Required data (such as a column's type or a key's fields) cannot be emptied. Lists are comma-separated, or a JSON array when an item holds a comma; structured values are JSON. The edited settings are checked against the released transform schema.
- `row_ref` says which item a row is, and identity is never guessed. To add a row, leave it empty. To remove one, delete the whole row. A sheet with both a row without `row_ref` and a missing original row is refused, so remove and add in two passes: import, then export again.
- Sort or filter with the buttons in a table header, or select whole rows. The import refuses a changed cell that holds what another changed cell of its column held, which is what sorting without `row_ref` leaves. This also refuses a deliberate swap, such as making one column `required` and another `absent-allowed` when each held the other's value: make it in two passes. A sort that moves only blank cells into one row cannot be told from an edit.
- The primary key is edited only in the `primary_key` row of `Review Overview`. The `Columns` sheet has no primary-key column.
- Cells are formatted as text, so leading zeros and dates stay as typed. A number or date that would change the text is refused. So is a number for an exact decimal, or one with more than 15 significant digits: give it as text. A formula is refused; in a cell not formatted as text, start `=` text with an apostrophe.
- A column, module or record can be renamed, or a column removed, only when its old name and id are used nowhere else (the module's own element names, ids, members and key fields do not count): not as a reference, a key or a word of any text, including members this package does not know and the column of the same name in another table. Changing that use in another cell in the same pass is enough; otherwise make the change in the document. A rename keeps every setting of the column. The import also refuses a missing or altered `Original` sheet and a copy of a review sheet. Other extra sheets are ignored.

## Limits

- Formatted casts read only the date or timestamp pattern: `adapter._extract_cast_pattern` accepts a plain string or a cast object's `pattern` member, and the SQL emitters try each pattern with `TRY_TO_TIMESTAMP`. Other cast options such as `dialect`, `locale`, `timezone`, `version`, and `failurePolicy` stay uninterpreted metadata.
- Compile refuses a document that asks for survivorship or merge settings it does not carry out, and the error names the table, the field and the value. For a whole record only the strategies `coalesce` and `first_non_null` are compiled, and only outside the ingested stage; `partitionBy`, `orderBy` and `priorityOrder` are not compiled with either. No column-level `derivation.survivorship` is compiled. An `ingestion.mode` is compiled only for an ingested table or one with a `source` mapping. The merge key is the primary key, so `ingestion.keyFields` must list the same fields, by field id or `{ module, element }` reference. `exclusionRules` and `postUpsertRules` are not compiled. A field that is not compiled is refused even when it is empty.
- The Excel review keeps every member, but not every member has a cell. Members without one (unknown members, other modules and records, the module description, core relationship metadata, the `rowCountBetween` and `pattern` quality shorthands, facets other than range, length, precision and scale) are carried in the workbook unchanged and are edited in the source document. So is text a cell cannot hold exactly (over 32,767 characters, or with control characters, carriage returns or `_xHHHH_` sequences): its cell shows a `[kept in workbook: …]` notice that can be replaced or emptied, not edited in part.
- Renaming rewrites only the record's members and key fields. Removing or renaming searches whole words, so a column with a common name, such as `total`, is often refused.
- A workbook made by an earlier released version imports as before and holds only that version's subset. Earlier versions refuse a new workbook because it has no `Overview` sheet.
- A decimal written as a plain JSON number with more digits than a float holds is already rounded when the source file is loaded, before any export.
- The workbook is tested with openpyxl and with a headless LibreOffice save (where LibreOffice is installed). It has not been tested in Excel.
- No upstream UMF package is needed at run time: the runtime depends only on `umf-quality`, the released transform schema from tag `umf-v0.10.18` ships inside the package instead of being imported from an upstream package, and vocabulary versions are not enforced.
