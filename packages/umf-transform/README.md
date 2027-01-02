# umf-transform

Target-agnostic medallion pipeline IR, canonical **UMF 0.10.0** adapter, sibling SQL and dbt emitters, and deterministic committed-artifact compile orchestrator.

## Architecture

- `umf_transform.ir`: Target-agnostic dependency graph (`LogicalPlan`, `PlanNode`, `LogicalEdge`, `topological_order()`, `fanout()`, `detect_cycle()`).
- `umf_transform.schema_facts`: Engine-agnostic `ColumnTest` and `ColumnContract` derivation with zero emitter imports.
- `umf_transform.adapter`: Parses canonical UMF 0.10.0 documents (`extensions["umf.transform"]` and `extensions["umf.quality"]`) into typed pipeline specs and validated `LogicalPlan` graphs.
- `umf_transform.emitters`: Sibling `sql` and `dbt` emitters sharing projection/cast semantics while keeping core completely encapsulated.
- `umf_transform.compile`: Deterministic `compile_documents()` orchestrator emitting `sql/`, `dbt/`, `ldp/`, native + GX `quality/` suites, and a SHA-256 `manifest.json`.

## What it does

The table lists entry points, not every exported helper; see `umf_transform.__all__` for the rest.

| Entry point | Input | Output | Engine needed |
|---|---|---|---|
| `umf-transform migrate-tablespec` (`legacy_tablespec.convert_legacy_tablespec_with_report`) | Legacy TableSpec v1.0 YAML/JSON; optional repeatable `--domain-pack` | Canonical UMF 0.10.0 JSON plus a diagnostics status | None |
| `umf-transform bootstrap` (`bootstrap.bootstrap_from_rows`; also `bootstrap_from_duckdb`, `bootstrap_from_spark_df`) | Table name + sample rows, a DuckDB connection, or a Spark DataFrame | Inferred UMF document with ingested-stage expectations | None / DuckDB / Spark |
| `umf-transform compile` (`compile.compile_documents`) | Canonical UMF 0.10.0 YAML/JSON documents | Deterministic `sql/`, `dbt/`, `ldp/`, native + GX `quality/` suites, and SHA-256 `manifest.json`. `--outputs` (`outputs=`) chooses among `sql`, `dbt`, `quality` and `ldp`; the default is all four. `ldp` is refused for tables with ingestion mode `merge`: choose `--outputs sql dbt quality`. `run_committed_artifacts` needs `sql` and `quality`. Files already in the output directory from outputs not chosen are left untouched and are not in the manifest: use a fresh directory, or delete the old `ldp/` folder | None (pure Python) |
| `umf-transform verify` (`backbone.verify_manifest_digests`) | Artifact directory containing `manifest.json` | Verified manifest; fail-closed error on any missing file or digest mismatch | None |
| `run_committed_artifacts` | Committed artifact directory + raw input rows | `BackboneRunResult` with per-node quality gates and materialized rows. Nodes whose manifest has a `load` entry (load mode merge or append, from `source.mode` or else `ingestion.mode`) are merged or appended into the existing target with provenance columns; other nodes are replaced. | DuckDB by default; Spark via `engine=SparkSqlEngine(session, use_temp_views=True)`, which cannot run merge or append loads. The default writes tables and needs a catalog that supports table replacement, such as Delta on Databricks. |
| `incremental.load_batch` (not exported from `umf_transform`; called by `run_committed_artifacts`) | Engine, node id, `LoadPlan`, committed batch SQL, raw rows, a quality-gate callback | `LoadOutcome`: the target after one atomic append or merge, or unchanged when the gate refuses it | A `TransactionalEngine` (DuckDB) |
| `run_conformance_suite` | Artifact directory + raw inputs + two or more named engines | Canonical row-parity report across engines | Two SQL engines (e.g. DuckDB + Spark) |
| `umf-transform validate` | UMF document + JSON rows | Stage-filtered quality result JSON; exit code reflects pass/fail | None (pure-Python executor) |
| `generate_sample_rows` | UMF document, count, seed, context | Deterministic constraint-aware sample rows | None |
| `umf-transform export-excel` / `import-excel` (`excel.export_umf_to_workbook` / `import_workbook_to_umf`) | UMF document ↔ reviewed workbook | Review `.xlsx` ↔ canonical UMF JSON; everything is kept and only edited cells and rows change (see Excel review) | openpyxl |
| `provenance.read_delimited_file` | Delimited file with a header row; optional `load_dt` and `delimiter` | Rows of text values, each stamped with the `meta_*` columns | None |
| `parse_ingestion_source` / `emit_source_read_plan` | Source spec dict or typed source spec | Validated source spec + deterministic read plan; literal secrets rejected | None |

### Input rows and their types

`run_committed_artifacts` takes the type of a raw column from the document, never from the values of a batch.

- **Text source** (every `source.kind` except `parquet`, `delta` and `table`; `delimited` is the default): every raw column is text, whether the rows come from a file or hold Python values. Each value is written as its own text: a Decimal or int with exactly its digits, a bool as `true` or `false`, a float as Python prints it, a date or timestamp as `2026-01-01` or `2026-01-01 10:00:00`. The committed SQL casts that text, and an expression that needs a number casts it itself. A string key therefore keeps Decimal `5` and `5.0` apart; to make them one key, declare the key as decimal with precision and scale.
- **Typed source** (`parquet`, `delta`, `table`): a raw column has the declared type of the model column that reads it. A column with `castFormat` or `fallbackFormats` declares its raw value as text in that pattern on every kind of source, so its raw column is text and the SQL parses it. Digits beyond a decimal column's declared scale are rounded as the engine's cast rounds them, while a value that type cannot hold (more integer digits than the type has, text that is not a number, NaN or infinity in a decimal column, a finite value too large for a double, a fraction in an integer column, or a time of day in a date column) fails the run with an error that names the column. Text is accepted where it spells a value of the declared type: ISO 8601 for a date or timestamp, and `true`, `t`, `yes`, `y`, `1` or their opposites for a boolean. Two model columns that read one raw column must declare the same type; otherwise declare the column once and compute the other with an expression. A raw input cannot be a text source in one document and a typed source in another: the run refuses it before loading anything and names the input and both documents.
- A raw column of a typed source that no model column declares, such as one that only an expression reads, takes the type of its values. A Decimal there is refused: declare the column as decimal with precision and scale.

Timestamps with a time zone are converted to UTC. The provenance columns below always have the types listed there.

### Append and merge loads

The mode `merge` may also be spelled `incremental`. The first load creates the table; later loads never delete a key or an appended row. To keep the target between runs, pass `engine=DuckDbEngine(path)`.

- `append` adds the rows whose hash the target does not hold yet and skips the rest.
- `merge` keeps one row per primary key. Within a batch, `orderBy` picks the row, and duplicates it does not decide fail the load. Between the stored row and a new one, the first by `orderBy` wins; on a tie, or with no `orderBy`, the new row wins. `orderBy` columns must be model columns.
- `merge` records in the table `<node>__loaded` the hash of each file that still has a row once the batch is down to one row per key, so reloading a recorded file changes nothing, even one whose rows all lost to stored rows. A file whose rows all lost to other files in its own batch is not recorded; loaded again, it still loses only if its `orderBy` values are the same as before. A model column filled from `meta_load_dt` or `meta_snapshot_dt` can rank it higher on a later load, and it then replaces the stored row. Keep that table with the target.
- Batch columns that no model column reads are ignored; the node's diagnostics name them unless the model has column expressions.
- The load's quality gate runs on the ingested rows, and an error also leaves the target as it was. A failed raw check raises before the load; with `fail_on_quality_error=False` it is only reported and the load goes on.

Ingested models carry four provenance columns, and models may not declare names starting with `meta_`. Timestamps from `read_delimited_file` are naive UTC.

| Column | Type | Value set by `read_delimited_file` |
|---|---|---|
| `meta_source_checksum` | string | SHA-256 of the file bytes |
| `meta_source_offset` | bigint | Zero-based data row position |
| `meta_snapshot_dt` | timestamp | File modification time |
| `meta_load_dt` | timestamp | `load_dt`, default now; one value per call |

Rows from other inputs have NULL in any of these they do not supply.

## Excel review

`export-excel` writes `Review Overview` (identifiers and module settings, one per row), `Columns`, `Quality`, `Relationships`, `Joins`, `Overrides`, `Candidates`, `Survivorship`, `Keys` (keys other than the primary one), a `Read me` sheet of instructions, and a hidden `Original` sheet holding the document. Each review sheet is an Excel table, and every value is written as text, booleans included (`true`, `false`).

- A changed cell wins over the original. An emptied cell removes the setting; a cell that was empty and stays empty adds nothing. Required data (such as a column's type or a key's fields) cannot be emptied. Lists are comma-separated, or a JSON array when an item holds a comma; structured values are JSON. The edited settings are checked against the released transform schema.
- `row_ref` says which item a row is, and identity is never guessed. To add a row, leave it empty. To remove one, delete the whole row. A sheet with both a row without `row_ref` and a missing original row is refused, so remove and add in two passes: import, then export again.
- Sort or filter with the buttons in a table header, or select whole rows. The import refuses a changed cell that holds what another changed cell of its column held, which is what sorting without `row_ref` leaves. This also refuses a deliberate swap, such as making one column `required` and another `absent-allowed` when each held the other's value: make it in two passes. A sort that moves only blank cells into one row cannot be told from an edit.
- The primary key is edited only in the `primary_key` row of `Review Overview`. The `Columns` sheet has no primary-key column.
- Cells are formatted as text, so leading zeros and dates stay as typed. A number or date that would change the text is refused. So is a number for an exact decimal, or one with more than 15 significant digits: give it as text. A formula is refused; in a cell not formatted as text, start `=` text with an apostrophe.
- A column, module or record can be renamed, or a column removed, only when its old name and id are used nowhere else (the module's own element names, ids, members and key fields do not count): not as a reference, a key or a word of any text, including members this package does not know and the column of the same name in another table. Changing that use in another cell in the same pass is enough; otherwise make the change in the document. A rename keeps every setting of the column. The import also refuses a missing or altered `Original` sheet and a copy of a review sheet. Other extra sheets are ignored.

## Limits

- A gold column's derivation `candidates`, `joinVia` and object-valued `expression` are not compiled. A column that has one of them needs a string `expression`, a `sourceColumn` or a survivorship rule; otherwise compile refuses the document.
- Merge and append loads into an existing target need an engine that implements `TransactionalEngine` (`transaction()` and `table_columns()`). Only `DuckDbEngine` does; any other engine, including `SparkSqlEngine`, is refused with `NotImplementedError` naming the supported engines. The emitted SQL, dbt and LDP files do not implement the append and merge rules.
- A load into an existing target refuses a removed column or a changed column type and asks for the table to be migrated first; a new model column is added with NULL on old rows. Append and merge also refuse a load with any row lacking `meta_source_checksum`, the file hash that identifies the batch, and change nothing, so read files with `provenance.read_delimited_file`.
- Formatted casts read only the date or timestamp pattern: `adapter._extract_cast_pattern` accepts a plain string or a cast object's `pattern` member, and the SQL emitters try each pattern with `TRY_TO_TIMESTAMP`. Other cast options such as `dialect`, `locale`, `timezone`, `version`, and `failurePolicy` stay uninterpreted metadata.
- Compile refuses a document that asks for survivorship or merge settings it does not carry out, and the error names the table, the field and the value. For a whole record only the strategies `coalesce` and `first_non_null` are compiled, and only outside the ingested stage; `partitionBy`, `orderBy` and `priorityOrder` are not compiled with either. No column-level `derivation.survivorship` is compiled. An `ingestion.mode` is compiled only for an ingested table or one with a `source` mapping. The merge key is the primary key, so `ingestion.keyFields` must list the same fields, by field id or `{ module, element }` reference. `exclusionRules` and `postUpsertRules` are not compiled. A field that is not compiled is refused even when it is empty.
- The Excel review keeps every member, but not every member has a cell. Members without one (unknown members, other modules and records, the module description, core relationship metadata, the `rowCountBetween` and `pattern` quality shorthands, facets other than range, length, precision and scale) are carried in the workbook unchanged and are edited in the source document. So is text a cell cannot hold exactly (over 32,767 characters, or with control characters, carriage returns or `_xHHHH_` sequences): its cell shows a `[kept in workbook: …]` notice that can be replaced or emptied, not edited in part.
- Renaming rewrites only the record's members and key fields. Removing or renaming searches whole words, so a column with a common name, such as `total`, is often refused.
- A workbook made by an earlier released version imports as before and holds only that version's subset. Earlier versions refuse a new workbook because it has no `Overview` sheet.
- A decimal written as a plain JSON number with more digits than a float holds is already rounded when the source file is loaded, before any export.
- The workbook is tested with openpyxl and with a headless LibreOffice save (where LibreOffice is installed). It has not been tested in Excel.
- Documents are read by the `umf-core` wheel (UMF's Rust core, a native abi3 wheel that brings pydantic). The wheel does not ship the transform schema, so a copy (the released `umf-v0.10.24` schema) ships inside the package, and the Excel import checks each `umf.transform` payload against it through the core's schema validator. Whole documents are not validated by the core yet, and vocabulary versions are not enforced.

Artifact filenames use the logical name for lowercase ASCII names consisting of letters, digits, underscores and hyphens (except names beginning with a hyphen, the reserved `_umf_` prefix, or Windows device names). Other names use `_umf_` followed by lowercase UTF-8 hex. SQL and manifests preserve logical names; dbt uses mapped model names with aliases for the logical relations. A `sourceColumn` is one literal column name, including any dots or quotes.
