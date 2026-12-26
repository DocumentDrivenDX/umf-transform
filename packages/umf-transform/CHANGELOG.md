# Changelog

## Unreleased

### Documents are read by the UMF core

- `umf-quality` and `umf-transform` depend on `umf-core` (`>=0.10.24,<0.11`), UMF's Rust core as a native abi3 wheel, which brings `pydantic`. `umf-quality` no longer depends on `pyyaml`; `umf-transform` still does, for the dbt output.
- `load_umf_document` and the CLI's reading of domain packs and legacy TableSpecs use the core reader. YAML 1.2 scalars are read as before (bare `on`, `off`, `yes`, `no` stay strings). New refusals, as `ValueError`: non-string mapping keys (an unquoted YAML `1:` or `true:` key used to be accepted; quote it), duplicate keys (a JSON file or YAML used to keep the last value), YAML aliases, `.inf` and `.nan`, and integers beyond 2^53 - 1 in magnitude. A JSON number too large for a float is refused instead of becoming infinity.
- `umf_quality.yaml12` is removed.
- The Excel import's schema check is evaluated by the core's schema validator instead of this package's own reading of the schema. It refuses the same edits; its messages are the core's, for example `umf.transform.source must have required property 'kind'` instead of `umf.transform.source needs kind`.

### Append and merge loads

- `run_committed_artifacts` loads `append` and `merge` models into an existing target, on DuckDB only and in one transaction. Nothing is deleted. A new model column is added; a removed or retyped one is refused.
- Every input row needs a file hash in `meta_source_checksum`, for merge as for append; a load without it is refused.
- `append` skips batches whose hash the target already holds. `merge` keeps one row per primary key, chosen by `orderBy`: duplicates within a batch that it does not decide fail the load, and a tie between the stored row and a new one goes to the new row. It records in `<node>__loaded` the hash of each file with a row left after the batch is reduced to one row per key, so a reloaded file that is recorded changes nothing. An unrecorded file stays out only if its `orderBy` values are the same on reload, which a column filled from `meta_load_dt` or `meta_snapshot_dt` does not ensure.
- Ingested models carry `meta_source_checksum`, `meta_source_offset`, `meta_snapshot_dt` and `meta_load_dt`; the `meta_` prefix is reserved. `provenance.read_delimited_file` reads a delimited file and fills them.

### Gold columns take their declared type

- Curated and gold projections in the SQL, dbt and LDP output cast each column to its declared type. A value that cannot be converted fails the run (on Spark this needs ANSI mode, the default since Spark 4). A fractional value in a column declared integer is converted to an integer: Spark truncates it, DuckDB rounds it.
- A date or timestamp column with `castFormat` or `fallbackFormats` is parsed with those patterns, as in ingested models: a value that matches none of them becomes NULL. These patterns are for text input: remove them from a gold column whose upstream column is already a date or timestamp.
- Not cast: a decimal without both `precision` and `scale`, a `time` column, and a field without `scalarType`.

### Dependencies by module id

- A dependency resolves by node id, then table name, then module id, so `{"module": "<module id>"}` works when the module id differs from its `output.tableName`. A module id shared by several documents is refused with the candidate tables. `baseTable` and `joins[].table` stay table names.
- When documents share a name, each keeps its own quality suite: the suite files are named by node id instead of table name. The committed run evaluates every suite, including those of documents with a custom `nodeId`, and does not create a table-name view where another node has that name. Manifest nodes carry `table_name`.

### Quality checks on dates and timestamps

- Range and allowed-value checks compare native date and timestamp cells with the suite's string literals as dates and timestamps. A value without a time zone counts as UTC. A literal that cannot be parsed matches no cell. Suites keep their string literals.

### Merge ingestion: ordering and key checks

- `orderBy` entries may be `{column, direction, nulls}` (default `desc`, `nulls: last`); the winner per key is the first row under the equivalent SQL `ORDER BY`. A bare string still names a column. The old implicit `_load_ts` default is gone: with no `orderBy`, any key with several rows in a batch fails the run.
- Merge requires a declared primary key (compile error otherwise). A NULL or empty key after casting, a failed cast on a key column, or duplicates that the ordering does not decide fail the run and replace nothing. The emitted SQL raises with `raise_error`, which is Spark SQL; the DuckDB runtime maps it to `error`. In the LDP output the duplicate-key rule applies per micro-batch, since the dataset is a streaming table.
- Upstream schema change needed: see `docs/upstream/transform-order-by.md`.

### Excel review

`export-excel` writes a workbook that keeps the whole document (review format 4), and `import-excel` applies only the cells and rows that changed. Workbooks written by 0.1.0a1 still import as before.

Limits, and what the previous workbook allowed that this one does not:

- The primary key is edited only on `Review Overview`; the `Columns` sheet has no primary-key column.
- A column, module or record cannot be renamed, or a column removed, while its old name or id is used anywhere else in the document, including a same-named column of another table and words in free text. Change that use in the same pass, or make the change in the document.
- Values cannot be swapped within one column in one pass: make the swap in two passes.
