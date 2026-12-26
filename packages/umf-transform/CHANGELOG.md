# Changelog

## Unreleased

### Date and timestamp format patterns

- `castFormat` and `fallbackFormats` patterns are written into Spark SQL as Spark string literals: backslash and single quote are backslash-escaped. A pattern with a backslash, or a quote after a backslash, is no longer altered or able to end its literal early. The DuckDB runtime reads the escaped literal back before it translates the pattern. Quoted literals such as `'T'` now also work on Sail, which read the earlier doubled-quote form as a pattern with a bare `T`.

### Nullability values must be booleans

- A `contextualNullability` value that is not a boolean is refused with an error naming the field and context. Before, any value was read by truthiness, so the string `"false"` marked the field nullable.

### Context no longer selects a stage

- `generate_baseline_suite(context=...)` used to put the not-null expectation of a field in the stage named by the context when the context was `raw`, `ingested`, `curated` or `any`. A context now only selects the field's `contextualNullability`; the not-null expectation is always in the `ingested` stage. A suite generated with a context named `raw`, `curated` or `any` therefore no longer has not-null checks in that stage.
- A caller that relied on the old behaviour declares the expectation with an explicit `stage` in `extensions["umf.quality"]`.

### Narrower orderBy

- `source.orderBy` and `ingestion.orderBy` must be a list. A bare string or a single object, a column name with leading or trailing whitespace, and a `direction` or `nulls` that is not lower case are refused, naming the form. These were accepted before and are outside the released UMF contract.

### Documents are read by the UMF core

- `umf-quality` and `umf-transform` depend on `umf-core` (`>=0.10.24,<0.11`), UMF's Rust core as a native abi3 wheel, which brings `pydantic`. `umf-quality` no longer depends on `pyyaml`; `umf-transform` still does, for the dbt output.
- `load_umf_document` and the CLI's reading of domain packs and legacy TableSpecs use the core reader. YAML 1.2 scalars are read as before (bare `on`, `off`, `yes`, `no` stay strings). New refusals, as `ValueError`: non-string mapping keys (an unquoted YAML `1:` or `true:` key used to be accepted; quote it), duplicate keys (a JSON file or YAML used to keep the last value), YAML aliases, `.inf` and `.nan`, and integers beyond 2^53 - 1 in magnitude. A JSON number too large for a float is refused instead of becoming infinity.
- `umf_quality.yaml12` is removed.
- The Excel import's schema check is evaluated by the core's schema validator instead of this package's own reading of the schema. It refuses the same edits; its messages are the core's, for example `umf.transform.source must have required property 'kind'` instead of `umf.transform.source needs kind`.

### Append and merge loads

- `run_committed_artifacts` loads `append` and `merge` models into an existing target, on DuckDB only and in one transaction. Nothing is deleted. A new model column is added; a removed or retyped one is refused.
- Every input row needs a file hash in `meta_source_checksum`, for merge as for append; a load without it is refused. For a model that reads another model, the input rows are the rows of that model.
- `append` skips batches whose hash the target already holds. `merge` keeps one row per primary key, chosen by `orderBy`: duplicates within a batch that it does not decide fail the load, and a tie between the stored row and a new one goes to the new row. It records in `<node>__loaded` the hash of each file with a row left after the batch is reduced to one row per key, so a reloaded file that is recorded changes nothing. An unrecorded file stays out only if its `orderBy` values are the same on reload, which a column filled from `meta_load_dt` or `meta_snapshot_dt` does not ensure.
- Ingested models carry `meta_source_checksum`, `meta_source_offset`, `meta_snapshot_dt` and `meta_load_dt`; the `meta_` prefix is reserved. `provenance.read_delimited_file` reads a delimited file and fills them.

### Changed: input columns take their type from the document

- The type of a raw column no longer depends on the other rows of its batch. From a text source (every source kind except `parquet`, `delta` and `table`) every raw column is text, also for Python values, as from a file: Decimal values load exactly instead of through a float, a string key fed Decimal `5` and `5.0` is now two rows, and an expression that needs a number must cast the column itself. From a typed source a raw column has the declared type of the model column it feeds, except that a column with `castFormat` or `fallbackFormats` declares its raw value as text in that pattern on every kind of source and keeps its raw column as text. Digits beyond a decimal column's declared scale are rounded as the engine's cast rounds them; a value the cast refuses (more integer digits than the type has, text that is not a number, NaN or infinity in a decimal column, or a finite value too large for a double) fails the run and names the column, as does a raw column declared with two types. A raw input that is a text source in one document and a typed source in another is refused before anything of that run is loaded, naming the input and both documents. A Decimal in a column of a typed source that no model column declares is refused: declare it as decimal with precision and scale. A timestamp with a time zone is converted to UTC instead of following the host time zone (a change against main). Custom engines must accept the new third argument of `SqlEngine.register_rows` (the raw column types; omitting it registers every column as text), and the manifest has new `raw_types` and `document_id` keys: recompile artifacts made by an earlier version.

### Compile, quality gates and values

- Logical `nodeId` and `tableName` values are preserved in SQL and manifests. Artifact filenames keep ordinary lowercase ASCII names and encode other names using the reserved `_umf_` prefix and UTF-8 hex; compile writes nothing when an output path would leave the output directory.
- Decimal `precision` and `scale` facets must be integers with precision 1 to 38 and scale 0 to precision; anything else is refused.
- Node ids and table names must be unique across documents, ignoring case: two documents cannot share either, and one document's table name cannot be the node id of another. Filename encoding prevents quality file collisions, including `orders` and `orders.gx`. A source relation that is the node id of a model is an upstream dependency.
- Each non-source node in `manifest.json` has a new `table_name` key, and a run refuses a node without it or without its mapped quality suite. Recompile artifacts made by an earlier version.
- `migrate-tablespec` keeps a column's `source_column` when it is the column's only transform setting.
- The raw-stage column check of an ingested model looks for a renamed column's `sourceColumn`, with its exact case. It is left out when `sourceColumn` differs from the target only by case, and for a column computed by an expression. Dots and quotes in `sourceColumn` are literal characters in the name.
- Gold output is always checked against its whole suite. Uniqueness, not-null, allowed-value and range checks now also run when the document declares a `curated` expectation, so a run that passed before can fail.
- A gold column whose derivation has only `candidates`, `joinVia` or an object-valued `expression` is refused instead of selecting a same-named column.
- A column named `string` keeps its name on DuckDB.
- `mostly` now applies in the default quality executor as it does on Spark; before, a declared `mostly` was ignored there and any unexpected value failed the check.
- Allowed values and ranges of decimal columns are compared as decimals.
- An unquoted date or date-time in a YAML document stays text, as in the YAML 1.2 core schema.

### Gold columns take their declared type

- Curated and gold projections in the SQL, dbt and LDP output cast each column to its declared type. A value that cannot be converted fails the run (on Spark this needs ANSI mode, the default since Spark 4). A fractional value in a column declared integer is converted to an integer: Spark truncates it, DuckDB rounds it.
- A date or timestamp column with `castFormat` or `fallbackFormats` is parsed with those patterns, as in ingested models: a value that matches none of them becomes NULL. These patterns are for text input: remove them from a gold column whose upstream column is already a date or timestamp.
- Not cast: a decimal without both `precision` and `scale`, a `time` column, and a field without `scalarType`.

### Dependencies by module id

- A dependency resolves by node id, then table name, then module id, so `{"module": "<module id>"}` works when the module id differs from its `output.tableName`. A module id shared by several documents is refused with the candidate tables. `baseTable` and `joins[].table` stay table names.
- The committed run evaluates the suite of every document, including those with a custom `nodeId`. It creates no table-name view where another node has that name.

### Quality checks on dates and timestamps

- Range and allowed-value checks compare native date and timestamp cells with the suite's string literals as dates and timestamps. A value without a time zone counts as UTC. A literal that cannot be parsed matches no cell. Suites keep their string literals.

### Merge ingestion: ordering and key checks

- `orderBy` entries may be `{column, direction, nulls}` (default `desc`, `nulls: last`); the winner per key is the first row under the equivalent SQL `ORDER BY`. A bare string still names a column. The old implicit `_load_ts` default is gone: with no `orderBy`, any key with several rows in a batch fails the run.
- Merge requires a declared primary key (compile error otherwise). A NULL or empty key after casting, a failed cast on a key column, or duplicates that the ordering does not decide fail the run and replace nothing. The emitted SQL raises with `raise_error`, which is Spark SQL; the DuckDB runtime maps it to `error`.
- `compile` takes a choice of outputs (`--outputs`, `outputs=`; default `sql`, `dbt`, `quality` and `ldp`). `ldp` is refused for tables with ingestion mode `merge`: choose the outputs without it.
- Upstream schema change needed: see `docs/upstream/transform-order-by.md`.

### Survivorship and merge settings that are not compiled

- Compile now refuses, naming the table, the field and the value: a whole-record `survivorship.strategy` other than `coalesce` and `first_non_null`, whole-record `survivorship.partitionBy`, `orderBy` and `priorityOrder`, any whole-record survivorship on an ingested table, any column-level `derivation.survivorship`, `ingestion.mode` on a gold or intermediate table without a `source` mapping, `ingestion.keyFields` that are not the field ids of the primary key, and `ingestion.exclusionRules` and `ingestion.postUpsertRules`. A field that is present but empty is refused too. These were accepted and ignored before.

### Fixed

- An ingested model with a custom `nodeId` runs again when its `output.tableName` needs quoting, differs only by case from its `nodeId` or source relation, or is also the name of a raw input. The run creates no view for a `tableName` that contains a dot. With `SparkSqlEngine` writing tables, the catalog must accept the name: Delta, for example, refuses a hyphen. On one kept DuckDB database, a run still fails when it passes raw rows under a `tableName` that an earlier run made a view, and when a new `DuckDbEngine` gets no raw rows under a `tableName` for which an earlier engine left a table.

### Excel review

`export-excel` writes a workbook that keeps the whole document (review format 4), and `import-excel` applies only the cells and rows that changed. Workbooks written by 0.1.0a1 still import as before.

Limits, and what the previous workbook allowed that this one does not:

- The primary key is edited only on `Review Overview`; the `Columns` sheet has no primary-key column.
- A column, module or record cannot be renamed, or a column removed, while its old name or id is used anywhere else in the document, including a same-named column of another table and words in free text. Change that use in the same pass, or make the change in the document.
- Values cannot be swapped within one column in one pass: make the swap in two passes.
