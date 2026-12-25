# Changelog

## Unreleased

### Compile, quality gates and exact values

- A document is refused when its `nodeId` or `tableName` is `.`, `..` or contains a path separator, and compile writes nothing when an output path would leave the output directory.
- Decimal `precision` and `scale` facets must be integers with precision 1 to 38 and scale 0 to precision; anything else is refused.
- Two documents that share a node id or a table name, ignoring case, are refused. So are table names whose quality files collide, such as `orders` and `orders.gx`, and an ingested source relation that is the node id of a model. A gold or intermediate document may name a model there, by node id or table name; it is then an upstream dependency.
- A gold or intermediate document without `baseTable` selects from its source relation, unless it lists another model that it does not join; it then selects from the first such model. Base tables, dependencies, joins and source relations find another model without regard to case.
- Each non-source node in `manifest.json` has a new `table_name` key, and a run refuses a node without it or without its `quality/<table_name>.json` suite. Recompile artifacts made by an earlier version.
- `migrate-tablespec` keeps a column's `source_column` when it is the column's only transform setting.
- The raw-stage column check of an ingested model looks for a column's `sourceColumn`, and is left out for a column computed by an expression.
- Gold output is always checked against its whole suite. Uniqueness, not-null, allowed-value and range checks now also run when the document declares a `curated` expectation, so a run that passed before can fail.
- A gold column whose derivation has only `candidates`, `joinVia` or an object-valued `expression` is refused instead of selecting a same-named column.
- A column named `string` keeps its name on DuckDB.
- `Decimal` input rows load into DuckDB as an exact `DECIMAL`, or as text when they need more than 38 digits, instead of `DOUBLE`. The precision and scale follow the values of each batch, so in a merge or append model give an expression over `Decimal` input a fixed type, for example `CAST(net * 2 AS DECIMAL(18, 2))`; without it a later batch can be refused for a changed column type. Declare a column that holds such input as `decimal`, above all a merge key: in a `string` column the text follows the scale of the batch, so the same key can arrive as `5` and later as `5.0` and be stored twice.
- `mostly` now applies in the default quality executor as it does on Spark; before, a declared `mostly` was ignored there and any unexpected value failed the check.
- Allowed values and ranges of decimal, date and timestamp columns are compared in the column's type. A timestamp without a zone is read as UTC.
- An unquoted date or date-time in a YAML document stays text, as in the YAML 1.2 core schema.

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
