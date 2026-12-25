# Changelog

## Unreleased

### Merge ingestion: ordering and key checks

- `orderBy` entries may be `{column, direction, nulls}` (default `desc`, `nulls: last`); the winner per key is the first row under the equivalent SQL `ORDER BY`. A bare string still names a column. The old implicit `_load_ts` default is gone: with no `orderBy`, any key with several rows in a batch fails the run.
- Merge requires a declared primary key (compile error otherwise). A NULL or empty key after casting, a failed cast on a key column, or duplicates that the ordering does not decide fail the run and replace nothing. The emitted SQL raises with `raise_error`, which is Spark SQL; the DuckDB runtime maps it to `error`. In the LDP output the duplicate-key rule applies per micro-batch, since the dataset is a streaming table.
- Upstream schema change needed: see `docs/upstream/transform-order-by.md`.

### Survivorship and merge settings that are not compiled

- Compile now refuses, naming the table, the field and the value: a whole-record `survivorship.strategy` other than `coalesce` and `first_non_null`, whole-record `survivorship.partitionBy`, `orderBy` and `priorityOrder`, any whole-record survivorship on an ingested table, any column-level `derivation.survivorship`, `ingestion.mode` on a gold or intermediate table without a `source` mapping, `ingestion.keyFields` that are not the field ids of the primary key, and `ingestion.exclusionRules` and `ingestion.postUpsertRules`. A field that is present but empty is refused too. These were accepted and ignored before.

### Excel review

`export-excel` writes a workbook that keeps the whole document (review format 4), and `import-excel` applies only the cells and rows that changed. Workbooks written by 0.1.0a1 still import as before.

Limits, and what the previous workbook allowed that this one does not:

- The primary key is edited only on `Review Overview`; the `Columns` sheet has no primary-key column.
- A column, module or record cannot be renamed, or a column removed, while its old name or id is used anywhere else in the document, including a same-named column of another table and words in free text. Change that use in the same pass, or make the change in the document.
- Values cannot be swapped within one column in one pass: make the swap in two passes.
