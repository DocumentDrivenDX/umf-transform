# Proposed upstream change: `orderBy` entries and merge key rules

The pinned `transform.schema.json` (umf commit e76b9ee7c, hash-checked) types `source.orderBy`
as an array of strings and does not describe `ingestion.orderBy`. The released `umf-v0.10.24`
schema types both `source.orderBy` and `ingestion.orderBy` as arrays of non-empty strings. `umf-transform` already
accepts the richer form below; the schema in `DocumentDrivenDX/umf`
(`spec/extensions/transform/schema.json`) must change to describe it.

```json
"orderByEntry": {
  "oneOf": [
    { "type": "string", "minLength": 1 },
    {
      "type": "object",
      "required": ["column"],
      "properties": {
        "column": { "type": "string", "minLength": 1 },
        "direction": { "enum": ["asc", "desc"], "default": "desc" },
        "nulls": { "enum": ["first", "last"], "default": "last" }
      },
      "additionalProperties": false
    }
  ]
}
```

Use `{"type": "array", "items": {"$ref": "#/$defs/orderByEntry"}}` for both
`source.orderBy` and `ingestionSpec.orderBy`. `umf-transform` also accepts a bare string or a
single object in place of the array, trims column names, and reads `direction` and `nulls`
case-insensitively; the schema may keep to the stricter form above.

Description text for the schema:

> Within one batch, merge ingestion keeps one row per primary key: the first row under the
> equivalent SQL `ORDER BY`. `asc` keeps the smallest value, `desc` the largest. A string
> entry means the column with `desc` and `nulls: last`. `nulls` places NULLs first or last
> in the ordering, so with `asc` + `nulls: first` a NULL row wins, and with `desc` +
> `nulls: last` a NULL row wins only when every row of the key is NULL. Several entries
> break ties in order. Columns are compared after casting when they are output columns.
> If rows of one key tie on every `orderBy` value, or no `orderBy` is given and a key
> has more than one row, the run fails and changes nothing.

Also for `ingestionSpec`: `mode: merge` requires a declared primary key; after casting, a
NULL or empty key value, or a failed cast on a key column, fails the run.

In Databricks LDP the duplicate-key rule applies per micro-batch: the dataset is a streaming
table, so rows of one key arriving in different micro-batches are not compared with each other.
The dbt and DuckDB runs evaluate the whole landing relation as one batch.
