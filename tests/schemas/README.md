Source: DocumentDrivenDX/umf repository. The copy was taken from tag umf-v0.10.18, which
upstream has since removed; it is byte-identical to the file at commit e76b9ee7c897be7b16295453486a6e56066e1f67, which is on
upstream main and is an ancestor of umf-v0.10.22.
Commit: e76b9ee7c897be7b16295453486a6e56066e1f67
Path: spec/extensions/transform/schema.json
SHA-256: 820ef3558b912682c024d9d1df91c54de74204879cbd704b54b161468715849c

This copy is not the released schema. Releases umf-v0.10.22 to umf-v0.10.24 ship
SHA-256 2fdda0d852ad099209ba1985da10ad882d1f6785725536030cc217ad26a48d40, which differs as follows:

- a module payload needs `stage`, `role` or `layer` instead of `stage` alone, and all three take
  the stage names raw, ingested, curated and gold;
- module-level `tableName` and `survivorship` (`strategy`, `partitionBy`, `orderBy`, `rules`);
- `role`, `layer`, `tableName` and `survivorship` are refused on an element payload;
- `source.mode` is one of snapshot, incremental or merge;
- `ingestion.orderBy` is an array of non-empty strings.
The copy ships inside the package, at
`packages/umf-transform/src/umf_transform/transform.schema.json`, because the Excel
import checks edited documents against it.
