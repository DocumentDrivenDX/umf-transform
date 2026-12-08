# umf-transform

Target-agnostic medallion pipeline IR, canonical **UMF 0.10.0** adapter, sibling SQL and dbt emitters, and deterministic committed-artifact compile orchestrator.

## Architecture

- `umf_transform.ir`: Target-agnostic dependency graph (`LogicalPlan`, `PlanNode`, `LogicalEdge`, `topological_order()`, `fanout()`, `detect_cycle()`).
- `umf_transform.schema_facts`: Engine-agnostic `ColumnTest` and `ColumnContract` derivation with zero emitter imports.
- `umf_transform.adapter`: Parses canonical UMF 0.10.0 documents (`extensions["umf.transform"]` and `extensions["umf.quality"]`) into typed pipeline specs and validated `LogicalPlan` graphs.
- `umf_transform.emitters`: Sibling `sql` and `dbt` emitters sharing projection/cast semantics while keeping core completely encapsulated.
- `umf_transform.compile`: Deterministic `compile_documents()` orchestrator emitting `sql/`, `dbt/`, `quality/`, and SHA-256 `manifest.json`.
