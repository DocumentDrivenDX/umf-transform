---
ddx:
  id: umf-transform.alignment-2026-12-24
  type: alignment-review
  activity: iterate
  authoring:
    home: repo
  links:
    - id: umf-transform.prd
      kind: reviews
    - id: umf-transform.architecture
      kind: reviews
    - id: ADR-001
      kind: reviews
    - id: umf-transform.implementation-plan
      kind: reviews
---

# Alignment review and work queue, 2026-12-24

Scope: the findings below describe the workspace at `main` `203e2ec`; the work queue's status (`State`) column is as of 2026-12-26. Desired state: [PRD](../01-frame/prd.md),
[architecture](../02-design/architecture.md), [ADR-001](../02-design/adr/ADR-001-spec-in-umf-runtime-workspace.md),
[implementation plan](../04-build/implementation-plan.md), [orderBy proposal](../../upstream/transform-order-by.md),
and the package READMEs. Implementation: both packages, `tests/`, CI, open pull requests and branches.

## Summary

1. CI is green: ruff, the comment gate, the version check and the full suite pass on Python 3.11 and 3.12, and the daily Apache Spark job passed every day from 12-16 to 12-24.
2. The schema pin's tag is gone: `umf-v0.10.18` no longer exists upstream, and five documents linked to it. The shipped schema matches upstream commit `e76b9ee7c`, so the pin can be recovered. That copy differs from the released schema at `umf-v0.10.22` to `umf-v0.10.24`.
3. The code is ahead of the documents. Merge and append loads, the hash ledger, provenance columns, engine transactions and eight modules appear in none of the PRD, the architecture or the package README.
4. Some specified behaviour has no tests, and some tested behaviour is outside the contract. The runtime accepts `orderBy` forms the released schema refuses, and `orderBy` column names reach SQL unchecked.
5. The workspace diverges from UMF ADR-010 (one Rust core, one interface per language, no semantics in a language layer, decided on 2026-12-23). It keeps its own YAML loader, document validation and TableSpec adapter, although the `umf-core` wheel provides all three.

## Findings

Classification follows HELIX align: INCOMPLETE (spec ahead of code), UNDERSPECIFIED (code ahead of spec), UNTESTED (specified, no test), DIVERGENT, STALE_PLAN, BLOCKED.

### Broken or stale

- **F1 STALE — dead schema tag.** `umf-v0.10.18` returns 404 from `DocumentDrivenDX/umf`; the remaining tags jump from `umf-v0.10.14` to `umf-v0.10.22`. Five documents referenced it: `README.md`, `tests/schemas/README.md`, `packages/umf-transform/README.md`, `docs/helix/04-build/implementation-plan.md` and `docs/upstream/transform-order-by.md`. The shipped `transform.schema.json` (SHA-256 `820ef355…`) is byte-identical to upstream commit `e76b9ee7c`, which is on upstream main and is an ancestor of `umf-v0.10.22`. Releases `umf-v0.10.22` to `umf-v0.10.24` ship SHA-256 `2fdda0d8…`. That version requires `stage`, `role` or `layer`; adds module `tableName` and `survivorship`; makes `source.mode` an enum; and types `ingestion.orderBy`.
- **F1b STALE — renumbered contract.** At `umf-v0.10.24` the transform contract is CONTRACT-086; CONTRACT-084 is now `json-values-and-sets`. CONTRACT-084 was still cited for transform in `architecture.md`, in four `ingestion.py` docstrings (lines 4, 139, 260 and 460), and in `docs/helix/visuals/src/ecosystem.umf.visual.json`. The generated `ecosystem.svg` and `architecture.html` carry it too. The visuals are mirrored from the site repository, so slice 7b takes them.
- **F2 STALE — test docstring points at the wrong schema location.** `tests/test_released_transform_schema.py` says the pinned schema lives at `tests/schemas/transform.schema.json`, but it reads the package copy. It also calls that copy "released", which it is not.
- **F3 STALE — `ADR-012` labels remain.** `packages/umf-transform/src/umf_transform/backbone.py:4` and `tests/test_backbone_duckdb.py:4` cite an ADR that does not exist.
- **F4 STALE_PLAN — implementation plan.** It quotes test counts and timings that are now wrong (139, 137 and 145 tests; main collected 487). It has no slice for the merge-ordering, provenance, merge/append and ledger work (PRs #12 to #14). Its Excel row records review history rather than current state.
- **F5 DIVERGENT — PRD and architecture wording.** PRD G-4 omits `ldp/`, which FR-6 includes. FR-6 and architecture step 1 give `compile_documents(documents, output_dir)` without `project_name`. The architecture describes date casts as `COALESCE(TRY_CAST(...))`, but the emitters use `TRY_TO_TIMESTAMP` for each format.
- **F6 hygiene — branches (closed).** `easel/provenance-columns` and `fix/yaml12-loader` were listed as unmerged at `203e2ec`, but both merged via PR #13 (`183622f`) and PR #4 (`b616fa6`), and neither branch exists on `origin`.
- **F7 hygiene — action pins.** Workflow actions are pinned by tag, and `pypa/gh-action-pypi-publish` by a branch ref, not by SHA.

### Specs behind code (UNDERSPECIFIED)

- **F8** — The architecture, PRD and package README omit `incremental.py` (`load_batch`, `LoadPlan`, `GateRefusedError`, the hash ledger), `provenance.py` (`with_provenance`, `PROVENANCE_COLUMNS`) and `sql_runtime.TransactionalEngine` / `require_transactions`.
- **F9** — The architecture names only `ir`, `schema_facts`, the adapter, the emitters, `compile`, `backbone` and the Excel review. Eight modules have no layer or boundary rule: `ingestion`, `sql_runtime`, `bootstrap`, `legacy_tablespec`, `sample_data`, `conformance`, `incremental` and `provenance`. The diagram also omits `spark_executor`, `spark_profiler` and `gx_suite` in umf-quality.
- **F10** — The package README's "What it does" table describes the `run_committed_artifacts` input as raw rows and omits merge and append loads. Several exported names have no row: `DuckDbEngine`, `SqlEngine`, `adapt_sql_for_duckdb`, `split_sql_statements` and the `schema_facts` helpers.
- **F11** — The umf-quality README has three bullets. It does not document the Spark executor and profiler, the GX import and export, `profile_to_expectations`, the `[spark]` extra or the dependency footprint.
- **F12** — A `context` equal to a stage name also selects the stage of the not-null expectation (`canonical.py:251`). `is_field_nullable` applies `bool()` to map values, so the string `"false"` counts as true. Neither behaviour is specified.
- **F13** — The architecture section is called "Connect-Safe Quality Router", but there is no router; `QualityExecutor` is a protocol. `SparkNativeQualityExecutor` ships in the package as an optional reference executor. It is host-side execution on the same grounds as F25, so it can stay. Slice 7 renames the section and states the seam.

### Divergent from the contract or the stack

- **F21 DIVERGENT** — `adapter.parse_order_by` accepts `orderBy` forms the released schema and CONTRACT-086 refuse: a bare string, a single object, padded names, and mixed-case `direction` and `nulls`. The list-of-objects form already tested on main is also outside the release. These are this repository's own dialect of UMF. Related to F24.
- **F26 DIVERGENT, defect** — `orderBy` column names reach SQL unquoted and unchecked. `["seen_at DESC"]` emits `seen_at DESC DESC NULLS LAST`, and `"seen_at; DROP"` is accepted as a column name. #29 closed this for `orderBy` as an interim by refusing names that are not plain identifiers. Element names were just as unquoted: a field named `order-id` compiled to `TRY_CAST(order-id AS BIGINT) AS order-id` and `EXPECT (order-id IS NOT NULL)`. Upstream answered that UMF admits any name that is non-empty, free of NUL and at most 63 UTF-8 bytes, and that every emitter must quote. #32 (slice 4c) quotes every emitted identifier, quotes each part of a dotted relation, keeps names out of SQL string literals, and replaces the #29 regex with the upstream rule.
- **F23 DIVERGENT from UMF ADR-010.** ADR-010, decided by the owner on 2026-12-23, requires one Rust core and one Python form, the `umf-core` PyO3 wheel, with no semantics in a language layer. `umf-core` 0.10.24 abi3 wheels are on PyPI. They provide `read_document`, `read_json_value`, `validate_document`, an extension `Registry`, and the TableSpec adapter. This workspace keeps its own YAML 1.2 loader (`umf_quality/yaml12.py`), its own validation against a vendored schema (`excel_schema.py`), and the semantics in `canonical.py` and `adapter.py`. ADR-001's "no upstream dependency" consequence predates the wheel.
- **F27 DIVERGENT — parallel TableSpec adapter.** `umf_transform/legacy_tablespec.py` duplicates upstream `crates/umf-core/src/tablespec_adapter.rs` (CONTRACT-030), which the wheel exposes as `execute_adapter("tablespec", "importTableSpec")`.
- **F24** — The proposed `orderBy` object form has not landed upstream. `umf-v0.10.24` types `source.orderBy` and `ingestion.orderBy` as arrays of non-empty strings.
- **F25** — Execution and semantics are separate questions.
  - **Execution** stays here: `backbone`, `incremental`, `conformance`, the ledger and transactions. Upstream's transform `package.json` assigns compilation and execution to umf-transform, and this workspace is the host-side runtime under ADR-001.
  - **Pure document semantics** must not stay as a parallel Python implementation: canonical parsing, `orderBy` normalisation, survivorship, nullability and baseline synthesis. Slice 7 writes this boundary into the architecture.

### Specified but untested

- **F14** — In the pure-Python executor, `expect_column_to_exist` has no failing case, and `expect_table_row_count_to_be_between` is tested only on Spark. The strict bounds and incomparable values of the between check have no tests.
- **F15** — The `curated` stage and `evaluate(stage=any)` have no tests. Neither does exclusion between stages.
- **F16** — FR-2 is tested through `is_field_nullable` and through `generate_baseline_suite` with stage-named contexts only. A context that is not a stage name is untested end to end.
- **F17** — FR-1's deduplication and canonical ordering of baseline suites have no tests.
- **F18** — `profile_rows` has no tests for the five-sample cap, unhashable values, incomparable min and max, empty input or column order.
- **F19** — Nothing asserts that `import umf_quality` works without pyspark, although G-1 and the non-goals require it.
- **F20** — The import boundary tests cover only `ir`, `schema_facts`, `backbone` and `sql_runtime`. They read only absolute module names, so they miss relative imports, and they cover no other module.
- **F22** — No test asserts the full compile layout from the architecture (`dbt/models/sources.yml`, every `quality/*.gx.json`, `ldp/sql/*`) or the manifest key order.

### Simplification (advisory)

- The schema copy and its documented test location (F2) disagree. One location, the package copy, is enough until slice 11a replaces it with the registered schema.
- The implementation plan repeats per-run timings that CI already records. Dropping them removes a recurring source of staleness.

## Work queue

PR #15 (date checks, gold column types, module-id dependencies) was open at `203e2ec` and has since merged (`78529dc`), unblocking slices 1b and 7.

| # | Slice | Closes | Proof | Size | Depends on | Files | State |
|---|---|---|---|---|---|---|---|
| 1a | Pin the schema's provenance to upstream commit `e76b9ee7c`. List its differences from the release. Replace the dead tag links and every CONTRACT-084 reference outside the visuals | F1, F1b, F2 | `test_released_transform_schema.py`; link check | S | — | `tests/schemas/README.md`, `tests/test_released_transform_schema.py`, `README.md`, package README, `docs/upstream/transform-order-by.md`, `implementation-plan.md`, `architecture.md`, `ingestion.py` docstrings | merged: #21 |
| 1b | Interim, until 11a registers the schema through `umf-core`: repin the shipped schema to `umf-v0.10.24` and carry its new module settings through the Excel review (`role`, `layer`, `tableName`, `source.mode`, survivorship) | F1 | The 17 `test_excel_fidelity.py` cases that fail against the new schema pass; full suite | M | 1a, #15 merged | `transform.schema.json`, `excel_*.py`, `tests/test_excel_fidelity.py`, `tests/schemas/README.md` | merged: #33 |
| 2 | Per-expectation, stage and profile tests for the pure-Python executor; baseline deduplication, ordering and arbitrary-context suites | F14–F18 | `tests/test_quality_executor.py` (15 of 15 mutations caught in review) | S | — | `tests/test_quality_executor.py` | merged: #17 |
| 3 | Import layering for every module, with relative imports resolved and new modules covered by default; `umf_quality` imports without pyspark; the rule written into the architecture | F19, F20 | `tests/test_import_boundaries.py`; mutations in `sql_runtime` and `legacy_tablespec` fail it | S | — | `tests/test_import_boundaries.py`, `tests/test_ir_and_facts.py`, `tests/test_backbone_duckdb.py`, `architecture.md` | merged: #18 |
| 4 | Refuse `orderBy` forms outside the released contract and narrow `parse_order_by`; drop the leniency sentence from the upstream proposal | F21 | Refusal tests at compile | S | Q2 for the list-of-objects form | `adapter.py`, `tests/test_merge_ordering.py`, `docs/upstream/transform-order-by.md` | #19 held: it pinned the lenient forms |
| 4b | Refuse `orderBy` column names that are not plain identifiers | F26 | Refusal tests for `seen_at DESC`, `;`, `)`, a leading digit, a comma, a comment; full suite | S | — | `adapter.py`, `tests/test_merge_ordering.py`, `tests/test_excel_fidelity.py` fixture | merged: #29 (interim, superseded by 4c) |
| 4c | Quote every emitted identifier per dialect (backticks for Spark, double quotes for DuckDB), quote each part of a dotted relation, keep names out of SQL string literals, and refuse only names UMF refuses (empty, NUL, more than 63 UTF-8 bytes) | F26 | `tests/test_quoted_identifiers.py` with a hyphen, a space, upper case, a reserved word, quotes, a backtick, a backslash and a newline, run on DuckDB and Sail; full suite | M | #29 | `sql_identifiers.py`, `adapter.py`, the emitters, `incremental.py`, `sql_runtime.py`, `ingestion.py`, `bootstrap.py`, `backbone.py`, `conformance.py`, tests | merged: #32 |
| 5 | Compile layout test: exact manifest key set and sorted order against the architecture | F22 | `tests/test_compile_layout.py` (7 mutations caught in review) | S | — | `tests/test_compile_layout.py` | merged: #24 |
| 6 | PRD G-4 and FR-6; architecture cast and signature wording; plan counts, rows 5 and 6, current state instead of review history; `ADR-012` labels | F3, F4, F5 | Docs grep; `tests/test_backbone_duckdb.py` | S | #21 | `prd.md`, `implementation-plan.md`, `architecture.md`, `backbone.py` and `tests/test_backbone_duckdb.py` docstrings | merged: #23 |
| 7 | Architecture and README sections for incremental load, provenance, transactions and the runtime modules. Write the execution and semantics boundary from F25. Rename the quality router section and state the `QualityExecutor` seam | F8, F9, F10, F13, F25 | Docs grep | M | #15 merged, 3 | `architecture.md`, package README | merged: #31 |
| 7b | Update the visuals in the site repository (`CONTRACT-084` → `CONTRACT-086`) and mirror them here; add a test that every `umf_transform` module is named in `architecture.md` | F1b (visuals), F9 (test) | Docs grep on `docs/helix/visuals/*`; module-list test against `architecture.md` | S | 7 | `docs/helix/visuals/*`, `tests/` | ready |
| 8 | umf-quality README: public surface, extras and limits, with interim loading and provisional nullability marked | F11 | Name check against `__all__` | S | — | `packages/umf-quality/README.md` | merged: #22 |
| 9 | Pin workflow actions by SHA | F7 | `git ls-remote` check of each pin; release dry run | S | — | `.github/workflows/*.yml` | merged: #25 (release dry run green) |
| 9b | Add `.github/dependabot.yml` for `github-actions`, weekly | F7 | Dependabot opens update PRs | S | 9 | `.github/dependabot.yml` | merged: #30 |
| 4d | LDP: a qualified external relation must not take the `LIVE.` prefix | F26 follow-up | LDP emitter test for a catalog-qualified source | S | #32 | `emitters/ldp.py`, `tests/test_ldp_emitter.py` | ready |
| 4e | dbt: split a qualified relation into `database`, `schema` and `identifier` in `sources.yml` | F26 follow-up | dbt emitter test for a dotted relation | S | #32 | `emitters/dbt.py`, its tests | ready |
| 4f | Escape a backslash in `castFormat` and `fallbackFormats` patterns inside Spark string literals | F26 follow-up | Temporal cast test with a backslash in the pattern, on DuckDB and Sail | S | #32 | `emitters/sql.py`, `tests/test_temporal_casts.py` | ready |
| 4g | Prove the quoted-identifier run on Apache Spark | F26 follow-up | The scheduled `spark-conformance` job passes `test_committed_artifacts_run_on_spark` | S | #32 | none | scheduled CI |
| 10 | Specify, or remove, the stage-from-context coupling and string truthiness in nullability maps; record the decision upstream as a quality-extension rule so a later core implementation agrees | F12 | Tests for the decided behaviour | S | Q3 | `canonical.py`, the quality tests, the README | non-boolean half merged: #39; stage half decided: #51; upstream rule still to record |
| 11a | Under ADR-010: replace `yaml12.py` with `umf-core` `read_document` / `read_json_value(format="yaml")`, and validation with `validate_document` plus a `Registry` / `Extension` for the transform and quality schemas. Replace `legacy_tablespec.py` with `execute_adapter("tablespec", "importTableSpec")` | F23, F27 | Full suite on the wheel; smoke install without Rust; the TableSpec fixtures give the same documents | M–L | — | `yaml12.py`, `canonical.py` loading, `excel_schema.py`, `legacy_tablespec.py`, both `pyproject.toml` | ready |
| 11b | Move the transform and quality semantics in `canonical.py` and `adapter.py` into upstream pure functions and call them through the wheel | F23, F25 | Upstream functions exist; full suite | L | Q1, upstream functions | `canonical.py`, `adapter.py`, `baseline.py` | blocked on Q1 |
| 12 | Send the `orderBy` proposal upstream | F24 | Upstream schema accepts the object form; repin | S | Q2 | upstream `spec/extensions/transform/schema.json` | blocked on Q2 |

## Questions for the owner

1. **Q1 — Where do the pure transform and quality semantics live: canonical parsing, `orderBy` normalisation, survivorship, nullability and baseline synthesis?** ADR-010 already settles that loading, validation and TableSpec import come from `umf-core` (slice 11a). The wheel ships no transform or quality semantics yet. Recommendation: as upstream pure functions in the Rust core, called here through the wheel (slice 11b). Record this in an ADR that supersedes ADR-001's "no upstream dependency" consequence.
2. **Q2 — May the `orderBy` proposal in `docs/upstream/transform-order-by.md` be opened as a change against `DocumentDrivenDX/umf`?** Recommendation: yes. Until it lands, slice 4 refuses the forms the release does not describe.
3. **Q3 — Should a `context` equal to a stage name keep selecting the not-null expectation's stage, and should nullability-map values be required to be booleans?** Recommendation: no to the first; decouple context from stage and keep `ingested`. Yes to the second: refuse non-boolean values. Record the rule upstream in the quality extension. This changes public behaviour, so it is held for a decision.
   **Decided (owner, item 136), second half:** a nullability-map value that is not a boolean is refused with an error naming the field and context.
   **Decided (owner, 29 December, item 136), first half, a context named after a stage:** "No: always the ingested stage unless set explicitly". A context never selects a stage; the not-null expectation stays in `ingested`, and another stage is set with an explicit `stage`. Recording the rule upstream is still open.
4. **Q4 — Closed: `easel/provenance-columns` and `fix/yaml12-loader` deletion.** Both branches merged via PR #13 (`183622f`) and PR #4 (`b616fa6`), and neither branch exists on `origin`; no action needed.
