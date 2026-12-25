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

Scope: the whole workspace at `main` `203e2ec`. Desired state: [PRD](../01-frame/prd.md),
[architecture](../02-design/architecture.md), [ADR-001](../02-design/adr/ADR-001-spec-in-umf-runtime-workspace.md),
[implementation plan](../04-build/implementation-plan.md), [orderBy proposal](../../upstream/transform-order-by.md),
and the package READMEs. Implementation: both packages, `tests/`, CI, open pull requests and branches.

## Summary

1. CI is green: ruff, the comment gate, the version check and the full suite pass on Python 3.11 and 3.12, and the daily Apache Spark job has passed every day from 12-16 to 12-24.
2. The schema pin is broken: tag `umf-v0.10.18` no longer exists upstream. Six documents link to it. The transform schema shipped in the package differs from the released schema at `umf-v0.10.22` to `umf-v0.10.24`.
3. The code is ahead of the documents. Merge and append loads, the hash ledger, provenance columns, engine transactions and seven runtime modules appear in none of the PRD, the architecture or the package README.
4. Behaviour is specified but untested in several places: two expectation types and the `curated` and `any` stages in the pure-Python executor, deduplication and ordering of baseline suites, the layered import boundaries beyond `ir` and `schema_facts`, the forms of `orderBy` entries, and the full compile layout.
5. Stack drift: UMF now ships a native `umf-core` wheel (0.10.24), but this workspace still parses and validates documents itself. Whether to consume that wheel is the main decision for the owner.

## Findings

Classification follows HELIX align: INCOMPLETE (spec ahead of code), UNDERSPECIFIED (code ahead of spec), UNTESTED (specified, no test), DIVERGENT, STALE_PLAN, BLOCKED.

### Broken or stale

- **F1 STALE — dead schema pin.** `umf-v0.10.18` returns 404 from `DocumentDrivenDX/umf`. The tags that exist jump from `umf-v0.10.14` to `umf-v0.10.22`. The tag is referenced in `README.md`, `tests/schemas/README.md`, `packages/umf-transform/README.md`, `docs/helix/04-build/implementation-plan.md` and `docs/upstream/transform-order-by.md`. `packages/umf-transform/src/umf_transform/transform.schema.json` (SHA-256 `820ef355…`) matches no existing tag. Released `umf-v0.10.22` through `umf-v0.10.24` share SHA-256 `2fdda0d8…`, which adds module-level survivorship, `role` and `layer` and an `anyOf` stage requirement.
- **F1b STALE — renumbered contract.** At `umf-v0.10.24`, the transform contract is CONTRACT-086. CONTRACT-084 is now `json-values-and-sets`, but `architecture.md` still names CONTRACT-084 for transform.
- **F2 STALE — test docstring points at the wrong schema location.** `tests/test_released_transform_schema.py` says the pinned schema lives at `tests/schemas/transform.schema.json`, but it is read from the package copy. The plan's slice 2 also names the test path.
- **F3 STALE — `ADR-012` labels remain.** `packages/umf-transform/src/umf_transform/backbone.py:4` and `tests/test_backbone_duckdb.py:4` cite an ADR that does not exist. The plan says this label was removed.
- **F4 STALE_PLAN — implementation plan.** It quotes test counts and timings that are now wrong (139, 137 and 145 tests; main now collects 487). It has no slice for the merge-ordering, provenance, merge/append and ledger work (PRs #12 to #14). It says the second Excel review "awaits re-review", which nothing records.
- **F5 DIVERGENT — PRD and architecture wording.** PRD G-4 omits `ldp/` from the committed artifacts, which FR-6 includes. FR-6 and architecture step 1 give `compile_documents(documents, output_dir)` without `project_name`. The architecture describes date casts as `COALESCE(TRY_CAST(...))`, but the emitters now use `TRY_TO_TIMESTAMP` for each format.
- **F6 hygiene — branches.** `easel/provenance-columns` and `fix/yaml12-loader` are not merged, but their work is on `main`. They are not this session's branches, so they are left alone.
- **F7 hygiene — action pins.** Workflow actions are pinned by tag, and `pypa/gh-action-pypi-publish` by a branch ref, not by SHA.

### Specs behind code (UNDERSPECIFIED)

- **F8** — The architecture, PRD and package README omit `incremental.py` (`load_batch`, `LoadPlan`, `GateRefusedError`, the hash ledger), `provenance.py` (`with_provenance`, `PROVENANCE_COLUMNS`) and `sql_runtime.TransactionalEngine` / `require_transactions`. Recent merges added these.
- **F9** — The architecture names only `ir`, `schema_facts`, the adapter, the emitters, `compile`, `backbone` and the Excel review. `ingestion`, `sql_runtime`, `bootstrap`, `legacy_tablespec`, `sample_data`, `conformance`, `incremental` and `provenance` have no layer or boundary rule. The diagram omits them, and also omits `spark_executor`, `spark_profiler` and `gx_suite` in umf-quality.
- **F10** — The package README's "What it does" table describes `run_committed_artifacts` input as raw rows. It does not mention merge or append loads. Several exported names have no row (`DuckDbEngine`, `SqlEngine`, `adapt_sql_for_duckdb`, `split_sql_statements`, the `schema_facts` helpers).
- **F11** — The umf-quality README has three bullets. It does not document the Spark executor and profiler, the GX import and export, `profile_to_expectations`, YAML 1.2 loading, the `[spark]` extra or the dependency footprint.
- **F12** — A `context` equal to a stage name also selects the stage of the not-null expectation (`canonical.py:251`). `is_field_nullable` applies `bool()` to map values, so the string `"false"` counts as true. Neither behaviour is specified.
- **F13** — The architecture section is called "Connect-Safe Quality Router", but there is no router. `QualityExecutor` is a protocol, and `SparkNativeQualityExecutor` ships in the package rather than being supplied by the host.

### Specified but untested

- **F14** — In the pure-Python executor, `expect_column_to_exist` has no failing case and `expect_table_row_count_to_be_between` is tested only on Spark. The strict bounds and incomparable values of the between check have no tests.
- **F15** — The `curated` stage and `evaluate(stage=any)` have no tests. Neither does exclusion between stages.
- **F16** — FR-2 is tested through `is_field_nullable` only, never through `generate_baseline_suite(context=...)`.
- **F17** — FR-1's deduplication and canonical ordering of baseline suites have no tests.
- **F18** — `profile_rows` has no tests for the five-sample cap, unhashable values, incomparable min and max, empty input or column order.
- **F19** — Nothing asserts that `import umf_quality` works without pyspark, although G-1 and the non-goals require it.
- **F20** — The import boundary test covers only `ir` and `schema_facts`. Nothing checks the runtime modules (`incremental`, `provenance`, `ingestion`, `conformance`, `bootstrap`).
- **F21** — Several `orderBy` forms the proposal says are accepted have no tests: a bare string, a single object, trimmed names, and case-insensitive `direction` and `nulls`.
- **F22** — No test asserts the full compile layout from the architecture (`dbt/models/sources.yml`, every `quality/*.gx.json`, `ldp/sql/*`) or the manifest key order.

### Stack drift

- **F23** — `DocumentDrivenDX/umf` now ships a Rust core with a native Python wheel (`umf-core` 0.10.24 on PyPI: validation and adapter operations, needing no Cargo or Node). This workspace keeps its own YAML 1.2 loader, canonical parsing and validation, against the stack rule of one shared core per language and no parallel code base. ADR-001 predates the wheel.
- **F24** — The proposed `orderBy` object form has not landed upstream. `umf-v0.10.24` still types `source.orderBy` as strings, and the runtime accepts more than the released contract.
- **F25** — Execution (`backbone`, `incremental`, `conformance`) lives in this library. The stack rule says execution belongs to the host. This workspace is the host-side runtime under ADR-001, so the rule holds as long as no UMF core API depends on it. Recorded, no action.

### Simplification (advisory)

- The schema copy and its documented test location (F2) disagree. One location, the package copy, is enough.
- The implementation plan repeats per-run timings that CI already records. Dropping them removes a recurring source of staleness.

## Work queue

In flight elsewhere: draft PR #15 (date checks, gold column types, module-id dependencies) touches `adapter.py`, `emitters/sql.py`, `evaluator.py`, `architecture.md`, the package README, the CHANGELOG, `tests/test_quality.py`, `tests/test_compile_e2e.py`, `tests/test_ldp_emitter.py` and `tests/test_backbone_duckdb.py`. Another workspace is investigating read sets on `easel/investigate-lowerreadset-weft-a3c` and has no commits yet. The slices below avoid those files until #15 merges.

| # | Slice | Closes | Proof | Size | Model | Depends on | Files | Ready |
|---|---|---|---|---|---|---|---|---|
| 1a | Replace the dead `umf-v0.10.18` links and the CONTRACT-084 reference, and state the schema's provenance honestly; the shipped schema is unchanged | F1, F1b, F2 | `test_released_transform_schema.py`; link check | S | Opus | — | `tests/schemas/README.md`, `tests/test_released_transform_schema.py`, `README.md`, package README, `docs/upstream/transform-order-by.md`, `implementation-plan.md`, `architecture.md` | built: #21 |
| 1b | Repin the shipped schema to `umf-v0.10.24` and carry its new module settings (`role`, `layer`, `tableName`, `source.mode`, survivorship) through the Excel review. A module needs `stage`, `role` or `layer`, not `stage` alone | F1 | The 17 `test_excel_fidelity.py` cases that fail against the new schema pass; full suite | M | Opus | 1a, #15 merged | `transform.schema.json`, `excel_*.py`, `tests/test_excel_fidelity.py`, `tests/schemas/README.md` | after #15 |
| 2 | Per-expectation, stage and profile tests for the pure-Python executor, plus baseline deduplication, ordering and arbitrary-context suites | F14, F15, F16, F17, F18 | New `tests/test_quality_executor.py`; each case fails if the behaviour is removed | S | Sonnet | — | `tests/test_quality_executor.py` | built: #17 |
| 3 | Layered import-boundary test: core imports no emitters or dbt; runtime modules import no adapter, emitters or compile; `umf_quality` imports without pyspark | F19, F20 | New `tests/test_import_boundaries.py` (AST walk and an isolated subprocess) | S | Sonnet | — | `tests/test_import_boundaries.py` | built: #18 |
| 4 | Tests for `orderBy` normalization: bare string, single object, trimming, case-insensitive direction and nulls | F21 | Added cases in `tests/test_merge_ordering.py` | S | Sonnet | — | `tests/test_merge_ordering.py` | built: #19 |
| 5 | Compile layout test: exact manifest key set and sorted order against the architecture list | F22 | New `tests/test_compile_layout.py` | S | Sonnet | — | `tests/test_compile_layout.py` | **now** |
| 6 | Refresh the PRD and plan: G-4 `ldp/`, the `compile_documents` signature, the cast wording, the stale counts, slices 5 and 6 for PRs #12 to #14, and the `ADR-012` labels | F3, F4, F5 | Docs grep; full suite | S | Sonnet | after 1 (both edit the plan) | `docs/helix/01-frame/prd.md`, `docs/helix/04-build/implementation-plan.md`, `backbone.py` docstring, `tests/test_backbone_duckdb.py` docstring | after #21 |
| 7 | Architecture and README sections for incremental load, provenance, transactions and the runtime-module layers; regenerate the diagram with `@documentdrivendx/umf-visual` | F8, F9, F10, F13 | Docs grep; a test that every `umf_transform` module is named in the architecture | M | Opus | #15 merged, 3 | `docs/helix/02-design/architecture.md`, `packages/umf-transform/README.md`, `docs/helix/visuals/src/*`, generated `ecosystem.svg` and `architecture.html` | after #15 |
| 8 | umf-quality README: public surface, the `[spark]` extra, footprint, YAML 1.2 | F11 | Docs review | S | Sonnet | — | `packages/umf-quality/README.md` | now (queued behind the first five) |
| 9 | Pin workflow actions by SHA | F7 | CI green; `release.yml` dry run | S | Sonnet | — | `.github/workflows/*.yml` | now (queued) |
| 10 | Specify, or remove, the stage-from-context coupling and string truthiness in nullability maps | F12 | Tests for the decided behaviour | S | Opus | Q3 | `canonical.py`, the quality tests, the README | blocked on Q3 |
| 11 | Adopt `umf-core` for document loading and validation; retire `yaml12.py` and the duplicate parsing; supersede ADR-001 in part | F23 | Full suite on the wheel; a smoke install without Rust | L | Opus | Q1 | `canonical.py`, `yaml12.py`, `adapter.py`, `excel_schema.py`, both `pyproject.toml`, a new ADR | blocked on Q1 |
| 12 | Send the `orderBy` proposal upstream | F24 | Upstream schema accepts the object form; repin | S | Sonnet | Q2 | upstream `spec/extensions/transform/schema.json` | blocked on Q2 |

## Questions for the owner

1. **Q1 — Should this workspace consume the native `umf-core` wheel for document loading and validation instead of its own Python parsing?** The stack rule is one shared core per language with no parallel code base, and `umf-core` 0.10.24 now exists. Recommendation: yes. Record it as an ADR that supersedes ADR-001's "no upstream dependency" consequence, then do slice 11 after slices 1 to 7 land.
2. **Q2 — May the `orderBy` proposal in `docs/upstream/transform-order-by.md` be opened as a change against `DocumentDrivenDX/umf`?** Recommendation: yes. Until it lands, the runtime accepts input the released schema refuses.
3. **Q3 — Should a `context` value equal to a stage name keep selecting the not-null expectation's stage, and should nullability-map values be required to be booleans?** Recommendation: no to the first; decouple context from stage, keep `ingested`, and refuse non-boolean map values. This changes public behaviour, so it is held for a decision.
4. **Q4 — May `easel/provenance-columns` and `fix/yaml12-loader`, which are unmerged but superseded, be deleted?** Recommendation: yes, by their owning sessions.
