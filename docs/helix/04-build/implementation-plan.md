---
ddx:
  id: umf-transform.implementation-plan
  type: implementation-plan
  activity: build
  authoring:
    home: repo
  links:
    - id: umf-transform.prd
      kind: governed_by
    - id: umf-transform.architecture
      kind: governed_by
---

# Implementation plan

## Scope

Close verification and documentation gaps in the [PRD](../01-frame/prd.md) and [architecture](../02-design/architecture.md). Preserve the core import boundary, paired wheels, and upstream ownership of UMF schemas.

FR-1–4 have implementation and direct tests for baseline suites, contextual nullability, staged execution and profiling, graph order and cycles, and core imports. FR-5–6 have end-to-end coverage for casts, joins, survivorship, SQL and dbt output, and repeatable artifacts. The compiler also emits LDP and GX JSON. DuckDB execution, optional Spark paths, schema bootstrap, Excel review, and TableSpec migration and sample generation extend beyond the original PRD. Excel reconstructs a subset of the input, including only selected source and ingestion settings. Formatted casts use date and timestamp patterns; the adapter extracts the pattern from a cast object and leaves options such as locale and failure policy uninterpreted.

## Upstream status

[UMF v0.10.18](https://github.com/DocumentDrivenDX/umf/releases/tag/umf-v0.10.18) keeps the core marker at `0.10.0` and quality at `0.1.0`. The transform and quality schemas are in the `umf` git tag `umf-v0.10.18`, not in any released package. Transform 0.2.0 adds typed module model and source settings and element-level `sourceColumn` and `expression`. Strict validation can now reject formerly open members with the wrong scope or shape, including lowercase join types accepted by the adapter. The runtime does not depend on an upstream UMF package or enforce the vocabulary version.

The legacy registration request is already shipped. [CONTRACT-084](https://github.com/DocumentDrivenDX/umf/blob/umf-v0.10.18/docs/helix/02-design/contracts/CONTRACT-084-transform.md) and [the schema](https://github.com/DocumentDrivenDX/umf/blob/umf-v0.10.18/spec/extensions/transform/schema.json) register optional module-level `legacyTableSpec` and exclude it from the element branch. It is a nonempty object. Its optional nonempty `domainTypes` map takes nonempty column keys to nonempty native strings, and `domainTypeDefinitions` takes nonempty type keys to definition objects. The package descriptor embeds the schema and declares transform 0.2.0. These values remain opaque metadata with no core semantic type or quality rule inferred.

## Implementation slices

| Order | Work and rationale | Size / small-model ready | Files and proof |
|---|---|---|---|
| 1 | Repair Spark conformance test input. The scheduled Spark job fails on every scheduled run today because the fake DataFrame calls `dict(row)` when installed PySpark supplies tuple-like `Row` objects; pull request checks do not run this job. | Small / yes | Done in this branch. In `tests/test_conformance.py`, the fake accepts mappings and uses `asDict(recursive=True)` for Spark rows. The conformance and Spark quality tests pass with and without PySpark. |
| 2 | Exercise the released transform contract so output declarations cannot drift from emitted payloads. | Medium / yes | Copy the core and extension schemas into this repo from `umf` git tag `umf-v0.10.18`, recording the tag and each file's SHA-256; add `jsonschema` as a test-only dependency. Add `packages/umf-transform/tests/schemas/umf.schema.json`, `packages/umf-transform/tests/schemas/transform.schema.json`, and a contract test in `tests/test_legacy_migration_and_samples.py` validating the retained-domain fixture, one wrong-scope payload, and one malformed domain map against the pinned schemas. Tests must not use the network. This slice is not built yet. |
| 3 | Reconcile the supported feature list and limits so users can choose an entry point and engine. | Small / yes | Update `docs/helix/01-frame/prd.md`, `docs/helix/02-design/architecture.md`, `README.md`, and `packages/umf-transform/README.md` after slices 1–2. Check output claims against `test_compile_e2e_emits_ldp_and_gx_suites` and `test_duckdb_end_to_end_committed_artifact_execution`. Replace the unresolved ADR-012 label with the backbone reference. |
| 4 | Define workbook fidelity so a review cannot silently discard settings users expect to keep. | Medium / no, pending product decision | If a lossless workflow is approved, change `packages/umf-transform/src/umf_transform/excel.py` and `tests/test_excel_roundtrip.py`; prove that a source with delimiter, orderBy, and location plus a curated join survives export and edited import. For the current subset, document the supported fields in slice 3. |

## Execution contract

Use local commits and a different-model review. Run slice-specific tests while editing and the full suite once at closeout. Token usage is unknown and no spending ceiling was supplied. Use fabricated commerce or logistics fixtures.

## Continuation evidence

The local alignment writes `umf.transform` 0.2.0 from bootstrap, migration, and Excel import. Existing compiler inputs declaring 0.1.0 remain usable. The package version stays 0.1.0a1. Slice 1 is done in this branch; slice 2 remains. See the [failed scheduled job](https://github.com/DocumentDrivenDX/umf-transform/actions/runs/48892852457/job/150363647277).

## Validation plan

Use the slice gates above and the existing `test_core_modules_never_import_emitters_or_dbt` boundary test. Run the workspace version, lint, format, and full-suite checks at closeout.

## Risks and rollbacks

Transform 0.2.0 types keys that were formerly open. Use a release-pinned validator to distinguish schema compatibility from permissive runtime parsing. Revert producer declaration changes as one commit if a downstream consumer requires the older vocabulary.

## Exit criteria

The scheduled test path passes locally with PySpark, representative producer output validates against the release contract, and documented behavior matches the tested capabilities. Record the workbook scope and independent review outcome.
