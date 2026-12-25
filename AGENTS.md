# Working in umf-transform

`umf-transform` is a cleanroom `uv` workspace shipping two paired Python 3.11+ packages at one shared version (`0.1.0a1`):

- `packages/umf-quality` (`umf-quality`, import `umf_quality`): declarative baseline generation, staged expectation evaluation, and Connect-safe / pure-Python profiling.
- `packages/umf-transform` (`umf-transform`, import `umf_transform`): target-agnostic pipeline IR, canonical UMF 0.10.0 adapter, sibling SQL and dbt emitters, and deterministic compile orchestrator.

## Comment and suppression contract

- Comments are only for URL-backed external quirks, Rust `// SAFETY:`, and `@covers`, ADR, CONTRACT, or TD references where non-obvious.
- Public API docs are allowed for externally consumed libraries, alongside license headers and build directives.
- Every suppression carries a reason.
- No history, bead IDs, review findings, dividers, commented-out code, or unlinked TODOs.

## Commands

- Setup: `uv sync --all-packages`
- Version check: `uv run python scripts/check_versions.py`
- Lint & format: `uv run ruff check . && uv run ruff format --check .`
- Tests: `uv run pytest -q`

## Pull request CI

- Every pull request job finishes in about 90 seconds, so draft and ready pull requests get the same checks. Marking a draft ready starts no new run.
- A job that takes more than about 3 minutes must be skipped on drafts, with `ready_for_review` added to the `pull_request` types.
- A new push cancels the older run of the same pull request. Runs for `main`, schedules and manual dispatch are never cancelled by a newer run.

## Architecture & Boundaries

- **Spec-in-UMF**: Declarative JSON Schemas for `umf.transform` (`0.2.0`) and `umf.quality` (`0.1.0`) live upstream in `DocumentDrivenDX/umf` (`spec/extensions/transform/` and `spec/extensions/quality/`). Operational table lifecycles (`umf.tables`, `CONTRACT-081`) stay in `DocumentDrivenDX/umf`.
- **One-way encapsulation**: `umf_transform.ir` and `umf_transform.schema_facts` are strictly target-agnostic core modules. They MUST NEVER import `umf_transform.emitters` or any `dbt` package. Emitters depend inward on core, never the reverse.
- **Cleanroom MIT OR Apache-2.0**: Copyright 2026 Synaptiq. Keep all examples, fixtures, and tests strictly domain-independent using fabricated commerce/logistics models (`customers`, `orders`, `line_items`). Never include person names, credentials, or domain-restricted terminology.
- **No committed build outputs**: Do not commit run outputs, receipts, compiled artifacts, or wheels.
