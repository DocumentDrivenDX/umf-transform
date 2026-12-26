---
ddx:
  id: ADR-001
  type: adr
  activity: design
  status: accepted
  authoring:
    home: repo
  links:
    - id: umf-transform.architecture
      kind: governs
---

# ADR-001: Spec-in-UMF with One Multi-Package Runtime Workspace

## Status

Accepted.

## Context

Three packaging topologies were evaluated for `umf.transform` and `umf.quality`:

1. **Option 1 — All-in-`umf`**: Place both the extension JSON Schemas and the Python pipeline/quality runtimes inside `DocumentDrivenDX/umf`.
2. **Option 2 — Three-repo split**: Maintain `umf` for schemas, a dedicated `umf-quality` repository, and a separate `umf-transform` repository.
3. **Option 3 — Spec-in-UMF + one multi-package runtime workspace**: Keep declarative extension JSON Schemas (`umf.transform`, `umf.quality`) and `umf.tables` (`CONTRACT-081`) in `DocumentDrivenDX/umf`, while shipping two paired Python packages (`umf-quality` and `umf-transform`) from one `uv` workspace repository (`DocumentDrivenDX/umf-transform`) at a single synchronized version.

## Decision

Adopt **Option 3 (Spec-in-UMF + One Multi-Package Runtime Workspace)**.

## Consequences

### Positive

- **Single authoritative schema home**: `DocumentDrivenDX/umf` continues to govern all UMF 0.10.0 extension vocabularies (`umf.tables`, `umf.transform`, `umf.quality`) without splitting specification governance across repositories.
- **Minimal dependency footprint for quality consumers**: `batten`, `ashlar`, and `ux-builder-studio` can depend solely on `umf-quality` (Python plus the native `umf-core` wheel, which brings `pydantic`) without pulling in SQL/dbt pipeline compilers.
- **Coordinated versioning and atomic changes**: `umf-quality` and `umf-transform` evolve together in one `uv` workspace (`scripts/check_versions.py` enforces identical versions) so cross-package contract changes land atomically in one PR and CI run.
- **Cleanroom IP boundary**: Separating the runtime workspace from legacy `tablespec` guarantees `MIT OR Apache-2.0` licensing, zero domain-specific assumptions, and strict core/emitter encapsulation.

### Trade-offs

- Cross-repository schema updates require updating `DocumentDrivenDX/umf` first and syncing fixtures/adapters here.
- Both wheels share one release cadence and version tag (`vX.Y.Z`) even when only one package changes.
