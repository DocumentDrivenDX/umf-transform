# Architecture Visuals

Platform architecture diagrams authored as canonical **`umf.visual` `1.5.0`** (`flow/architecture`) documents and rendered with **`@documentdrivendx/umf-visual` `0.9.0`**:

- `src/ecosystem.umf.visual.json` — Platform ecosystem view (user entrypoints, UX Builder Studio → Published Business Apps → Batten, Lintel dynamic GraphQL/REST APIs, Tether agent harness, Arras, `umf-transform`/`umf-quality`, `umf-access`/`umf-codegen`, Weft, Truss, Ashlar, data planes, and the shared UMF foundation).
- `src/studio-internals.umf.visual.json` — Drill-down view of UX Builder Studio runtime internals.
- `ecosystem.svg` — Deterministic static SVG (`renderArchitectureSvg(..., { width: 1360, compact: true, staticColors: true, edgeLabels: 'always', showTitle: true })`) for GitHub Markdown embedding.
- `architecture.html` — Self-contained interactive HTML explorer (`renderArchitectureHtml([ecosystem, studioInternals], { mode: 'standalone', width: 1360, compact: true, edgeLabels: 'always' })`) with view switching, drill-down, invariant pills, flow walkthroughs, and side inspector.

Edit the `src/*.umf.visual.json` files and re-render with `@documentdrivendx/umf-visual` rather than hand-editing the generated SVG or HTML.
