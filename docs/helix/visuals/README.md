# Architecture Visuals

Platform architecture diagrams authored as canonical **`umf.visual` `1.5.0`** (`flow/architecture`) documents and rendered with **`@documentdrivendx/umf-visual` `0.9.0`**:

- `src/ecosystem.umf.visual.json` — Platform ecosystem view (user entrypoints, UX Builder Studio → Published Business Apps → Batten, Lintel dynamic GraphQL/REST APIs, Tether agent harness, Arras, `umf-transform`/`umf-quality`, `umf-access`/`umf-codegen`, Weft, Truss, Ashlar, data planes, and the shared UMF foundation).
- `src/studio-internals.umf.visual.json` — Drill-down view of UX Builder Studio runtime internals.
- `ecosystem.svg` — Deterministic static SVG (`renderArchitectureSvg(..., { width: 1360, compact: true, staticColors: true, edgeLabels: 'always', showTitle: true })`) for GitHub Markdown embedding.
- `architecture.html` — Self-contained interactive HTML explorer (`renderArchitectureHtml([ecosystem, studioInternals], { mode: 'standalone', width: 1360, compact: true, edgeLabels: 'always' })`) with view switching, drill-down, invariant pills, flow walkthroughs, and side inspector.

## Canonical Published Home & Rebuild Workflow

The canonical live copy is published on the DocumentDrivenDX microsite:

- **Interactive page:** https://documentdrivendx.github.io/architecture.html
- **Full-screen explorer:** https://documentdrivendx.github.io/architecture/explorer.html
- **Static SVG:** https://documentdrivendx.github.io/architecture/ecosystem.svg
- **Source & renderer repo:** [`DocumentDrivenDX/DocumentDrivenDX.github.io`](https://github.com/DocumentDrivenDX/DocumentDrivenDX.github.io)

To update the diagram, edit the canonical `architecture/src/*.umf.visual.json` specs in `DocumentDrivenDX/DocumentDrivenDX.github.io`, re-render and verify with:

```bash
bun install
bun run render:architecture
bun run check:architecture
```

Then copy the updated `architecture/src/*.umf.visual.json`, `architecture/ecosystem.svg`, and `architecture/explorer.html` (as `architecture.html`) into `docs/helix/visuals/` here if you want the repository mirror updated. Do not hand-edit the generated SVG or HTML files.
