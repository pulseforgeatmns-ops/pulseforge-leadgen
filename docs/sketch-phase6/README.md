# SKETCH-IMPLEMENT-006 evidence

Phase 6 is implemented on an isolated development branch. The screenshots were produced by `test/sketchPhase6Browser.test.js` in an offline Chromium container with deterministic, tenant-scoped fixture responses. The website images in the canvas are actual browser screenshots of fixture pages. They are not production Sketch output.

- `sketch-canvas-desktop.png` (1440×900): comparison, inspector, collaboration dock.
- `sketch-canvas-tablet.png` (820×1100): comparison and dock.
- `sketch-canvas-mobile.png` (390×844): synchronized page and viewport selection with swipe comparison.

## Integration boundaries

- Canvas metadata reads Phase 2 immutable manifests and private blobs through an injected `SketchArtifactStore`. Phase 3 render evidence is independently validated against the exact source revision, source hash and screenshot hashes. The image endpoint rechecks the exact artifact hash before serving bytes.
- A single authenticated Command Deck route family serves read-only canvas data, screenshot bytes and an event cursor. The Phase 2 snapshot save uses compare-and-set and retains the existing task ID. Presentation controls do not admit work.
- Objective launch controls appear only when a tenant-scoped objective has exactly one recorded Sketch site. Artifact controls carry exact revision and artifact IDs back through the Phase 5 authorization route.
- The Studio collaboration dock submits `StudioCollaborationTurnV1` to a provider-neutral, idempotent adapter boundary. No durable turn ledger or live Max adapter is configured in this branch. The server therefore returns an explicit blocked feedback state. Fixture tests demonstrate stable turn identity, replay, stale-baseline rejection and context binding without provider use.
- Interactive source previews remain blocked (`sketch_interactive_isolation_unapproved`). The approved source bundle format contains executable HTML; a production isolation profile that prevents all external navigation and privileged access has not been approved. Trusted Studio controls never embed this untrusted HTML. Verified screenshots remain available when an approved private artifact store is injected.
- A publication receipt alone is shown as unverified; Studio does not claim that a revision is published without governed verification.
- Comparison labels changed viewports from screenshot hashes and reports exact evaluation verdict changes when both sides have evidence. It does not claim to locate changed pixels when no localization evidence exists.

No production database, storage provider, feature flag, Max execution path, website or deployment was changed. The Phase 2 schema and an approved private blob provider remain environment dependencies. The existing P0 reliability freeze remains in force.
