# SKETCH-IMPLEMENT-005 evidence

Phase 5 adds the immersive Studio **shell** to Command Deck. These screenshots were captured in an offline Chromium container at 1440×900, 820×1100, and 390×844 from a read-only fixture representing a running Sketch task. They are UI evidence, not production screenshots or generated website previews.

- `sketch-studio-desktop.png`
- `sketch-studio-tablet.png`
- `sketch-studio-mobile.png`

The browser test verifies entry intents, Max draft and focus return, one visible modal, Escape handling, read-only snapshot restoration, refresh, access loss, tenant switching, responsive fit and reduced motion. The server route performs tenant, site, objective, revision and artifact checks before returning a snapshot and durable task status. It exposes no action or provider call.

The existing Command Deck objective list does not yet expose the Sketch site binding needed to render a specific objective card launcher. Launching from Max requires an explicit `sketchStudio` binding in Max's open context; objective and artifact presenters can issue `pulseforge:sketch-studio-open` with an authorized `StudioOpenIntentV1`. The Command Deck query parameters `sketchSite`, `sketchObjective` and optional `sketchRevision` support a deep link; the server reauthorizes all identifiers.

No production database, flags, provider, website or deployment was touched. The Phase 2 schema must be present in the eventual target environment before the read-only route can return site state. Publication, live preview, revision comparison and executable collaboration remain outside this phase.
