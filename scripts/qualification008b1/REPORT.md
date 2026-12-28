# 008B.1 · Spatial visibility and navigation integrity

**Both presentation blockers pass isolated operator acceptance.** The corrected product rendered the intended records on all six journeys. No unlock diagnostic ran on the corrected product. This is evidence for proceeding to a separately scoped 008C. No 008C work was performed.

[Visual comparison](WALKTHROUGH.md) · [Reproduction](README.md) · [Six journeys](evidence/matrix.json) · [Measurements and negative controls](evidence/visibility.json) · [Attempt ledger](evidence/attempts.json) · [353-case inventory](evidence/regression.json) · [SQL observations](evidence/regression-sql.tsv) · [Changed files](FILES.txt)

## Controls and decisions

|Question|New frozen 008A control|Corrected product|Verdict|
|---|---|---|---|
|B-01 · conversational prospect|0/3 exposed, all three acknowledged|6/6 Robin Pine with state and provenance|PASS|
|B-01 · linked company|0/3 exposed, all three acknowledged|6/6 Orchard Medical Plaza with Robin as anchor|PASS|
|B-01 · manual Focus|0/3 exposed|6/6 retained the linked view and return control|PASS|
|B-02 · locked Details|0/3 exposed despite success, locked tab ineffective|6/6 exposed, both pins and saved bounds intact|PASS|
|Receipt integrity|Positive title rectangles could survive complete clipping. On tablet even the first Explore return left the title scrolled out.|30/30 correct events, including six mode-only events. Zero observed false completions.|PASS|
|Spatial usability|Unlock and manual foregrounding recovered the panel body, with residual tablet scroll.|Keyboard and pointer both raised the two panels without geometry changes. Resize and independent scrolling worked.|PASS within tested scope|
|Complete operator journey|0/3, same five assertion failures|6/6, two consecutive rounds, six distinct preparations, 335 assertions per lane|PASS|
|Eligibility for 008C|Held by B-01 and B-02|Both closed in this restricted fixture|GO for separate consideration only|
|Production activation|Frozen|No production verification or authorization|NO-GO|

### Measured exposure

The work area has overflow hidden. All three control Focus runs report a height of zero and a Details border box of two CSS pixels. The 4 px sampling grid below covers the locked Details body, then its identifying H3. The remaining small uncovered areas include the panel's own controls. Both corrected rounds have the same exposure counts.

|Viewport|Focus work area before → after in CSS px|Body before → after|Heading before → after|
|---|---|---|---|
|1440 × 900|1324.80 × 0 → 1324.80 × 652.81|0 → 11396 / 11431|0 → 1224 / 1224|
|1180 × 820|1085.59 × 0 → 1085.59 × 572.81|0 → 7954 / 7991|0 → 984 / 984|
|900 × 700|810 × 0 → 810 × 422.81|0 → 4187 / 4224|0 → 704 / 704|

Control Details was below Investigation at z-index 10 versus 12. The locked tab could not raise it. Unlock and manual selection inverted the order. Body exposure then matched the corrected values, while tablet retained a 78 px offset and zero exposed title samples. The corrected reveal brings Details above Investigation with the lock still set. The independent heading probe and direct inspection of all seven views at each width confirm legible identities, the correct prospect/company link, accessible return control and both Explore anchors. Spatial returns to the field. The tablet has less space for lower fields, which remain scrollable. The tab strip can sit at the lower viewport edge until the page scrolls. The orb sits close to the right end of the Focus header on wider screens. No unrelated layout changes were made.

## Causes and bounded correction

1. [Legacy Focus CSS](../../public/command-deck/living-command.css) overrode the [field's flex column](../../public/command-deck/workspace-field.css). The grid track had no in-flow panel height. The legacy rules now apply only outside the working field. [The field controller](../../public/command-deck/workspace-field.js) projects Details as maximized into the existing [geometry calculator](../../public/command-deck/workspace-geometry.js) for Focus only. ResizeObserver supplies the new bounds. Fractional CSS pixels are retained. No coordinates, dock or minimization preference is changed by Focus.
2. Tab access shared the locked geometry mutation path. Transient foreground selection now changes stacking and resets the requested panel's reading position without persisting layout. Explicit manual restoration remains gated. Conversational foregrounding refuses minimized or incompatible panels. Other pins and their reading positions survive.
3. [The language adapter](../../packages/max/workspace/SpatialNavigationLanguage.js) previously lost the distinction between explicit panel names resolving to the same record. It forwards a presentation constraint only after successful resolution. It confers no new authority. [The navigation owner](../../public/command-deck/spatial-deck.js) checks the target, canonical link, anchor, panel, identity, mode, clipping ancestors, visible text ranges and foreground hits. A transient witness ties matching to the same surface, heading, content nodes and bounds. A matching receipt is single use. The [existing Max handler](../../public/command-deck/command-deck.js) still fences conversation and request generations and announces success only on a match. Mode-only events report just the usable mode. The browser samples content at the time of acknowledgement. Later overlays and untested visual obstructions remain outside this evidence.

The supplemental tests exercised zero height and width, clipping, overlap, transparency, hidden and detached text, offscreen surfaces, border-only and breadcrumb-only views, wrong targets, anchors, titles, pinned identity, minimization, node replacement, translation, selection, scope and generation changes, cloned and replayed receipts, and legitimate partial scrolling. The same-ID tablet control independently pinned Robin in both panels. Explicit minimized Details stayed unconfirmed even with the other panel or the Spatial card available. The generic Spatial reveal used the exposed card, explicit Investigation succeeded, and mode-only Explore kept Details minimized.

## Operator evidence and writes

The unmodified external driver ran 24 ordinary Max turns and two held responses per lane, plus the complete pointer, keyboard, refresh, tenant, restart and login path. Juniper's pending count moved 2 → 3 → 2. Temporarily losing the approval status column produced unavailable, then the correct restored count. Knowledge moved 3 → 4. Robin became Rory and lost the company link. The next answer used the new name and the removed relationship produced no navigation. Marble used its own records and zero pending. Delayed 200 and controlled 503 responses did not cross businesses. Restart, expired sessions, logout and fresh authentication preserved the established scope.

- Twelve restricted starts completed all six phases and their completion marker. Four probes per database verified pulseforge_runtime as login and effective role with no schema creation, zero transport attempts and 240 total protected access denials (42501). Six browser exits, both service stops per lane, pools closed, locks released, clusters removed, no residuals.
- Each lane compared 26 snapshots across 232 public tables with physical row versions, separately attributed session DML and tracked sequence movements. Runtime effects per lane were one initial clients update, three users updates, eight discovery inserts, eight priority inserts, two initial contexts and two matching events. Session command tags counted 17 insert/upsert effects, 272 updates and one deletion. These counts describe affected rows. The owner alone seeded and changed the synthetic facts, interrupted and restored the approval source and expired the test session.
- No additional business writes from investigation, navigation or foregrounding. No unauthorized layout changes, runtime DDL, outbound creation or provider activity. The browser blocked remote font attempts before transport. 11,094 runtime statements across six lanes. Per lane there were eight 42P01 observations for unavailable historical content_outcomes and two intentional 42703 observations for the interrupted pending_comments source.
- The original 008A report and the 008B.1 reviewer compared complete hierarchical test names and multiplicities across 22 selections. All 353 passed without skips, cancellations or TODO. Legacy fixtures and their setup are separate from the restricted journey.

## Attempts and qualifications

[Raw exits, assertions, hashes and cleanup](evidence/attempts.json) distinguish the three independent frozen reproductions, additional probes, pilot, and required serial acceptance. No assertion, timeout or historical baseline was waived.

1. Frozen driver at each size exited 1 with three Focus checks and two measurements of one covered reveal. The separate diagnostic tests exited 1 at each size. They also captured stacking, scroll, clipping ancestors and text hits. A local launcher setup command initially ran from the wrong directory and returned before a test started. The corrected command ran from the isolated checkout.
2. The unpublished pilot 3bb4de9adf9970613102d51b9b3754c080f33550 passed the 353-case profile. Tablet supplemental testing exited 1 on both resize assertions. Integer client bounds gave 1325 × 653 instead of 1324.796875 × 652.8125, and 810 × 423 instead of 810 × 422.8125. The exact checks were retained. The fractional measurement change was folded into the isolated Focus commit before publication. The final receipt commit also tightened mode and conversation checks.
3. On the final product, the three supplemental runs each passed 161 checks. The additional tablet run passed 125 checks including the shared-ID alternatives. The first six-lane batch (ledger label final) recorded six zero test exits and clean teardowns, but the outer shell exited 2 after its file was edited during execution to add the extra control. This batch is excluded from the acceptance numerator.
4. The replacement batch (verified) started from scratch with the launcher, controls, alternate test and reviewer hash-checked before and after. Both full rounds, the outer launcher and the reviewer exited 0. No lane was selected from another attempt. The original driver and business fixture hashes match the external Git blobs. The 31 unconditional captures per lane were present in order. The conditional unlock path never ran. All screenshots are hashed. The walkthrough includes the required original JPEGs and the frozen diagnostic only. The final product profile was rerun independently. There was some concurrent local execution of independent suites, so timings are descriptive.

## Scope and observations

Recommendation titles can be hard to discover in the pinned arrangement. A loose reference to the previously viewed item can still reach generic reasoning. Investigation pins remain transient across remounts. Conversation continuity holds within the current mount, while remounts start an empty thread. Historical outcome provenance remains unavailable. Cancellation timing sensitivity remains open even where the cancellation probes passed. These observations have no product changes in this branch.

No changes to migration, grants, dependencies, workflows, operational activation, 004G, content-review scope, sendAuthority=false, interim retention or P0 gates. Full-platform policy, hosted CI, cutover, historical replay, representative restore and production readiness are separate and unverified here. No PR, release merge, deployment, production access or 008C execution.

## Git lineage

The isolated branch starts at the exact 008A commit. B is an external child of A. Z and the release reference are ancestors of A. X is external and shares 007W as the merge base with A.

|Identity|Commit|Tree|
|---|---|---|
|008A|cba0bb9d1cdf7c746203cc7306f77b6d3ca39456|fd88095810e685d495ed9bb8be456b1ab73df333|
|External 008B|613961ea666fe0e311ebf227ea84b6fc8a68ed08|6a1b29a199b3cefb5eee44c856ada8bfb0420b7e|
|007Z|d7d147040dc14c1d8b4d46c055c6a7459b84a801|c63f29e6d28062bffced95a85d81136f0758514a|
|Release reference|c460eee7fb4f4bef8dbbe599ddbc00bf268b37ab|e8e29f13a29bb332eaa113e4caf49e96306cb08c|
|External 007X|7f2a6c9936819085b079abb9dc518fcefc361bd5|c5d17915bf1926834ea1ea858f49428ed7b8a820|
|Failing coverage|e5b2d10638f640f487886e02b6d0095097bf7b05|69eff5168eb532901f4a5fc058c674b21e7951f0|
|Focus|0efdf94f4bb80ccf1d51999683923db5d0944f5a|0100e0763ec02c140b9604c9a0e586066608cef0|
|Foreground and receipts, tested product|aa355df6f69846a21be12708ee816e8dec818b5a|eb9274d7a8e79eb222c583c0327f16fff5b26e20|

The fourth commit adds qualification material only. The publication SHA and tree are recorded outside this file to avoid a self-reference. The reproduction guide checks that its parent is the tested product and that no other paths differ.
