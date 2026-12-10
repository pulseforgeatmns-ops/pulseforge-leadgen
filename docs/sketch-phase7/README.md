# SKETCH-IMPLEMENT-007 — Phase 7 fixture UX and acceptance evidence

**Scope:** isolated `codex/sketch-implement-007` branch. This is an automated fixture and code review, not production acceptance or independent human usability testing. Browser activity ran in an offline Chromium container. The page imagery is browser-rendered fixture content, not live Sketch output.

## Eight-workflow matrix

| Workflow | Observed outcome | Evidence and limit |
|---|---|---|
| 1. Open existing design | Passed in fixture | Authorized objective intent opened the Studio; Phase 5 browser regression covers Max, objective, artifact, deep-link entry and access-loss behavior. |
| 2. Inspect desktop, tablet, mobile | Passed for verified screenshot mode | Browser fixture switched three saved viewport images without render or execution admission. Interactive preview remains unavailable pending an approved isolation profile. |
| 3. Request revision through Max | **Blocked in runtime; fixture replay passed** | With adapter absent, Send is disabled before an attempted request; zero turn calls. Phase 6 fixture test verifies stable idempotency key and clarification replay with an injected adapter. No live Max task was executed. |
| 4. Review resulting version | **Fixture only** | A deterministic second revision was displayed and verified. There was no generated revision in this audit. |
| 5. Compare two revisions | Passed in fixture | Side-by-side desktop/tablet and swipe comparison on mobile. Both screenshots are bound to exact revisions. |
| 6. Inspect quality findings | Passed for attached fixture evidence | Inspector exposed functional/accessibility finding and evidence sections. No live creative critique was generated. |
| 7. Approve exact revision | **Blocked by phase boundary** | No Phase 7 approval action was added. Governed exact-revision approval remains a later authorized work item. |
| 8. Return to Living Workspace | Passed in fixture | Same-page Close restored the originating focus; refresh restored selection, comparison and the unsent draft before closing. Phase 5 browser regression covers return from Max and deep links. |

The scripted flow used one comparison selection, one inspector opening, three viewport button presses, and one Close for its primary review path. It required no repeated tenant, site, objective or revision entry. These are automation counts, not observed human hesitation or abandonment measures. `browser-audit.json` records viewport dimensions, zero admissions, zero Max calls, draft restoration and focus return.

## Visual review and annotated screenshots

- `sketch-phase7-desktop-annotated.png` — 1440×900. Annotation identifies side-by-side revisions. Canvas occupies 1110 of 1440 CSS pixels; the header, inspector control and Max dock remain distinct.
- `sketch-phase7-tablet-annotated.png` — 820×1100. Annotation identifies the verified screenshot and revision controls. Removing the inactive interactive-preview button from the toolbar eliminated an otherwise isolated row.
- `sketch-phase7-mobile-annotated.png` — 390×844. Annotation identifies swipe comparison and the now visible Max handoff. Revision, compare, page and viewport controls remain in two compact rows.

The fixture review found the interface coherent and canvas-first at these sizes. It cannot establish independent visual excellence or operator acceptance. A human visual reviewer and representative operators must perform the approved Phase 7 protocol before final sign-off. Real content variety, long objective names and localization were not evaluated here.

## Friction and severity register

Severity assignments follow the approved S0–S3 register convention; final triage remains with the operator.

| ID | Severity | Observed problem | Refinement and retest |
|---|---|---|---|
| F7-01 | S2 | An unconfigured Max dock invited a request that would only return blocked. | A read-only availability header now disables Send and explains the Max handoff before an attempt. Browser test submitted the form programmatically and observed zero turn calls and zero execution admissions. The fixture-enabled Phase 6 replay still passes. |
| F7-02 | S3 | Mobile hid Return to Max while the dock was unavailable. | Mobile handoff is visible with a 44 CSS pixel target. Browser measurement passed at 390px. |
| F7-03 | S3 | The disabled interactive-preview button occupied a separate toolbar row on tablet. | Hidden from the toolbar; the canvas note states that only verified screenshots are available and interactive preview is unavailable. Tablet screenshot reviewed. |
| F7-04 | S3 | Screenshot alt text did not identify the selected revision or viewport. | Alt text now binds viewport, revision, page and revision state. Browser assertions passed for compared desktop images and each viewport. |

No S0 finding was observed in the covered fixture path. This is not a claim that all S0 risks were exercised.

## Accessibility and state evidence

Automated Chromium checks passed for one active modal dialog, no document horizontal overflow at 1440/820/390/320 CSS pixels, a visible 44 CSS pixel mobile Max handoff, revision-specific screenshot alternatives, Escape closing the inspector and restoring toggle focus, reduced-motion CSS, draft restoration and same-page return focus. Existing Phase 5 browser tests passed entry, focus, deep link and access-loss cases. The trusted shell contains no untrusted iframe in the screenshot path. This is bounded automated coverage, not a complete WCAG 2.2 AA audit. Manual screen-reader behavior, contrast across every state, touch with actual devices, text enlargement, and preview-frame keyboard behavior remain unvalidated. Generated website accessibility is a separate acceptance target.

The shell and prior tests cover empty, running, review, blocked, error and access-lost presentation. This Phase 7 fixture directly verified review, unavailable collaboration, refresh, comparison and return. Pending verification, recovery-required, stale-revision conflict, interrupted execution, approved-versus-published comprehension and tenant switching were not observed with participants; prior unit/browser contracts cover portions of these states. They remain in the human protocol and integration sign-off.

## Test and environment record

- Phase 7 browser fixture: **1 passed** in offline Chromium.
- Phase 6 browser replay regression: **1 passed** in offline Chromium.
- Phase 5 shell browser regression: **1 passed** in offline Chromium.
- Living Workspace browser regression: **11 passed** in offline Chromium.
- Sketch Phase 1–6 targeted unit/structural tests: **36 passed**.
- Living Command Deck, operator brief and Scout P0 non-PostgreSQL tests: **51 passed**.
- `leviScoutP0Reliability.test.js` PostgreSQL tests could not run in the host environment: `initdb` and `pg_ctl` are unavailable. The six failures in that attempted run are setup failures, not observed product assertion failures. No production or test database was modified for this Phase 7 work.

Remaining dependencies: approved private artifact provider and production isolation profile for interactive preview; a configured durable Max turn ledger/adapter for live collaboration; later governed approval capability; PostgreSQL-backed P0 regression environment; independent human usability, visual and accessibility acceptance. No provider calls, publication, deployment, feature-flag changes or Phase 8 implementation occurred.
