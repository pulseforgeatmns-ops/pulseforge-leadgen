# SKETCH-IMPLEMENT-008 — controlled publication foundation

Branch: `codex/sketch-implement-008`. This phase implements a controlled, memory-only destination rehearsal and read-only Studio status mapping. **It does not make Sketch callable, connect a hosting provider, or enable a production publication path.** No migration was applied to production.

## Authority and execution boundary

`SketchPublicationApprovalV1` and `SketchPublicationCandidateV1` are closed, immutable, canonically hashed contracts. The approval binds an authorized actor and role, tenant/objective/site, operation, exact candidate hash, source revision/artifact/manifest/content hash, destination/environment, expected live deployment, prior deployment, task/delegation/fence, expiry and revocation state. The candidate binds routes, Paige message references, verification plan, proposed changes, known risks and unresolved blockers. Any unresolved blocker prevents candidate validation. `SketchExecutionRequestV1` must match these fields exactly.

The rehearsal requires injected persisted approval lookup, actor authority, canonical Max admission proof, P0-004 task owner, P0-003-shaped external-action ledger, source artifact store and append-only journal. Missing dependencies block before the controlled adapter. It verifies the source bundle hash and task fence before staging and again before activation. The adapter is branded by the in-memory controlled factory and cannot be replaced by an arbitrary hosting adapter. No Express route, worker or specialist registry invokes the rehearsal.

Each stage and activation has a deterministic action key and fingerprint. Claims precede fenced dispatch markers. Replays use the ledger and independent observation; unknown outcomes do not repeat an effect. Explicit authorized reconciliation can inspect a staged artifact or live deployment and update the ledger from evidence. Rollback uses a distinct candidate and approval and checks the exact previous deployment and current live baseline. Provider acknowledgement alone is never recorded as verified.

## Rehearsal and verification evidence

- `test/sketchPhase8.test.js`: 9 tests passed. Cases cover exact approval binding, expiry/revocation, wrong source/destination, authority denial, stale fence and baseline, tenant isolation, duplicate/concurrent claims, stage and activation uncertainty, replay, explicit reconciliation, failed verification, and separately approved rollback. An after-effect activation and rollback each remained uncertain on replay with **one** activation call. `publication-rehearsal.json`, `rollback-rehearsal.json` and `uncertain-reconciliation.json` record the controlled outcomes and exact evidence hashes.
- `test/sketchPhase8Browser.test.js`: 1 test passed in offline Chromium. The controlled destination was rendered on `/` and `/about` at desktop, tablet and mobile sizes, producing six screenshot hashes in `browser-verification.json`. Independent checks passed exact destination/deployment/source identity, required routes, no responsive overflow, internal navigation, simulated form validation/submission, asset status, basic accessibility semantics and browser errors. `controlled-publication-desktop.png` is one browser-rendered fixture screenshot. These are controlled fixture results, not a live deployment or full WCAG audit.
- `test/sketchPhase8StudioBrowser.test.js`: 1 test passed in offline Chromium. `studio-publication-unverified.png` shows the read-only inspector presenting a live but unverified fixture deployment, with no approve, publish or rollback control and zero execution admissions.
- The additive `sketch_publication_events` journal migration was applied **only in a disposable PostgreSQL 18 container**, after the Phase 2 migration. An insert succeeded; an attempted update was rejected by the append-only trigger. The container was removed.
- Read-only Studio data can show prepared, awaiting approval, approved, submitted, acknowledged, live unverified, verified, failed, uncertain and rollback-under-review states when a tenant-scoped publication journal is injected. A verified label requires an intact independent verification hash and receipt hash. No approval or activation controls were added.

## Regression record

- Sketch Phase 1–8 targeted unit/structural tests: **45 passed**.
- Command Deck, operator brief, Scout P0 and Max P0 structural/non-PostgreSQL tests: **72 passed**.
- Phase 6 canvas browser: **1 passed**. Phase 7 UX browser: **1 passed**. Phase 5 Studio shell browser: **1 passed**. Living Workspace browser: **11 passed**.
- The Phase 7 audit initially timed out when its own inspector overlay covered the mobile viewport button in a run without screenshot capture. The test now closes the inspector before viewport switching; it passed alone. This did not require a product UI change.

## Open dependencies and decisions

1. The deployed Max objective architecture still marks Sketch noncallable. P0-005 currently rejects objective-scoped external dispatch in both the fenced ledger path and database guard. Production publication cannot use this rehearsal path until a separately approved, verified Max/P0 authority design exists. This phase did not weaken either guard.
2. An authorized durable approval record store, its revocation process, and the operator role policy remain unconfigured. Test injections are controlled fixtures.
3. Phase 2 artifact commits bind a revision to its creating task/delegation. A publication task cannot attach a `publication_receipt` manifest to an older source revision under that rule. The additive journal records publication state separately; a Phase 2-compatible immutable receipt linkage needs operator-approved design and migration before production use.
4. No production hosting provider, destination allowlist, storage provider, retention policy, or publication verification profile has been selected or activated. The journal schema is not installed in production.
5. Phase 7 human usability, independent visual acceptance, full accessibility review and production-equivalent PostgreSQL reliability evidence remain open readiness requirements.

No paid provider call, live site change, publication, rollback, deployment, production configuration change or merge occurred.
