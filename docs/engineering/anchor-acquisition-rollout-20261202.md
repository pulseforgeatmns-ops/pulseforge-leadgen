# Anchor acquisition rollout — consolidated release package (2026-12-02)

**Branch:** `cursor/anchor-acquisition-rollout-bb99` (base: `migration/render-current-main` @ `353096117324cd47cba073d76d8839397a1fec99`).

**Production sending:** remain disabled. Shadow / preparation-only grants unchanged until operator approves deploy.

## Git checkpoint

| Commit | Summary |
|--------|---------|
| `1cf7793a` | Candidate decisions table, preparation gates, supersession service, initial rollout tests |
| *(pending push)* | Governed Paige pipeline, qualification at Max prioritization, chat explain/admission, verification refresh, Riley retry, E2E tests |

If `git push` fails (HTTPS credentials), import the portable bundle:

```sh
sha256sum -c anchor-acquisition-rollout-bb99.bundle.sha256
git clone anchor-acquisition-rollout-bb99.bundle pulseforge-leadgen-import
cd pulseforge-leadgen-import
git checkout cursor/anchor-acquisition-rollout-bb99
```

## Migration order (production DB)

1. Existing governed-outbound schema (`2026-09-18-anchor-daily-outbound.sql`, `2026-09-28-governed-outbound-tenants.sql`) — must already be applied.
2. **`migrations/2026-12-02-anchor-acquisition-candidate-decisions.sql`**
   - `acquisition_candidate_decisions` persistence.
   - Partial unique index `acquisition_outbound_one_active_envelope_day` (allows cancelled/expired same local day for supersession).

Compatible with current shadow program; does not enable sending.

## Capability map

| Area | Implementation |
|------|----------------|
| Qualification (facility buyer) | `services/acquisitionFacilityBuyerQualification.js` via `MaxPrioritizationExecutor.qualifyPrioritizationPayload` |
| Decision persistence | `services/acquisitionCandidateDecision.js` at qualification; preparation **consumes** `latestDecision` |
| Governed Paige (no lifecycle bypass) | `services/anchorGovernedPaigePipeline.js` wired in `PaigeVariantsExecutor.runPaigeVariants`; approved-copy bypass cleared for tenant 10 |
| Metered Gemini compose | `services/paigeGovernedOutreachComposer.js` (3 attempts, deterministic evaluation) |
| Pre-freeze evaluation | `services/outreachMessageEvaluation.js` + preparation gates |
| Verified Anchor claims | `utils/anchorVerifiedBusinessKnowledge.js` (portal capabilities from implemented surfaces) |
| Verification refresh | `services/emailVerificationRefresh.js` (bounded Bouncer re-check on stale timestamps) |
| Envelope supersession | `services/governedEnvelopeSupersession.js` + `governedOutbound.supersedeFrozenEnvelope` |
| Max chat explain | `services/maxCandidateExplainChat.js` → `POST /api/v1/max/workspace/ask`, `POST /api/max/ask` |
| Durable objective admission (chat) | `services/maxConversationalObjectiveAdmission.js` → workspace ask (requires `objectiveId` + `rootTaskId`) |
| Riley classification retry | `services/rileyClassificationRetry.js` before `classifyTenantPending` |
| Tony / AO sender | `utils/aoCommunicationIdentity.js` — fails with `ao_identity_not_configured` when AO assigned but no `ao_communication_identities` row |

## Tony AO sender (operator configuration)

Do **not** impersonate Tony. For prospect AO **24** (or any assigned AO), ensure a row exists in `ao_communication_identities` linking the AO user to an approved From name/email used by governed preparation. Until configured, preparation surfaces `ao_identity_not_configured` rather than falling back silently.

## Tests

```sh
node --test test/anchorAcquisitionRollout.test.js test/anchorAcquisitionE2E.test.js
# Postgres (requires `pg` + disposable Postgres):
ANCHOR_OUTBOUND_TEST_POSTGRES=true node --test test/governedEnvelopeSupersessionPostgres.test.js
# Existing governed-outbound regression (optional):
ANCHOR_OUTBOUND_TEST_POSTGRES=true node --test test/anchorDailyOutboundPostgres.test.js
```

**Local results (2026-12-02):** `anchorAcquisitionRollout.test.js` + `anchorAcquisitionE2E.test.js` — **14/14 pass** (includes Josh-style negative).

E2E chain covered at module level: discovery evidence → qualification → rationale gate → tenant knowledge → message evaluation → governed Paige requirement. Full AMO mission run still requires mission fixtures + Gemini meter in operator environment.

## Shortest safe production rollout

1. Apply migration `2026-12-02-anchor-acquisition-candidate-decisions.sql`.
2. Deploy branch commit; keep autosend / live dispatch **off**.
3. Configure Tony AO identity row if AO-assigned canary prospects are in scope.
4. Supersede rejected Josh envelope via `supersedeFrozenEnvelope` (preserves manifest event).
5. Re-run daily mission preparation under shadow caps only after inventory has sourced qualification evidence, fresh Bouncer verification, and governed Paige artifacts.
6. Shadow dispatch observation only — do not authorize frozen envelopes for live send until operator sign-off.

## Compatibility

- Tenant **13** and retirement/quarantine paths untouched.
- Hunter/Bouncer policies unchanged; verification refresh is opt-in via staleness gate only.
- `GOVERNED_ANCHOR_PAIGE=false` env disables governed compose (emergency only; not for production rollout).