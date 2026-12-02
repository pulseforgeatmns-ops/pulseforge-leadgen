# Anchor acquisition rollout — engineering package (2026-12-02)

Branch: `cursor/anchor-acquisition-rollout-bb99` (from `migration/render-current-main` @ `353096117324cd47cba073d76d8839397a1fec99`).

## Repository checkpoint

- Production deploy branch remains `migration/render-current-main`; this package is local implementation + tests until reviewed and deployed.
- `feat/max-chat-durable-admission` is not present on the remote; durable admission continues through `packages/max/objectiveOrchestration/ObjectiveTaskAdmission.js` (Package B2) and the research objective CLI.
- `feat/living-workspace-foundation` exists at `d3aedee2533fed3d4457d2da82e29db0d1df07f2` and is out of scope for this deploy slice.

## Implemented in this package

| Capability | Location |
|---|---|
| Persisted candidate decision records | `services/acquisitionCandidateDecision.js`, migration `2026-12-02-anchor-acquisition-candidate-decisions.sql` |
| Targeting rationale preparation gate | `utils/targetingRationaleGate.js`, wired in `services/governedOutbound.js` |
| Verification freshness policy | `utils/emailVerificationFreshness.js` |
| Governed frozen envelope supersession | `services/governedEnvelopeSupersession.js`, partial unique index migration |
| Paige Gemini composition seam | `services/paigeGovernedOutreachComposer.js` |
| Pre-freeze message evaluation | `services/outreachMessageEvaluation.js` |
| Tenant business knowledge (reusable) | `services/tenantBusinessKnowledge.js` |
| Max conversational explainability read path | `packages/max/workspace/AcquisitionCandidateExplainability.js` |
| Sender resolution clarity | `utils/aoCommunicationIdentity.js` (`ao_identity_not_configured`) |

## Operator actions (production)

1. Apply migration `migrations/2026-12-02-anchor-acquisition-candidate-decisions.sql` on the production database (manual; IP allowlist unchanged).
2. Deploy this branch commit after review.
3. Supersede the rejected Josh / Commercial Office Interiors frozen envelope via `supersedeFrozenEnvelope` (does not send; preserves manifest in `envelope_superseded` event).
4. Re-run governed preparation under the existing shadow caps after inventory bears targeting rationale and fresh Bouncer verification.

## Regression tests

```sh
node --test test/anchorAcquisitionRollout.test.js
```