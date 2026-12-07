# ANCHOR-ACQ-TARGET-002 — minimal research budget integration (spec only)

Preserves the canonical Max→Scout path (`runMaxOutboundControlLoop` / `runBoundedMaxOutboundControl`). No new budget architecture.

## Primitives to reuse

| Layer | Module | Role |
|--------|--------|------|
| Per-operation cap (bounded runner) | `services/scoutBoundedAcquisitionBudget.js` | `LIMIT.place_details = 20`, `LIMIT.text_search = 3`; `reserveApiCall` per attempt inside grant transaction |
| Shared meter | `utils/apiSpendControl.js` | `reserveApiCall` / `settleApiCall`, `api_usage_events`, `api_spend_policies` fail-closed |
| Cycle page budget | `services/scoutQueryCheckpoints.js` | `newPagesReserved` ≤ 1 per MOC cycle |
| MOC enrichment bound | `services/maxOutboundControlLoop.js` | ≤ 3 batches × 5 prospects before discovery |

## Minimal integration (one admission hook)

1. **Scope row** — Operator-approved caps keyed `(tenant_id, mission_id, targeting_hash)` stored in existing `api_spend_policies` JSON extension **or** a single mission row referencing provider limits (no new worker). Caps mirror `scoutBoundedAcquisitionBudget.LIMIT` for Places and optional daily USD ceiling.

2. **Per-request admission** — Before any paid provider call on the trigger-event path (Places text_search/place_details, Hunter, Prospeo, Bouncer, Serp procurement), call `reserveApiCall` with `missionId`, `tenantId`, `operation`, and `usage.cycleId` in the JSONB `usage` column (no schema migration required for P0; reconciliation filters by execution window until `usage.cycleId` is populated everywhere).

3. **Fail-closed** — Missing policy, paused provider, or exhausted limit → cycle records `replenishment.status: blocked` (no silent fallback). Admission runs in the same transaction as the existing provider pause check.

4. **Reconciliation** — Post-cycle: `acquisition_outbound_events` `cycleStartedAt` / `cycleCompletedAt` window ∩ `api_usage_events`; do not claim per-cycle attribution unless `usage.cycleId` is present on every row in the window.

## Organization qualification vs contact enrichment

| Phase | Current behavior | Budget lever |
|--------|------------------|--------------|
| Organization qualification | Trigger-event allocation (`processTriggerEventResearchCycle`) after discovery + evidence; no Hunter/Prospeo required for ledger admit | Places + website investigation only |
| Contact enrichment | `runEnrichmentBatches` before discovery on governed preparation path | Hunter/Prospeo/Bouncer via enrichment agent |

**Separation without new architecture:** set `scoutWorkBudget = 0` for the first trigger-event cycle only via mission-scoped MOC plan flag (e.g. `skipEnrichmentForCycle: true` read once from mission payload) so discovery + procurement lanes run without enrichment batches; subsequent cycles use default enrichment. Research-only grant path already skips enrichment (`researchOnly`); do not use that for governed trigger missions.

**Alternative (smaller code):** defer enrichment until `triggerEventAllocation.deficits` are non-empty for non-hiring categories — behavior change in `runScoutReplenishment` only, no new tables.