# ANCHOR-ACQ-TARGET-002 — Implementation Report

## Architecture inspected

- `scripts/activateAnchorInventoryCapacityMission.js` — governed program `source_mission_succeeded` write path, envelope drain guard.
- `scripts/activateAnchorFacilityBuyerMission.js` — immutable successor mission pattern (facility-buyer ICP).
- `packages/acquisition-mission/StructuredMission.js` — structured mission contract (extended via backward-compatible `targetingStrategy` on payload).
- `services/maxOutboundControlLoop.js` — Scout replenishment input, admission, search fingerprint.
- `packages/max/scoutAcquisition/*` — bounded search definition and discovery adapters.
- `packages/scout/coverage/DiscoveryCoverageEngine.js` — coverage plan workloads.
- `services/scoutResearchMission.js` — separate research-only missions (unchanged; not used for this acquisition revision).

## Confirmed root gaps (before this change)

- No executable trigger-category allocation on acquisition missions (metadata-only facility-buyer ICP).
- No government procurement discovery lane in Scout adapters.
- No evidence-backed trigger qualification or batch allocation reconciliation.
- No operator admission script for trigger-event targeting revision.

## Schema changes

None. Targeting lives in `acquisition_missions.payload.structuredMission.targetingStrategy` (backward compatible JSON).

## Files changed / added

| Path | Role |
|------|------|
| `config/anchorTriggerEventTargeting.js` | Canonical constants (cities, allocation, caps, exclusions). |
| `packages/acquisition-mission/AnchorTriggerEventTargeting.js` | Resolve, validate, hash targeting strategy. |
| `services/anchorTriggerEventMissionRevision.js` | Immutable successor mission builder. |
| `scripts/activateAnchorTriggerEventTargetingMission.js` | Operator plan / admit / activate CLI. |
| `services/anchorTriggerEventQualification.js` | Evidence-backed qualification. |
| `services/anchorTriggerEventAllocation.js` | Category allocator and reconciliation. |
| `services/anchorTriggerEventResearchObjectives.js` | Scout research objectives from deficits. |
| `services/anchorGovernmentProcurementDiscovery.js` | Procurement lane adapter (fixture for tests). |
| `services/anchorTriggerEventReconciliation.js` | Operational read model for Max/reporting. |
| `services/maxOutboundControlLoop.js` | `scoutInput`, fingerprint, admission context wiring. |
| `packages/max/scoutAcquisition/*` | `government_procurement` source type and adapter hook. |
| `packages/scout/coverage/DiscoveryCoverageEngine.js` | Procurement workloads in plan. |
| `utils/replenishmentVertical.js` | Mission-scoped segment exclusions. |
| `test/anchorAcqTarget002Acceptance.test.js` | Spec acceptance tests A–F. |

## Canonical services reused

- `activateAnchorInventoryCapacityMission.apply` (optional `--activate` only; not run in implementation).
- `missionScope` / `hash` from `DailyOutboundPolicy`.
- `evaluateReplenishmentAdmission` / replenishment vertical taxonomy.
- `isLocationInMissionGeography` for territory checks.

## Final structured mission revision payload

Run (read-only):

```bash
node scripts/activateAnchorTriggerEventTargetingMission.js
```

Successor id is deterministic from predecessor + `targetingStrategyHash`. Payload includes:

- `structuredMission.targetingStrategy` — ANCHOR-ACQ-TARGET-002, allocation 8/7/5/5/5, hiring cap 20%, eight NH cities, government procurement lane.
- `structuredMission.market.eligibleSubsegments` — `managed_facilities`, `restaurant_foh` (relationship pipeline preserved).
- `predecessorMissionId`, `authorizationEvidence`, `immutable: true`.

## Example Scout research objectives

```json
{
  "triggerCategory": "active_purchasing_or_renewal",
  "remainingCount": 8,
  "discoveryChannels": ["public_business_data", "government_procurement"],
  "queryHints": ["janitorial RFP", "custodial services solicitation"],
  "evidenceRequired": true
}
```

## Government procurement implementation

`services/anchorGovernmentProcurementDiscovery.js` — adapter `government_procurement`; maps solicitations to candidates with `primaryTriggerCategory: active_purchasing_or_renewal`; closed/expired statuses fail qualification. Production portal fetches are not enabled in this PR (fixture + adapter contract only).

## Allocation enforcement

`services/anchorTriggerEventAllocation.js` — single primary category per organization, no double-count, hiring-shortage share cap on partial and full batches, explicit deficits, overflow when category full.

## Automated test results

```bash
node --test test/anchorAcqTarget002Acceptance.test.js
```

All six acceptance sections (A–F) pass in local run.

## Regression

`test/scoutAnchorP0Replenishment.test.js` should be run with facility-buyer imports unchanged in behavior.

## Remaining limitations

- Live NH procurement HTTP sources not wired (adapter uses deterministic fixtures in tests; operator must attach approved fetcher before production research spend).
- `scoutInput` trigger allocation state is plan-driven; persisted qualified-batch ledger across cycles is a follow-up (reconciliation API is ready for ingestion).
- Program `--activate` still uses existing envelope-drain guard; not executed by this implementation.

## Production admission procedure (operator authorization required)

1. `node scripts/activateAnchorTriggerEventTargetingMission.js` — review geography validation and successor id.
2. `node scripts/activateAnchorTriggerEventTargetingMission.js --admit --confirm=anchor-acq-target-002-2026-12-07`
3. After separate approval and drained envelope: `--activate` with same confirm token.
4. Do **not** dispatch research cycles until research budget and maintenance gates are explicitly approved.

## Read-only production verification

```bash
node scripts/activateAnchorTriggerEventTargetingMission.js
psql "$DATABASE_URL" -c "SELECT id, payload->'structuredMission'->'targetingStrategy'->>'specId' AS spec FROM acquisition_missions WHERE tenant_id='10' AND payload->'structuredMission'->'targetingStrategy'->>'specId'='ANCHOR-ACQ-TARGET-002';"
```

## Rollback / supersession

- Admit is idempotent (`ON CONFLICT DO NOTHING`); rollback is a new successor mission superseding the trigger revision, not an UPDATE of admitted rows.
- Do not mutate the predecessor mission payload.
- Program rollback: re-run capacity activation pointing at prior `source_mission_id` per `activateAnchorInventoryCapacityMission` operator runbook.

## Outbound status

**Outbound remains disabled.** This change does not set `ANCHOR_GOVERNED_OUTBOUND_ENABLED`, does not reactivate shadow send paths, and does not start research cycles or background workers.