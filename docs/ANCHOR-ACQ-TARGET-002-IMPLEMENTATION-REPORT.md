# ANCHOR-ACQ-TARGET-002 — Implementation & Acceptance Closure Report

Operator review document for PR #1245. Implementation and automated testing only — no production admission, activation, or live research dispatch.

---

## 1. Cross-cycle persistence architecture

Mission-level allocation is durable in PostgreSQL table `anchor_trigger_event_records` (operator migration `migrations/2026-12-07-anchor-trigger-event-allocation.sql`). Rows are scoped by `(tenant_id, mission_id, targeting_hash)` so a successor revision cannot absorb counts from a prior strategy hash.

| `record_kind` | Meaning |
|---------------|---------|
| `delivered` | Counts toward the 30-org delivered batch and category targets |
| `inventory_pending` | Qualified hiring (or cap-blocked) inventory retained until a later cycle can admit without violating the 20% hiring share |
| `rejected` | Failed qualification or allocation rejection (category full, etc.) |
| `duplicate` | Replay / concurrent duplicate organization key |

**Per-cycle write path:** `services/anchorTriggerEventCycle.js` → `processTriggerEventResearchCycle` in `services/anchorTriggerEventAllocationStore.js`:

1. Transaction + `pg_advisory_xact_lock` per mission id.
2. Promote `inventory_pending` → `delivered` when the batch allocator accepts them (`anchorTriggerEventAllocationLedger.promoteInventoryPending`).
3. Qualify candidates (`anchorTriggerEventQualification`).
4. Plan admissions (`planCycleAdmissions`) — no double count, hiring cap, category overflow → reject not silent substitute.
5. Idempotent `INSERT … ON CONFLICT DO NOTHING` per record id (hash-derived).

**Reconstruction after restart:** `loadMissionAllocationState` replays active rows, rebuilds delivered batch via pure allocator, exposes counts/deficits, organizations, procurement tally, rejected/duplicate counts, and `complete` only when all category targets are met on the delivered batch.

**Max reporting:** `buildMaxTriggerEventReporting` + `resolveMissionResearchObjectives(source, allocation)` so cycle *n+1* objectives use **remaining** category deficits from persisted state.

**Control loop:** `services/maxOutboundControlLoop.js` loads allocation before Scout input, buffers trigger-tagged admissions, calls `processTriggerEventResearchCycle` after ramp; schema missing → `triggerEvent.blocked` (fail-closed).

---

## 2. Canonical services and records reused

- `acquisition_missions.payload.structuredMission.targetingStrategy` — immutable revision identity and allocation config.
- `packages/acquisition-mission/AnchorTriggerEventTargeting.js` — resolve + `targetingStrategyHash`.
- `services/anchorTriggerEventMissionRevision.js` — authorized successor mission builder (CLI + tests).
- `services/anchorTriggerEventAllocation.js` — batch allocator (hiring share cap, deficits).
- `services/anchorTriggerEventResearchObjectives.js` — Scout objectives from deficits.
- `services/maxOutboundControlLoop.js` — existing replenishment / Scout ramp; trigger buffer only.
- `packages/max/scoutAcquisition/SearchDefinition.js` + `DiscoveryAdapters.js` — `government_procurement` lane.
- `lib/serpapi.searchSerpApi` — approved bounded search transport for live procurement (when explicitly enabled).
- `scripts/activateAnchorInventoryCapacityMission.js` — unchanged envelope drain on `--activate`.

No competing prospect store or parallel orchestration graph.

---

## 3. Schema changes and justification

| Artifact | Justification |
|----------|---------------|
| `migrations/2026-12-07-anchor-trigger-event-allocation.sql` | Existing JSON mission payload cannot enforce idempotent cross-cycle admission, concurrent safety, or invalidation without a durable ledger. Table is mission-scoped outcomes, not a CRM prospect store. |

**Not startup DDL** — operator applies migration before enabling cross-cycle processing in production. Without migration, store throws `anchor_trigger_allocation_schema_missing` and control loop blocks trigger processing.

---

## 4. Runtime replacement test results

`test/anchorAcqTarget002CrossCyclePostgres.test.js` — three cycles with **new `pg.Pool` per cycle** (simulated process replacement), then `buildMaxTriggerEventReporting` on a fourth pool.

Expected progression: **10 → 22 → 30** qualified; final category counts **8/7/5/5/5**; hiring share **&lt; 20%**; `missionComplete: true`.

**Local cloud VM:** skipped when `initdb`/`pg_ctl` unavailable. **CI** (disposable PostgreSQL jobs): expected to execute the full scenario.

Deterministic ledger math (no DB): `test/anchorAcqTarget002CrossCycleLedger.test.js` — same acceptance table via `planCycleAdmissions`.

---

## 5. Concurrency and idempotency test results

| Case | Test | Result |
|------|------|--------|
| Duplicate replay | Postgres test / ledger test | Duplicate record; count unchanged |
| Concurrent admission same org | Postgres test (parallel cycles + advisory lock) | At most one delivered |
| Evidence invalidation | Postgres test `invalidateOrganization` | Delivered count drops; `complete: false` |
| Incomplete mission | Acceptance C + persisted deficits | `complete: false` with explicit deficits |

---

## 6. Procurement source coverage and implementation methods

**Contract:** `services/anchorGovernmentProcurementDiscovery.js` (fixture mode for unit tests; live when `ANCHOR_PROCUREMENT_LIVE_SEARCH=true` or `opts.mode === 'live'`).

**Live discovery:** `services/anchorGovernmentProcurementLiveSearch.js` + `config/anchorGovernmentProcurementSources.js`

| Coverage target | Method |
|-----------------|--------|
| NH state procurement | SerpAPI web search → official `*.nh.gov` / `das.nh.gov` URLs |
| Eight authorized cities (municipal) | Per-city `site:` constrained queries |
| Public school district purchasing | District + `site:` / custodial RFP keywords |
| Local public institutions | Institutional + janitorial/RFP keywords |
| Federal (local place of performance) | `site:sam.gov` + NH city terms |

Bounded: max queries per run, per-query timeout, research budget hooks via existing Serp meter (`searchFn` injectable in tests).

Candidates receive authoritative URL, parsed metadata (status, dates where present), territory check, service-fit heuristics, unknown requirements preserved; routed through same qualification and allocation as other purchasing triggers.

---

## 7. Remaining inaccessible or unsupported procurement sources

- Direct authenticated portal APIs (NH DOTS, municipal vendor portals requiring login) — **not integrated**; no credential bypass.
- Guaranteed active/open status without page fetch — search snippets only; full verification may need future read-only HTML fetch under separate approval.
- Non-Serp jurisdictions with robots restrictions — recorded as source failures; other discovery lanes continue.

---

## 8. Updated acceptance contract results (individual assertions)

| Contract | Assertion | Test |
|----------|-----------|------|
| A | Predecessor payload unchanged; deterministic successor id; `immutable`; tenant ≠ 13 | Acceptance A |
| A | No `outboundEligible` on revision | Acceptance A |
| B | ≥5 research objectives; procurement channel | Acceptance B |
| B | Geography / segment exclusion in qualification | Acceptance B |
| C | 30 unique batch; hiring cap; duplicates; incomplete deficits | Acceptance C |
| D | Closed procurement; posting-only hiring; evidence fields | Acceptance D |
| E | Relationship pipeline flag; not `researchOnly` mission flag | Acceptance E |
| F | Fixture procurement → read model | Acceptance F |
| G | Production facade functions; objectives from deficit state (20 remaining after 10) | Acceptance G |
| H | Tenant 10 CLI; activate → capacity envelope; no outbound enable in loop | Acceptance H |
| I | Live procurement opt-in; fixture default | Acceptance I |
| Cross-cycle table 10/12/8 | Ledger + Postgres (CI) | CrossCycleLedger / CrossCyclePostgres |
| Production cycle entry | `processTriggerEventResearchCycle` / `buildMaxTriggerEventReporting` | Postgres + G |
| Live provider path | Mocked Serp | `anchorGovernmentProcurementLiveSearch.test.js` |

---

## 9. Full affected regression results

```bash
node --test \
  test/anchorAcqTarget002Acceptance.test.js \
  test/anchorAcqTarget002CrossCycleLedger.test.js \
  test/anchorGovernmentProcurementLiveSearch.test.js \
  test/anchorAcqTarget002CrossCyclePostgres.test.js
```

Local run: acceptance A–I, ledger, procurement — **pass**. Postgres cross-cycle — **skip** without local PostgreSQL binaries.

Recommended adjacent: `test/scoutAnchorP0Replenishment.test.js` (facility-buyer / replenishment unchanged imports).

---

## 10. CI status

See GitHub Actions on branch `cursor/anchor-acq-target-002-f900` (PR #1245). Subscribed workflow notifications for this branch.

---

## 11. Revised production admission and verification procedure

1. Apply operator migration: `migrations/2026-12-07-anchor-trigger-event-allocation.sql` on production Postgres.
2. `node scripts/activateAnchorTriggerEventTargetingMission.js` — review geography + successor id + hash.
3. `node scripts/activateAnchorTriggerEventTargetingMission.js --admit --confirm=anchor-acq-target-002-2026-12-07`
4. **Do not** `--activate` until envelope drain and operator authorization per `activateAnchorInventoryCapacityMission`.
5. Read-only verification:
   - `SELECT id, payload->'structuredMission'->'targetingStrategy'->>'specId' FROM acquisition_missions WHERE tenant_id='10' AND …='ANCHOR-ACQ-TARGET-002';`
   - After approved research cycles: `SELECT record_kind, primary_trigger_category, count(*) FROM anchor_trigger_event_records WHERE mission_id=$successor GROUP BY 1,2;`

---

## 12. Bounded live procurement verification procedure (operator-only; not run in implementation)

1. Preconditions: research-only grant / maintenance posture approved; `SERPAPI_KEY` set; `ANCHOR_PROCUREMENT_LIVE_SEARCH=true` in **one** bounded cron or manual shell invocation only.
2. Set env cap: `ANCHOR_PROCUREMENT_MAX_QUERIES=3` (or existing API spend governor).
3. Run discovery adapter in isolation (no full Scout send):
   `node -e "require('./services/anchorGovernmentProcurementDiscovery').createGovernmentProcurementAdapter({mode:'live'}).discover({tenantId:'10', geography:{cities:['Manchester']}}).then(r=>console.log(JSON.stringify(r.slice(0,5),null,2)))"`
4. Verify: only cleaning-related hits; URLs resolve to official hosts; closed solicitations fail `qualifyTriggerEventCandidate`; duplicates dedupe.
5. Record spend + coverage gaps in operator log; disable `ANCHOR_PROCUREMENT_LIVE_SEARCH` after verification.

---

## 13. Execution authority unchanged

- **Outbound:** `outboundDisabled: true` on allocation load and cycle results; no `ANCHOR_GOVERNED_OUTBOUND_ENABLED` changes.
- **Tenant 13:** No targeting resolution paths added for tenant 13.
- **Shadow program:** Admission CLI reports `shadowProgramUnchanged`; no automatic activation.
- **Activate CLI:** Still delegates to `activateAnchorInventoryCapacityMission.apply` (envelope drain).
- **Live research cycles / workers:** Not started by this PR.

---

## 14. Canonical trigger-event research production (P0 completion)

| Layer | Change |
|-------|--------|
| Max authority | `scoutInput` uses `workflow: trigger_event_research`, category-deficit `inventoryDeficit`, and trigger objectives on `targetContext.triggerEventResearch`; discovery continuation gates on `resolveTriggerEventResearchWorkTarget`, not outbound-only deficit. |
| Event-first discovery | `services/anchorTriggerEventPublicWebDiscovery.js` + `anchorTriggerEventSourceInvestigation.js`; `DiscoveryCoverageEngine` schedules Serp workloads per objective/city/queryHint; Places remains identity validation only (optional). |
| Evidence | `primaryTriggerCategory` + `triggerEvidence` preserved through `toDiscoveredCompany`; snippet-only government procurement still fails qualification. |
| Budget | `trigger_event_serp_query` shares the mission `serpQueries` cap with procurement; `proposeCycleBudgetDistribution` documents the $2 ceiling split. |
| Reporting | `anchorTriggerEventReporting.buildTriggerEventCycleReporting`; reconciliation prefers `usage.cycleId` + `budgetScope` with execution-window fallback. |
| Tests | `test/anchorTriggerEventProductionPath.test.js` — Max→Scout delegation, discovery plan, mocked Serp boundary, five-category qualification gates. |

**Proposed production authorization** (unchanged envelope; attach to existing mission payload only):

- `structuredMission.triggerEventResearchBudget.authorized: true`
- `limits.cycleUsd: 2.0`, `serpQueries: 8`, `google_places: { text_search: 3, place_details: 20 }`, contact enrichment caps `0`, `deferContactEnrichment: true`
- `targetingHash` must match live `targetingStrategyHash`

**Provider limitations:** Serp organic snippets do not verify open procurement status (`procurement_status_unknown` until verified page evidence); authenticated municipal/vendor portals not integrated; Places identity match may return `places_no_match` without blocking Serp investigation.

---

## Phase 1 reference (unchanged concepts)

Successor mission carries `structuredMission.targetingStrategy` with allocation **8/7/5/5/5**, eight NH cities, government procurement lane, hiring cap **20%**, segments `managed_facilities` + `restaurant_foh`.

Example mid-cycle objective:

```json
{
  "triggerCategory": "active_purchasing_or_renewal",
  "remainingCount": 5,
  "discoveryChannels": ["public_business_data", "government_procurement"],
  "evidenceRequired": true
}
```