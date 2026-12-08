# SPEC-SCOUT-P0-YIELD-001 — Production research yield recovery

Base: `migration/render-current-main` at `3c1217cbce87c78a5ca5c957e7e49b94fd1f5099`. Tenant 10 only. No live provider call, production mutation, deployment, send or heartbeat change was made; all evidence below is from offline runs on disposable PostgreSQL with only `axios.get` (SerpAPI and public pages) mocked.

Production cycles under investigation: `moc_10_9b640756c8724381`, `moc_10_765a60a16f04feec` (eight scheduled workloads, six provider calls, zero trigger source investigations, zero candidates).

## 1. Canonical path (verified by tracing and by the entrypoint tests)

`runBoundedMaxOutboundControl` → `runMaxOutboundControlLoop` → `defaultScoutRamp` (inside `withResearchBudgetScope`) → Max delegation / `assessScoutNeed` → `DiscoveryCoverageEngine.buildDiscoveryPlan` (`scheduleTriggerSerpWorkloads`) → `executeCoveragePlan` → `trigger_event_public_web` adapter → `lib/serpapi.searchSerpApi` (budget `admitAndReserve`) → `normalizeOrganicResult` → `preScreenSerpHit` (snippet screen) → `fetchTriggerSourcePage` → `observeTriggerEvent` → candidate → `processTriggerEventResearchCycle` (`qualifyTriggerEventCandidate`, `planCycleAdmissions`, durable `anchor_trigger_event_records`).

## 2. Root causes

### 2.1 Eight scheduled workloads, six provider calls — two independent defects

| | Defect | Evidence |
| --- | --- | --- |
| a | **Scheduler default 8, admission default 6.** `DiscoveryCoverageEngine` scheduled `budgetLimits.serpQueries ?? 8`, but `normalizeLimits()` (the admission that enforces the cycle) defaulted an unspecified `serpQueries` to `MAX_QUERIES_PER_CYCLE` = 6. A mission whose `triggerEventResearchBudget.limits` omits `serpQueries` therefore schedules eight workloads and is refused at the seventh and eighth with `anchor_trigger_research_budget_exhausted`. | Baseline code, canonical entrypoint, `limits` without `serpQueries`: `scheduled=8, serpCalls=6, status=research_blocked, providerCallsBlocked=[specialist_blocked: anchor_trigger_research_budget_exhausted]` — exactly the production signature. After the fix: `scheduled=8, serpCalls=8`. |
| b | **A disabled procurement lane occupied a shared slot.** The government-procurement objective workload (and the generic city×concept procurement workloads) were counted as Serp workloads. With `ANCHOR_PROCUREMENT_LIVE_SEARCH` unset the adapter returns `[]` without a provider call, so one of the eight slots (probe: 7 public-web queries + 1 procurement workload) never ran a search. | Pre-fix probe: 7 public-web Serp calls for 8 scheduled workloads. |

Fix: scheduler and admission now share `normalizeLimits` (unspecified ceiling = the documented shared eight, never above eight); the scheduler defers procurement workloads when the lane is off (`serpScheduling.procurementLaneDeferred`).

**Operator check (read-only).** Confirm whether the live mission omits the ceiling:

```sql
SELECT payload->'structuredMission'->'triggerEventResearchBudget'->'limits' AS limits
FROM acquisition_missions
WHERE tenant_id='10' AND id='mission_anchor_trigger_events_d4485c27a777a54f886d';
```

If `limits.serpQueries` is absent, (a) explains the six; if present and 8, (b) alone explains seven and some other refusal must be read from `providerCallsBlocked` in the new cycle receipt. This was not run here.

### 2.2 "Zero source investigations" — investigations existed but rejected ones were omitted

`buildTriggerEventExecutionRouting().sourceInvestigations` counted only **accepted candidates** carrying `triggerEvidence.sourceInvestigation`. Every investigation rejected at the snippet screen, at retrieval, or at event extraction was invisible, and the adapter discarded the reason (`investigations.rejected++`). A cycle that fetched and rejected many pages reported zero. Rejected investigations are now counted and attributed (§3); `sourceInvestigations` is the number of source retrievals attempted and `sourceInvestigationsAccepted` the previous meaning.

### 2.3 Extraction defects that excluded credible, in-territory events (demonstrated, not wording-tuned)

All changes are to the preliminary screen or to parsing. Final qualification is unchanged: a named buyer, exactly one approved in-territory NH municipality, a supported facility/scope, an attached fresh date, source-page authority and category evidence are all still required. Each rejection below is covered by a negative control.

* **Block structure was flattened.** `stripHtml` turned headlines, datelines, navigation and paragraphs into one space-separated run, so an unpunctuated headline or `NASHUA, N.H. —` became part of the *buyer name* (a wrong organization key) or defeated the named-buyer test. Block boundaries are now preserved as line breaks; a leading all-caps city dateline is not part of the buyer. Entities `&mdash; &ndash; &rsquo; &amp; &#NNN;` are decoded.
* **Sentence splitting broke on abbreviations** (`Granite Distribution Inc. opened …`, `100 Commerce Dr. in Nashua`, `on Dec. 1, 2026`). Corporate, street and month abbreviations are no longer boundaries.
* **Street address between facility and municipality** (`a new warehouse at 100 Commerce Dr. in Nashua, NH`) failed the exact facility match. A leading-digit street address after the facility noun is accepted; the facility noun itself is still required.
* **Dates**: abbreviated months (`Dec. 15, 2026`, `Sept 9th, 2026`) and U.S. `M/D/YYYY` were not parsed, so the event date was "missing". Impossible dates (`Feb. 31`) still do not parse. Dates without a year remain unsupported.
* **Snippet screen exact-form regexes**: `\binspection\b`, `\bpermit\b`, `\bviolation\b`, `\brfp\b`, `\bopened|opening\b` etc. rejected `inspections`, `permits`, `violations`, `RFPs`, `solicitations`, `opens`. Inflected forms are accepted at the screen only; a snippet never establishes an event (the source page must).

Not changed (no demonstrated defect without live data): query construction (`<hint> <City> NH`, `num=8`), the hint list, category regexes' meaning, qualification gates, allocation, caps, geography.

### 2.4 Known limits (documented, not "fixed")

* A **public-web** `active_purchasing_or_renewal` candidate can never qualify: `qualifiesActivePurchasing` requires the verified `government_procurement` channel. The 8-organization purchasing deficit can be met only through the procurement lane, which is off in production. Public-web purchasing hits are now reported as an accountable rejection (`missing_purchasing_evidence`) instead of vanishing.
* With the procurement lane **on**, one procurement workload may issue up to `MAX_QUERIES_PER_CYCLE` (6) queries against the shared eight; the scheduler still counts it as one workload. Not exercised in production; left unchanged.
* Pages that state a date only in metadata or without a year, or whose statement is not in the supported action grammar, are rejected with `date_not_attached_to_event` / `event_date_missing` / `no_event_statement`, not guessed.

## 3. Per-cycle research funnel (new, observational)

`cycle.triggerEventExecution.researchFunnel` (also `triggerEventReporting.researchFunnel`), built by `services/anchorTriggerEventResearchFunnel.js` on the cycle's research-budget admission. It never gates anything.

| Field | Meaning |
| --- | --- |
| `searchWorkloads`, `searchCalls`, `searchResponses`, `searchFailures{code}` | scheduled workloads, provider calls, responses without error, failures (incl. refusals before a call: `anchor_trigger_research_budget_exhausted`) |
| `organicResults` | organic results across all responses |
| `preliminaryScreening{screened,passed,rejected,rejectedByReason}` | snippet screen (`generic_business_description`, `trigger_event_not_supported_by_snippet`, `missing_source_url`) |
| `sourceRetrieval{attempted,retrieved,failed,failedByReason}` | page retrieval, reasons like `source_page_inaccessible:http_403` |
| `evidenceExtraction{attempted,extracted,failed,failedByReason}` | `no_event_statement`, `facility_or_scope_unsupported`, `buyer_not_named`, `no_service_territory_location`, `multiple_locations`, `date_not_attached_to_event`, `event_date_missing`, `event_date_ambiguous`, `event_date_stale`, `event_date_not_current` |
| `candidatesProduced`, `inCycleDuplicates` | candidates and same-buyer repeats within the cycle |
| `qualification{evaluated,qualified,deferred,rejected,duplicates,rejectedByReason}` | durable outcome (`deferred` = `inventory_pending`) |
| `dispositions[]` | per-URL `{stage, disposition, reason}` (bounded to 200; overflow counted) |
| `accounting` | `accountable:true` only if every organic result has exactly one pre-qualification disposition and every candidate one qualification outcome |
| `cycleProviderUsage` | cycle-scoped calls and USD by operation (Serp **and** Places) from the budget ledger |

## 4. Legacy Places spend (item 6)

Enforcement: Places requests inside the cycle already pass `wrapSpendControl` → `admitAndReserve` (`utils/placesApi.guardedAttempt`), which applies the shared `$2` `cycleUsd`, the `google_places` text-search/place-details caps, and fails closed (`anchor_trigger_research_operation_not_authorized`) for any endpoint not mapped to a cap (find-place, autocomplete, geocode). No enforcement gap was demonstrated and none was changed.

Reconciliation gap (corrected): `buildAnchorTriggerEventReconciliationReport` returned only rows tagged with the cycle's budget scope whenever any existed, so provider spend in the cycle window **outside** that scope (e.g. a Places path running outside the admission) was invisible. The report now adds `unscopedWindowUsage` and `providerSpendFullyScoped` (`false` when any Serp/Places/enrichment row in the execution window is not bound to the cycle scope). `cycleProviderUsage` in the receipt reports Places calls and USD against the cycle.

## 5. Acceptance evidence (offline)

* `test/anchorTriggerEventYieldRecoveryPostgres.test.js` — canonical Max→Scout entrypoint, production-shaped SerpAPI payloads and full HTML pages, mission limits omitting `serpQueries`: eight scheduled = eight calls inside `$2`; credible opening/regulatory/construction events qualify durably (hiring deferred under the 20% cap); ambiguous dates, unnamed buyer and HTTP 403 stay accountable rejections; negative controls — the previously invalidated Core Scientific (Auburn, **Alabama**), Auburn building-inspector, Lawson Group and Advanced Mold pages, a stale 2024 event, a future-dated unannounced event, and a vendor marketing result — are never admitted; every organic result has one disposition; a same-buyer second article is an accountable duplicate; reconciliation flags unscoped Places spend.
* `test/anchorTriggerEventYieldRecovery.test.js` — unit coverage of the screen, parser, dates, scheduler/limit alignment and funnel accounting.
* Pre-existing anchor trigger, procurement, budget, routing and PG suites pass unchanged (`anchorTriggerEvent*`, `anchorAcqTarget002*`, `anchorGovernment*`). `spec153DiscoveryCoverage` / `spec175` have 4 failures that are identical on the base commit.

## 6. Production acceptance (after merge and deployment approval)

From the deployed application shell (same procedure as `ANCHOR-ACQ-TARGET-002-PRODUCTION-INVALIDATION.md`; one synchronous tenant-10 cycle, no heartbeat restoration, no retry):

```sh
cd /opt/render/project/src
node scripts/anchorTriggerEventProductionPreflight.cjs
node scripts/anchorTriggerEventBoundedDispatch.cjs
node scripts/anchorTriggerEventReconciliation.cjs --cycle-id ACTUAL_CYCLE_ID_FROM_DISPATCH
```

Require, from the saved JSON:

1. Preflight `ready=true`, the exact mission and targeting hash, `$2` ceiling, eight shared Serp queries, zero Hunter/Prospeo/Bouncer, sending and durable scheduling disabled. Run the §2.1 SQL first and record whether `serpQueries` is present.
2. `triggerEventExecution.scheduledTriggerWorkloads == providerCallsAttempted` (8 = 8), and `researchFunnel.searchCalls == 8`. Any shortfall is explained in `searchFailures` / `providerCallsBlocked` — it must not be silent.
3. `researchFunnel.accounting.accountable == true`; `organicResults == preliminaryScreening.screened`; read `preliminaryScreening.rejectedByReason`, `sourceRetrieval.failedByReason`, `evidenceExtraction.failedByReason` and `qualification.*` to see where each result stopped. `sourceInvestigations` is now the retrievals attempted.
4. Reconciliation: `providerSpendFullyScoped == true`, cycle-scoped Serp calls ≤ 8 and USD ≤ `$2`, no enrichment calls, no sends. Compare delivered organizations, pending inventory and the five category deficits to the prior snapshot.
5. Zero qualified buyers remains a valid observation if the funnel accounts for every result; it is **not** a defect to be corrected by loosening qualification. If qualification is zero and `evidenceExtraction.failedByReason` is dominated by one reason, bring the redacted `dispositions[]` back for review before any further change.
