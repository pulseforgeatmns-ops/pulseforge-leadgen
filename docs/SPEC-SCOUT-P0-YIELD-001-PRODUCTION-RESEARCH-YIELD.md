# SPEC-SCOUT-P0-YIELD-001 — Production research yield recovery

Base: `migration/render-current-main` at `3c1217cbce87c78a5ca5c957e7e49b94fd1f5099`. Tenant 10 only. No live provider call, production mutation, deployment, send or heartbeat change was made; all evidence below is from offline runs on disposable PostgreSQL with only `axios.get` (SerpAPI and public pages) mocked.

Production cycles under investigation: `moc_10_9b640756c8724381`, `moc_10_765a60a16f04feec` (eight scheduled workloads, six provider calls, zero trigger source investigations, zero candidates).

## 1. Canonical path (verified by tracing and by the entrypoint tests)

`runBoundedMaxOutboundControl` → `runMaxOutboundControlLoop` → `defaultScoutRamp` (inside `withResearchBudgetScope`) → Max delegation / `assessScoutNeed` → `DiscoveryCoverageEngine.buildDiscoveryPlan` (`scheduleTriggerSerpWorkloads`) → `executeCoveragePlan` → `trigger_event_public_web` adapter → `lib/serpapi.searchSerpApi` (budget `admitAndReserve`) → `normalizeOrganicResult` → `preScreenSerpHit` (snippet screen) → `fetchTriggerSourcePage` → `observeTriggerEvent` → candidate → `processTriggerEventResearchCycle` (`qualifyTriggerEventCandidate`, `planCycleAdmissions`, durable `anchor_trigger_event_records`).

## 2. Root causes

### 2.1 Eight scheduled workloads, six provider calls

Production preflight confirmed an explicit `serpQueries: 8`, so the omitted-ceiling mismatch (scheduler 8 vs admission 6) is **not** the production cause; it is still a real latent divergence and is fixed, but it is not claimed as the root cause.

Traced with the explicit authorized limits (`cycleUsd 2, serpQueries 8, places 3/20, enrichment 0`) through the canonical entrypoint on the unmodified base commit, four consecutive cycles, lane off: **8 scheduled, 7 calls, every cycle** (`providerCallsBlocked=[]`). The slot lost is a category-less generic workload (`PROC:-:Manchester NH`, concept `academy`): `scheduleTriggerSerpWorkloads` treated every `trigger_event_public_web`/`government_procurement` workload as a Serp workload, including the generic city×concept expansion that has no trigger category. Those can never produce a trigger candidate (the snippet screen needs a category), and either make no call (procurement source, lane off) or spend a real query on a garbage search (`academy Manchester NH`, public-web source). Fixed: Serp scheduling admits only categorized workloads, and a disabled procurement lane defers its objective workload.

What reproduces: 8→7 deterministically. What does **not** reproduce from repository state: 8→6. The remaining candidate causes, each now observable from the next receipt rather than guessed:

| Candidate | Why plausible | Now distinguishable by |
| --- | --- | --- |
| Legacy Places spend ahead of Serp in the same plan consumed the shared `$2` | Places workloads run first; place-details at `$0.025`. With Places caps of, say, 60 details Places alone is ≈ `$1.66`, leaving exactly six `$0.05` Serp queries. The refusal code was the same bare `anchor_trigger_research_budget_exhausted` as a Serp-ceiling refusal. | `providerCallsBlocked[].detail`, `researchFunnel.searchFailures` key `…:cycle_usd_ceiling` vs `serp_query_ceiling` vs `places_operation_cap`; `cycleProviderUsage.byOperation` (Places and Serp rows) |
| `api_spend_policies` (serpapi) daily/monthly limit | refusals are `api_daily_*`/`api_monthly_*` | `providerCallsBlocked.reason` |
| An additional category-less / no-call slot in the production plan | fixed above | `scheduledTriggerWorkloads == providerCallsAttempted` |

Enforcement fix for the Places candidate: admission now reserves the USD the still-authorized Serp queries need before it admits a Places call (`cycle_usd_reserved_for_serp`), so Places can no longer starve Serp; refusals carry a `detail` (`serp_query_ceiling`, `cycle_usd_ceiling`, `places_operation_cap`, `cycle_usd_reserved_for_serp`). Preflight reports `authorizedResearchBudget.worstCase` (Serp USD, Places USD, whether headroom limits Places).

**Confidence:** high that two real defects existed (slot loss; Places/Serp contention without headroom) and are fixed; **not** confirmed which one (or neither) produced the six. Close it with the read-only queries in §6 before the next cycle (preflight `authorizedResearchBudget.limits`, and the two cycles' `api_usage_events` by operation).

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

### 2.4 Active purchasing / renewal is structurally unfillable (8 of 30)

`active_purchasing_or_renewal` carries 8 of the 30 required organizations, and `complete` requires every category deficit to be zero, so the mission cannot complete without qualified purchasing.

* **Public-web purchasing cannot qualify, by design.** `qualifiesByCategory` routes purchasing through `qualifiesActivePurchasing`, which requires `discoveryChannel === 'government_procurement'`, a status of open/active/posted equal to `procurement.status`, a `solicitationId`, `statusAuthority === 'verified'`, a matching `officialUrl`, a janitorial/custodial/commercial-cleaning title and a future deadline.
* **Nothing in production produces `statusAuthority: 'verified'`.** The only writer is the fixture lane (`fixtureDiscover`, `example.test` URLs, test-only). The live lane (`discoverLiveProcurement`) parses search *snippets* into `status: 'unknown'`, `statusAuthority: 'search_snippet'`; qualification rejects them `procurement_status_unknown` (and an "open" claim in a snippet `procurement_status_unverified`). A test now pins this.
* **Enabling the lane today would spend, not qualify.** `ANCHOR_PROCUREMENT_LIVE_SEARCH=true` makes one procurement workload issue up to six queries from the shared eight, and no result could qualify. Preflight already blocks it (`anchor_procurement_live_search_enabled`) and now reports `qualifiableViaLiveSearch: false`.
* **Can authoritative solicitation pages be verified with the existing architecture? Not yet.** Page retrieval (`fetchTriggerSourcePage`), the date classifier and the qualification gate exist and are reusable; what is absent is a *procurement page verifier* that turns a retrieved official page into verified fields.

**Minimum safe activation requirements** (not implemented here; this is new capability, not a defect fix, and no provider is added):

1. A verifier step after live search that retrieves each result's `officialUrl` with the existing `fetchTriggerSourcePage` (no new provider) and sets `statusAuthority: 'verified'` only when **all** hold on the retrieved page: host is on an explicit allowlist of authoritative issuer domains (e.g. `sam.gov`, `nh.gov`, approved municipal/school-district hosts — operator-approved list in config, not inferred); explicit labelled solicitation identifier, issuing organization, submission deadline and open status in the page text; no closed/awarded/cancelled/expired marker; place of performance in one approved NH city; title scoped to janitorial/custodial/commercial cleaning; final URL equals the evidence URL.
2. Qualification gate (`qualifiesActivePurchasing`) unchanged; verifier output must satisfy it as is.
3. Procurement query budget accounted in the funnel and the shared eight (a lane that may take up to six of eight must be sized deliberately — e.g. a dedicated per-cycle procurement sub-cap).
4. Operator approval of the allowlist and sub-cap, then removal of the preflight block for the lane only when the verifier is deployed.
5. Without that, the mission needs an approved targeting revision (purchasing target moved or redistributed) — an operator decision, not a code change.

### 2.5 Other known limits (documented, not changed)

* Pages that state a date only in metadata or without a year, or whose statement is not in the supported action grammar, are rejected with `date_not_attached_to_event` / `event_date_missing` / `no_event_statement`, not guessed.
* Query construction and hints are unchanged (no defect demonstrable without live data).
* Category rotation uses a constant `cycleKey` ('0') modulo the number of eligible categories; city/hint coverage does advance across cycles.

## 3. Per-cycle research funnel (new, observational)

`cycle.triggerEventExecution.researchFunnel` (also `triggerEventReporting.researchFunnel`), built by `services/anchorTriggerEventResearchFunnel.js` on the cycle's research-budget admission. It never gates anything.

| Field | Meaning |
| --- | --- |
| `searchWorkloads`, `searchCalls`, `searchResponses`, `searchFailures{code[:detail]}` | **provider layer**: scheduled workloads, provider calls, responses without error, failures and refusals before a call (e.g. `anchor_trigger_research_budget_exhausted:serp_query_ceiling`) |
| `organicResults` | organic results across all responses |
| `preliminaryScreening{screened,passed,rejected,rejectedByReason}` | **pre-screen** (no fetch): snippet screen (`generic_business_description`, `trigger_event_not_supported_by_snippet`, `missing_source_url`) |
| `sourceRetrieval{attempted,retrieved,failed,httpResponses,failedByReason}` | **actual page fetches** (only results that passed the screen): `httpResponses` separates an HTTP answer from no response; reasons like `source_page_inaccessible:http_403` |
| `evidenceExtraction{attempted,extracted,failed,failedByReason}` | `no_event_statement`, `facility_or_scope_unsupported`, `buyer_not_named`, `no_service_territory_location`, `multiple_locations`, `date_not_attached_to_event`, `event_date_missing`, `event_date_ambiguous`, `event_date_stale`, `event_date_not_current` |
| `candidatesProduced`, `inCycleDuplicates` | candidates and same-buyer repeats within the cycle |
| `qualification{evaluated,qualified,deferred,rejected,duplicates,rejectedByReason}` | **final qualification**: durable outcome (`deferred` = `inventory_pending`) |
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

Before dispatch, read-only (close the §2.1 candidate list):

```sql
SELECT payload->'structuredMission'->'triggerEventResearchBudget' AS budget
FROM acquisition_missions
WHERE tenant_id='10' AND id='mission_anchor_trigger_events_d4485c27a777a54f886d';

SELECT usage->>'cycleId' AS cycle, provider, operation, status, count(*) AS n,
       coalesce(sum(coalesce(estimated_usd, reserved_usd)),0) AS usd
FROM api_usage_events
WHERE tenant_id=10 AND usage->>'cycleId' IN ('moc_10_9b640756c8724381','moc_10_765a60a16f04feec')
GROUP BY 1,2,3,4 ORDER BY 1,2,3,4;

SELECT provider, paused, daily_request_limit, monthly_request_limit, daily_usd_limit, monthly_usd_limit
FROM api_spend_policies WHERE provider IN ('serpapi','google_places');
```

From the deployed application shell (one synchronous tenant-10 cycle; no heartbeat restoration; no retry):

```sh
cd /opt/render/project/src
node scripts/anchorTriggerEventProductionPreflight.cjs
node scripts/anchorTriggerEventBoundedDispatch.cjs
node scripts/anchorTriggerEventReconciliation.cjs --cycle-id ACTUAL_CYCLE_ID_FROM_DISPATCH
```

Require, from the saved JSON:

1. Preflight `ready=true`, exact mission and targeting hash, `$2` ceiling, `serpQueries 8`, zero Hunter/Prospeo/Bouncer, sending and durable scheduling disabled, `procurement.liveSearchEnv=false`, `authorizedResearchBudget.worstCase` recorded.
2. `scheduledTriggerWorkloads == providerCallsAttempted == researchFunnel.searchCalls` (8). Any shortfall must be explained by `providerCallsBlocked[].detail` / `searchFailures` — never silent. If it is less than 8, the detail names the limiting ceiling, which closes the six-call root cause.
3. `researchFunnel.accounting.accountable == true`. Read, in order: `searchFailures` (provider), `preliminaryScreening.rejectedByReason` (screen), `sourceRetrieval` (`attempted`, `httpResponses`, `failedByReason`), `evidenceExtraction.failedByReason`, `qualification`.
4. Reconciliation: `providerSpendFullyScoped == true`, cycle Serp calls ≤ 8 and cycle USD ≤ `$2`, no enrichment calls, no sends. Compare delivered organizations, pending inventory and the five category deficits to the prior snapshot.
5. Zero qualified buyers is a valid observation if the funnel accounts for every result; do not loosen qualification. Purchasing will remain at 0 of 8 until §2.4 is decided.
