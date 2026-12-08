# SPEC-SCOUT-P0-DISCOVERY-INTELLIGENCE-001 — trigger-event discovery intelligence

Production cycle `moc_10_4affcbc99af01c97` (PR #1263 deployed): 8/8 SerpAPI queries ran, the funnel
was fully accounted, zero buyers qualified, zero enrichment, zero sends. Remaining blocker: what
is searched, and Google Places spend attributed to "unscoped window".

## 1. Audit — what exists and why the trigger path did not benefit

| Capability | Where | Used by trigger path? |
|---|---|---|
| Coverage plan (city × concept × source), Serp scheduler (deficit-ranked categories, least-searched city, one-query-per-city rounds) | `packages/scout/coverage/DiscoveryCoverageEngine.js`, `services/anchorTriggerEventResearchScheduling.js` | **Yes — reused** |
| Cycle research funnel, per-result dispositions | `services/anchorTriggerEventResearchFunnel.js` | Yes — reused, extended |
| Cycle budget admission + durable usage ledger (`api_usage_events`) | `services/anchorTriggerEventResearchBudget.js` | Yes — reused (also the yield memory) |
| Source-page investigation + strict extraction + qualification | `anchorTriggerEventSourceInvestigation/Observation/Qualification.js` | Yes — unchanged gate |
| Hypothesis / investigation planners, Market memory, provider capability registry | `packages/scout/{hypothesis,investigation,memory}`, `coverage/Hypothesis*` | **No** — they plan Places *business-evidence* investigations for relationship prospecting; they have no notion of dated buyer events. Not wired in (a parallel path would be a new architecture). |
| Tenant discovery memory / query checkpoints | `services/scoutTenantDiscoveryMemory.js`, `scoutQueryCheckpoints.js` | **No** — keyed to Places queries, not Serp trigger searches. |

Root causes:

1. `CATEGORY_QUERY_HINTS` were topic keywords (`compliance remediation`, `tenant improvement`,
   `custodial job posting`) — they name what vendors, contractors and job boards sell, not what a
   buyer reports. `VERTICAL_DISCOVERY_TARGETS` was passed along and never used in a query.
2. A search result was only ever judged against the category of the query that returned it.
3. No cross-cycle memory of what a search strategy produced (only *how often* it ran).
4. Public-web purchasing searches took shared slots with the procurement lane off.
5. Places attribution — see §6.

## 2–5. Corrections (smallest coherent change)

* **Buyer-event queries** (`buildCategoryQueryHints`): event phrasing as the public record reports it
  (`"opened a new"`, `"cited for"`, `"certificate of occupancy"`, `"unfilled custodial"`) × facility
  terms derived from the mission's own vertical tiers (only facility wording the unchanged grammar can
  admit), with vendor / contractor / job-directory exclusion operators, ≤ 3 hints per category,
  ≤ ~21 terms. Hints remain stable strings = the durable coverage key.
* **Snippet screen**: `vendor_advertising` (service-advert snippet with no attributable event) and
  `job_directory_listing` stop before any page fetch.
* **Cross-category recovery** (`investigateSerpHit`): the retrieved page — or a snippet that matches
  another category — is also evaluated, with the identical strict extraction and qualification,
  against categories whose mission deficit is still open (never active purchasing). The originating
  category is kept as provenance (`crossCategoryRecovery`, funnel `crossCategoryRecovery`).
* **Yield memory**: each Serp reservation records `usage.yield {organicResults, candidates,
  crossCategory}`; `loadTriggerGeographyCoverage` aggregates it. Within a city a strategy with
  ≥ 3 searches, results returned and zero candidates is demoted below untried/productive ones — never
  removed. City order, category deficit order and the eight-query cap are unchanged; a category whose
  hints are all barren is still researched (reported as `lowYieldDemoted`).
* **Procurement off**: public-web purchasing workloads are deferred (`purchasingPublicWebDeferred`)
  exactly as procurement workloads already were. The purchasing deficit/allocation is untouched and
  resumes with the authoritative lane (#1264 independent). Note for #1264: the generic gate path
  admits a *public-web* page with an attributable "is accepting bids for …" statement; that gate is
  intentionally unchanged here.

## 6. Places attribution — defect *and* enforcement gap

`utils/placesApi` always passes its own `settleApiCall`; `wrapSpendControl` only routed settlement
through the cycle scope when none was injected. Settlement went to the global `settleApiCall`, which
**replaces** `usage` — dropping `budgetScope/cycleId/targetingHash`. Reservations *were* admitted
under the cycle budget, but once settled a Places row no longer counted toward the cycle USD ceiling,
the Serp-headroom reserve or the per-operation caps, and surfaced as `unscopedWindowUsage`.
(Hunter/Bouncer used the same shape; blocked at cap 0 in this mission.)

Fix: a reservation taken by the cycle admission always settles with the admission's attribution
(`ownsReservation` / `scopedOutcome`), whatever transport was injected; and `settleApiCall` itself
preserves existing `budgetScope/cycleId/targetingHash` (defence in depth). Operations the cycle
budget does not authorize (geocode, autocomplete, find_place, prospeo/bouncer at cap 0) are refused
in scope, not run unscoped. A call made entirely outside the admission is still surfaced by the
reconciliation report (`providerSpendFullyScoped=false`).

## Tests

* `test/anchorTriggerEventDiscoveryIntelligence.test.js` — hints, screens, cross-category, scheduling.
* `test/anchorTriggerEventDiscoveryIntelligencePostgres.test.js` — canonical `runBoundedMaxOutboundControl`
  replay on PostgreSQL (vendors, contractors, job directories, stale/out-of-state/unnamed expansion,
  positive controls, cross-category expansion; multi-cycle yield demotion with geographic rotation).
* `test/anchorTriggerEventPlacesAttributionPostgres.test.js` — real Places client + real spend meter;
  5 of 6 tests fail against the pre-fix budget/ledger (including the cap-bypass test).

## Merge-readiness follow-up (review checklist)

1. **Attribution/ceiling.** `budgetScope/cycleId/targetingHash` are fixed at reservation and re-applied by `wrapSpendControl` and by the ledger's `settleApiCall` SQL, so success, HTTP-error, thrown-error and retry rows all keep them. Failed attempts occupy their operation cap and ceiling (no free retries). Serp reservations and Places spend share one `$` ceiling, with Serp headroom reserved. Tests: `anchorTriggerEventPlacesAttributionPostgres.test.js`.
2. **Cross-category recovery** uses the same extraction and unchanged qualification gate (freshness, NH geography, named buyer, supported facility). Alternates are only categories with `remainingCount > 0` (so hiring stays inside its 20% allocation, satisfied categories are never recovered) and never purchasing.
3. **Yield history** is loaded per tenant + mission + targeting hash. It only reorders hints inside a city (never removes a category or city) and ages out after `YIELD_EVIDENCE_WINDOW_DAYS` (30), so a demoted strategy is retried. Coverage counts remain all-time.
4. **Purchasing / #1264.** Public-web purchasing workloads are now always deferred (not only when the procurement lane is off); the purchasing deficit and allocation are untouched. This PR does not change purchasing qualification. For #1264: government purchasing must verify through the authoritative procurement source; private purchasing needs an authoritative buyer-issued notice with verified scope, identity, geography and current status; aggregators and snippets alone must never qualify.
