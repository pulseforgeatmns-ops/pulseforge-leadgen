# SPEC-SCOUT-P0-PROCUREMENT-001 — Authoritative procurement verifier (Anchor, tenant 10)

Status: implemented, **inert**. Live procurement stays disabled (`ANCHOR_PROCUREMENT_LIVE_SEARCH` unset; preflight still blocks it) and the authority allowlist is **not approved**, so no page can verify until an operator approves the list and separately authorizes the lane.

Stacked on SPEC-SCOUT-P0-YIELD-001 (PR #1263): it reuses that PR's research funnel, scheduler and budget changes. Public-web acceptance does not depend on this work (§7).

## 1. Why

`active_purchasing_or_renewal` carries 8 of the 30 required organizations. The final gate (`qualifiesActivePurchasing`) accepts only `statusAuthority: 'verified'` and nothing in production produced it (YIELD-001 §2.4). This adds the one missing step — turning a retrieved **official** solicitation page into verified fields — without touching the gate.

## 2. What was added (and what was not)

| Reused unchanged | Added |
| --- | --- |
| SerpAPI discovery (`lib/serpapi`), page retrieval (`fetchTriggerSourcePage`), `qualifiesActivePurchasing` / `qualifiesByCategory`, budget admission, durable allocation, the research funnel | `config/anchorProcurementAuthority.js` (proposed allowlist, approval flag, sub-cap), `services/anchorProcurementPageVerifier.js`, live-lane wiring in `anchorGovernmentProcurementLiveSearch.js`, a procurement sub-cap in budget admission, slot accounting in the scheduler |

No new provider, table, migration, flag or mission change. The mission, its targeting hash, category allocations (8/7/5/5/5) and authorized limits are not modified (asserted in the canonical test).

## 3. Verification rules (`verifyProcurementPage`)

The authority check runs **before any fetch**. A result becomes a candidate only if **all** hold; each failure is a bounded reason.

1. Official URL is `https` on an allowlisted host (exact or subdomain). Not approved → `authority_allowlist_not_approved`; other host → `host_not_authoritative` (never fetched); `http`/garbage → `official_url_not_https`.
2. The page is actually retrieved with page text (`source_page_inaccessible:<http_NNN|insufficient_page_text|…>`; a script-rendered shell has no text and fails here).
3. Final URL equals the evidence URL (fragment/trailing slash ignored) and is still allowlisted (`final_url_mismatch`, `final_url_not_authoritative`).
4. **Explicit labelled fields only** (`Label: value` or label/value table rows). Nothing is read from the snippet, title, URL or host:
   * status — exactly open/active/posted (`status_not_stated`, `status_ambiguous` for conflicting labels, `status_closed` for awarded/cancelled/closed/expired, `status_not_explicitly_open`);
   * no page-wide closing language ("has been awarded", "notice of award", "no longer accepting", "bid period has closed") → `closed_marker_present`;
   * exactly one solicitation identifier (`solicitation_id_missing` / `_ambiguous`);
   * exactly one issuing organization, consistent with the domain when the allowlist entry declares an `issuerPattern` (`issuing_organization_missing`/`_ambiguous`, `issuer_not_consistent_with_domain`);
   * title in the gate's own scope — janitorial / custodial / commercial cleaning (`scope_not_janitorial_or_custodial`; generic "cleaning" is rejected exactly as the gate would);
   * exactly one submission deadline that is today or later (`deadline_missing`, `deadline_ambiguous`, `deadline_passed`);
   * place of performance names exactly one approved NH city **and** NH (`place_of_performance_missing`, `place_out_of_territory` incl. "Manchester, CT", `place_of_performance_multiple`).
5. Only then `statusAuthority: 'verified'`. The record then still passes through the **unchanged** final gate and durable allocation.

## 4. Proposed authority allowlist (needs operator approval)

`config/anchorProcurementAuthority.js` → `PROPOSED_AUTHORITIES`; inert while `APPROVAL.approved === false`. Approval is a reviewed code change setting `approved: true`, `approvedBy`, `approvedAt`.

| Host | Kind | Issuer must match | Note |
| --- | --- | --- | --- |
| `nh.gov` (+ subdomains) | state | — | State agencies, e.g. `das.nh.gov` |
| `manchesternh.gov` | municipal | `manchester` | City of Manchester |
| `nashuanh.gov` | municipal | `nashua` | City of Nashua |
| `mansd.org` | school district | `manchester` | Manchester School District |
| `sam.gov` | federal | — | **Likely unverifiable**: notices are largely script-rendered; static retrieval returns no text, so they are rejected `insufficient_page_text` rather than guessed. Operator may drop it to save a query. |

**Operator must confirm** each domain is the real issuer host, and **supply** the remaining approved territory issuers (Bedford, Londonderry, Hooksett, Auburn, Goffstown, Merrimack, their school districts). They were deliberately not guessed.

## 5. Procurement sub-cap

`PROCUREMENT_SERP_SUBCAP = 2` (also `MAX_QUERIES_PER_CYCLE` for the lane, previously 6). It is a limit **inside** the shared `serpQueries: 8` and `$2` cycle ceiling, never additional:

* admission: a third `procurement_serp_query` is refused `anchor_trigger_research_budget_exhausted:procurement_serp_subcap`; the total still cannot pass `serp_query_ceiling` / `cycle_usd_ceiling`; trigger queries keep the remaining six;
* scheduler: a live procurement workload occupies its two slots of the eight (`serpScheduling.serpSlotsUsed`), so the plan can never schedule more than eight calls; with the lane live, public-web `active_purchasing` workloads are deferred (`publicWebPurchasingDeferred`) because that category can only qualify through the lane. Lane off/unstated: scheduling is unchanged;
* an optional mission limit `procurementSerpQueries` may lower it (never above `serpQueries`); the mission is not modified.

Query templates are unchanged; the first two (`nh_state`, `sam_local_pop`) are used. If `sam.gov` is dropped from the allowlist the second query should be reordered to a municipal/school template — an operator decision.

## 6. Evidence (offline)

* `test/anchorProcurementPageVerifier.test.js` — 27 tests: inert-by-default, authority-before-fetch, final-URL rules, 20 negative controls (closed/awarded/cancelled/expired/ambiguous/missing fields/wrong scope/CT-vs-NH/out of territory/multiple places/closing language/snippet-only/JS shell), verified record passes the **unchanged** gate.
* `test/anchorProcurementVerifierPostgres.test.js` — canonical `runBoundedMaxOutboundControl` on disposable PostgreSQL, lane enabled and allowlist approved **in the test only**, official-style HTML fixtures: two solicitations (City of Manchester; NH DAS for Nashua) qualify durably as `delivered` with `statusAuthority: 'verified'`; awarded, expired-deadline, conflicting-status, Concord, redirected URL, duplicate solicitation, non-authoritative aggregator (never fetched), non-cleaning and a SAM script shell are each accountable rejections; 8 calls = 2 procurement + 6 trigger, ≤ $2; funnel `accountable: true`; mission/targeting hash/allocations/limits unchanged. With the allowlist unapproved the same cycle fetches no solicitation page and qualifies none.
* `test/anchorProcurementScheduling.test.js` — slot accounting and lane-off compatibility.
* Existing `anchorTriggerEvent*`, `anchorGovernment*`, `anchorAcqTarget002*` and `ciPlanPr*` suites: 221 pass, 0 fail. Three previously snippet-based tests were rewritten: a snippet now yields **no** candidate (accountable rejection), and the gate's refusal of a snippet-shaped candidate is asserted directly.

## 7. Independence and limits

* Public-web acceptance (YIELD-001) does not depend on this; with the lane off nothing here changes a cycle except that `serpScheduling` gains two observational fields.
* Verified-by-label means a page that does not label its fields (prose-only notices, PDFs, JS portals, vendor bid portals) is **not** verified. That is deliberate; coverage can grow only by adding reviewed hosts/labels.
* An official page is trusted as the issuer's statement; the verifier does not call the issuer.

## 8. Activation (not performed; each step needs separate authorization)

1. Operator reviews/edits the allowlist and sets `APPROVAL` in a reviewed change.
2. Confirm the sub-cap (2) and the query order.
3. Separately authorize removing the `anchor_procurement_live_search_enabled` preflight block and setting `ANCHOR_PROCUREMENT_LIVE_SEARCH=true`; run one bounded cycle and read `researchFunnel` (`searchCalls` = 8, `procurement_serp_query` = 2, procurement dispositions by reason, `qualification.qualified`).
