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

Authority is checked **before any fetch and again before every redirect hop**. A result becomes a candidate only if **all** hold; each failure is a bounded reason.

1. **Registry**: the registry is approved and the URL's host is one of an entry's **exact** hosts (no suffix/parent-domain match) and its path matches the entry's procurement `pathPatterns` (`authority_allowlist_not_approved`, `host_not_authoritative`, `path_not_procurement_page`). Only entries with `verification.status === 'verified'` count.
2. **Network safety** (`services/anchorProcurementNetworkGuard.js`): https only, no credentials, default port, no IP literal, no internal hostname (`official_url_not_https`, `url_credentials_forbidden`, `url_port_forbidden`, `ip_literal_forbidden`, `internal_hostname_forbidden`). At connect time every resolved address is checked, so a public-looking name resolving or rebinding to a private, loopback, link-local (incl. cloud metadata 169.254.169.254), CGNAT, multicast, NAT64 or mapped address is refused (`private_address_forbidden`).
3. **Redirects**: auto-follow is off (`maxRedirects: 0`). Each `Location` is resolved and validated against rules 1–2 **before it is requested**; a bad target is never contacted (`redirect_not_authoritative` with the cause in `detail`), at most 2 hops (`too_many_redirects`). The page actually read is the evidence URL.
4. The page has text (`source_page_inaccessible:<http_NNN|insufficient_page_text|…>`; a script-rendered shell fails here).
5. **Explicit labelled fields only** (`Label: value` or label/value table rows). Nothing is read from the snippet, title, URL or host:
   * status exactly open/active/posted (`status_not_stated`, `status_ambiguous`, `status_closed`, `status_not_explicitly_open`), and no page-wide closing language (`closed_marker_present`);
   * exactly one solicitation identifier; exactly one issuing organization, consistent with the entry's `issuerPattern`;
   * title in the gate's scope — janitorial / custodial / commercial cleaning;
   * exactly one deadline. **Same-day deadlines are ambiguous** (`deadline_same_day_unverified`) unless the page states an explicit clock time **and** an Eastern zone and that cutoff has not passed (`deadline_passed`). "Today" is the later of the Eastern and UTC dates, so a deadline is never accepted on the strength of the earlier calendar day;
   * place of performance names exactly one approved NH city and NH (`place_out_of_territory`, e.g. "Manchester, CT"; `place_of_performance_multiple`).
6. Only then `statusAuthority: 'verified'`, and the record still passes the **unchanged** final gate and durable allocation.

## 4. Authority registry (`config/anchorProcurementAuthority.js`)

Approval is a reviewed change setting `APPROVAL.approved`; entries count only when `verification.status === 'verified'` (issuer ownership, canonical host and procurement URL pattern each confirmed from the issuer's own site **and** an independent source). Exact hosts only. No third-party bidding or shared-hosting platform is approved. `sam.gov` is deferred.

**Current state: no entry is verified.** The verification session could not read issuer sites (the page-fetch tool's network path is separate from the environment allowlist, and a shell fetch was denied), so nothing was upgraded from a single search-engine observation.

| Tier | Entity | Candidate host(s) | Status | What is missing |
| --- | --- | --- | --- | --- |
| 1 State | NH DAS Bureau of Purchase and Property | `das.nh.gov` (`/purchasing/`), `apps.das.nh.gov` (`/bidscontracts/`) | unverified | fetch both; confirm nh.gov links to them; capture a solicitation detail URL and its field labels |
| 2 Municipal | Manchester | `www.manchesternh.gov` `/Departments/Purchasing/` | search_corroborated | page fetch + independent directory |
| 2 | Londonderry | `www.londonderrynh.gov` `…/bids…` | search_corroborated | same |
| 2 | Goffstown | `www.goffstownnh.gov` `/Bids.aspx` | search_corroborated | same |
| 2 | Merrimack | `www.merrimacknh.gov` | unverified | HTML solicitation page pattern (search shows only PDFs under a shared CivicPlus file path) |
| 2 | Auburn | `www.auburnnh.us` (note `.us`) | unverified | same |
| 2 | Hooksett | `www.hooksett.org` | unverified | current canonical host (older bids sit on `cmsarchive.civicplus.com`, **not** approved) |
| 2 | Bedford | — | pending | official host not confirmed |
| 2 | Nashua | — | pending | official host not confirmed; bids appear on `bidexpress.com` (**not** approved) |
| 3 School | Manchester, Bedford (SAU 25), Londonderry (SAU 12), Hooksett/Auburn (SAU 15), Goffstown (SAU 19), Nashua, Merrimack (SAU 26) | — | pending | host, SAU membership and bids page for each; none guessed |

Because the lane is inert without a verified registry, this is safe to merge as-is: nothing can verify and no query is spent.

**Real-page caveat:** the verifier reads generic labels (`Solicitation Number`, `Status`, `Closing Date`, `Place of Performance`, …). Real issuer pages may label fields differently (e.g. "Bid Number", "Department", no place of performance). Per-issuer label sets must be confirmed from fetched pages before activation; until then a non-matching page is rejected, not guessed.

## 5. Procurement sub-cap and query priority

`PROCUREMENT_SERP_SUBCAP = 2` (approved), inside the shared eight and $2:

* admission refuses a third `procurement_serp_query` (`procurement_serp_subcap`); the scheduler counts the procurement workload as its two slots; with the lane live, public-web purchasing workloads are deferred (they cannot qualify);
* the lane is scheduled **only when an approved, verified registry exists**; without one it makes no query, spends nothing and its slots go to trigger research;
* queries are built from the verified registry hosts in priority order — 1 NH state, 2 municipal, 3 school districts/institutional (`buildProcurementTemplates`) — and restricted with `site:` to those hosts. The two-query cap runs state then municipal; school districts run only if the cap is raised or a tier is empty. SAM.gov is removed from the query set.

## 6. Evidence (offline)

* `test/anchorProcurementPageVerifier.test.js` — 30 tests: shipped registry inert and exact-host only; authority/path/IP/credential/port checks before any fetch; **redirect targets validated before they are requested** (vendor mirror, look-alike host, http downgrade, metadata IP, private IP, localhost, non-procurement path; hop limit; valid same-issuer redirect followed); private-address classification incl. mapped/NAT64 and a real connect-time `localhost` refusal; 20 field negatives; closing language; **same-day deadline matrix** (date only, time without zone, zone without time, passed cutoff, valid future cutoff, Eastern-evening rollover); tier-ordered queries.
* `test/anchorProcurementVerifierPostgres.test.js` — canonical `runBoundedMaxOutboundControl` on disposable PostgreSQL (test registry, lane enabled in the test only): two official solicitations qualify durably; awarded, expired, conflicting, Concord, vendor-mirror and private-address redirects (never requested), duplicate, aggregator (never requested), non-cleaning and a script shell are accountable rejections; 8 calls = 2 procurement (state then municipal) + 6 trigger, <= $2; every procurement request had redirects off and the private-address guard on; mission/hash/allocations/limits unchanged. With no verified registry the lane is not scheduled, makes no query and fetches nothing.
* `test/anchorProcurementScheduling.test.js`, and the existing `anchorTriggerEvent*`, `anchorGovernment*`, `anchorAcqTarget002*`, `ciPlanPr*` suites.

## 7. Independence and limits

* Public-web acceptance (YIELD-001) does not depend on this; with the lane off nothing here changes a cycle except that `serpScheduling` gains two observational fields.
* Verified-by-label means a page that does not label its fields (prose-only notices, PDFs, JS portals, vendor bid portals) is **not** verified. That is deliberate; coverage can grow only by adding reviewed hosts/labels.
* An official page is trusted as the issuer's statement; the verifier does not call the issuer.

## 8. Activation (not performed; each step needs separate authorization)

1. Complete independent verification for each registry entry (§4 "What is missing"), including the per-issuer field labels; set those entries' `verification.status` to `verified` with the evidence URLs.
2. Operator approves the registry (`APPROVAL`).
3. Separately authorize removing the `anchor_procurement_live_search_enabled` preflight block and setting `ANCHOR_PROCUREMENT_LIVE_SEARCH=true`; run one bounded cycle and read `researchFunnel` (`searchCalls` = 8, `procurement_serp_query` = 2, procurement dispositions by reason, `qualification.qualified`).
