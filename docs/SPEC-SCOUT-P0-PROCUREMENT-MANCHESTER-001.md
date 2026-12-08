# SPEC-SCOUT-P0-PROCUREMENT-MANCHESTER-001 — Manchester authoritative procurement source

Status: implemented, **inert**. The authority registry is unapproved (`APPROVAL.approved = false`), the Manchester
entry is `search_corroborated`, and the live lane stays behind `ANCHOR_PROCUREMENT_LIVE_SEARCH` + its preflight
block. Nothing here approves an entry, enables procurement or spends a provider call.

## Observed source structure (read-only retrieval, 2026-12-08)

- Host `www.manchesternh.gov` (City of Manchester, Purchasing Division, 475 Valley Street, (603) 624-6444).
- Landing/listing page `/Departments/Purchasing/Bid-Opportunities-and-Results`: HTTP 200, **server-rendered HTML**,
  no JavaScript needed. Heading "Bids - Current Opportunities"; one table (caption "Bid/RFP Information") with
  columns `Bid# | Description | Download PDF | Bid Opening | Addenda | Results`. There are **no per-bid HTML pages**.
- Every solicitation and addendum is a **text-layer PDF** under `/Portals/2/Departments/purchasing/<name>.pdf`
  (optionally `?ver=…`). Real documents seen: bid invitations (`Bid #: 2600056`, "prevailing time of the 9th day of
  December, 2026"), RFQs (`Bid No. 2600071`, `December 17, 2026 by 2:00pm`), RFPs (`RFP DB #2600053`, `RFQ #2600070`).
- Real extraction fragments words and digits ("Dec ember, 20 26", "2600 071", "December 1 7"), and RFQ schedules list
  other dates ("Questions due: December 10"); the reader is built around both.
- Captured fixtures: `test/fixtures/manchester/` (listing content pane, one bid-invitation PDF, one RFQ PDF).
- The listing keeps past-deadline rows (11/19 rows were still listed on 12/8), so **listing membership alone is not status**.

## What changed

| Piece | Behaviour |
|---|---|
| `services/anchorManchesterProcurement.js` | Table reader + row verifier. Reads only the table under the "Current Opportunities" heading with the exact six columns and caption; any drift fails closed. Preserves bid ID, description, document link(s), deadline text, addenda and Results cell. |
| `services/anchorProcurementDocuments.js` | Bounded retrieval: every hop validated against the registry (exact host + path pattern) and the network guard **before** the request; redirects not auto-followed; PDFs identified by `%PDF-` bytes; 3 MB PDF / 1.5 MB listing caps; 8 s fetch and 6 s processing timeouts; 12 pages max; no OCR, no browser; image-only PDFs refused (`pdf_no_text_layer`). Text extraction uses `pdfjs-dist` (legacy build) inside a dedicated **worker thread** (`anchorProcurementPdfWorker.js` → `anchorProcurementPdfText.js`) with an empty environment and heap limits; the 6 s limit is enforced by `worker.terminate()` (awaited), so a parser that never yields is killed, not merely abandoned. |
| Registry entry `manchester-nh` | `reader: 'manchester_bid_table'`, `listingPath`, `documentPathPattern` (`^/Portals/2/Departments/purchasing/[^/]+\.pdf$`). Still `search_corroborated`; production allowlist remains empty. |
| `anchorGovernmentProcurementLiveSearch.js` | A Serp hit on a Manchester-reader host (listing URL or a document URL) dispatches to the reader; a document hit resolves only to the row that links it. One bounded retrieval budget (8) per discovery call, memoized, shared by every hit. Verified rows become the same `toCandidate` records; the unchanged `qualifiesActivePurchasing` gate decides. |

Reused unchanged: the registry/authority check, `anchorProcurementNetworkGuard`, redirect validation, Eastern-time
helpers, the procurement sub-cap (`procurement_serp_subcap`, 2, inside the shared eight and $2), spend attribution,
allocation and qualification.

## Verification rules (all must hold; every gap fails closed)

1. Row is in the Current Opportunities table, has no Results entry, no closure wording (awarded, cancelled, postponed, extended…), and a unique bid number.
2. Description names a cleaning scope (janitorial / custodial / cleaning) — checked **before** any document is fetched.
3. Listing deadline parses to exactly one date; normalized to **America/New_York**. Past → rejected. Same day → needs an unambiguous clock time that has not passed (a bare "By 2:00" is `deadline_same_day_unverified`).
4. Exactly one solicitation PDF; filename bid number (if any) equals the row.
5. PDF letterhead issuer is the City of Manchester; the PDF's labelled bid number is exactly the row's (`document_id_mismatch` otherwise); no cancellation/award notice (standard "reserves the right to cancel" and "will be awarded to the lowest bidder" boilerplate is not closure).
6. Every bid-due statement in the PDF agrees with the listing date (and time when both state one); "questions due", site visits, interviews and issue dates are not bid-due dates.
7. The PDF's title block names janitorial / custodial / commercial cleaning.
8. **Place of performance** must be stated explicitly ("Place of Performance:", "Location of work:", "services shall be performed at …", "buildings located in …") in exactly one in-territory NH municipality. The issuer's letterhead or delivery address is never used (`place_of_performance_missing`; multiple → `…_multiple`; other town → `place_out_of_territory`).
9. Up to three addenda: each a readable official PDF bound to the same bid number, no closure wording, no conflicting due date; unreadable/unbound/over-limit → fail closed.

Output status evidence (`procurement.statusEvidence`): listing membership, deadline (date, time, zone), consistent
documents, addenda. `statusAuthority:'verified'` is only set when every rule passes.

## Tests

- `test/anchorManchesterProcurement.test.js` (offline): captured listing/PDF structures; positive control; negative controls for expired, results-posted, awarded, cancelled, id/deadline/time/issuer mismatch, non-cleaning, out-of-territory, missing/multiple place, addenda conflict/cancel/unbound/unreadable, same-day ET cutoffs, structure drift, unauthorized/private redirects, oversize, non-PDF, image-only, page limit, retrieval budget.
- `test/anchorManchesterProcurementPostgres.test.js`: canonical `runBoundedMaxOutboundControl` on disposable PostgreSQL with mocked network boundaries only — one verified solicitation reaches durable qualification; shared eight / sub-cap / $2 / immutable attribution / bounded retrievals asserted; the unapproved shipped registry spends and fetches nothing.

## Manchester-only registry approval proposal (NOT approved)

Proposed entry change, for a separate reviewed change that sets `APPROVAL.approved`:

- `manchester-nh`: `verification.status: 'verified'`
  - Ownership: official `.gov` host serving the City of Manchester site; Purchasing Division address/phone corroborated by an independent source.
  - Canonical host: `www.manchesternh.gov` (and `manchesternh.gov`).
  - Listing page: `/Departments/Purchasing/Bid-Opportunities-and-Results`.
  - Document pattern: `^/Portals/2/Departments/purchasing/[^/]+\.pdf$`.
  - Retrieval capability: demonstrated against captured structures (HTML table + text-layer PDFs).
- Everything else (NH DAS, other municipalities, school districts) stays out.

## Remaining blockers / limitations

1. **Approval**: registry approval and the live-lane enablement are separate operator decisions.
2. **Place of performance is conservative.** Manchester's real documents we captured do not carry a labelled place line; a custodial RFP that only says "39 City and School buildings" with no stated municipality is rejected (`place_of_performance_missing`). We have not seen a real Manchester janitorial solicitation to confirm the wording; the first real one should be reviewed before relying on yield.
3. **No cleaning solicitation is currently listed**, so the end-to-end path is demonstrated on production-shaped fixtures built from the captured structures, not a live cleaning bid.
4. **Discovery is Serp-mediated** (a `site:` query must surface the listing or a document); it deliberately does not fetch the listing without a query, so the two-query sub-cap and spend controls stay the only way in.
5. **Scanned/image-only PDFs, JavaScript-rendered pages and third-party platforms** are out of scope and refused.
6. **Production egress** to `www.manchesternh.gov` from the Render service was not tested here (this session reached it; production was not touched).
7. **New dependency** `pdfjs-dist@4.10.38` — see *Pre-merge review* below.
8. NH DAS remains deferred (blocked to automated clients); not investigated further.

## Pre-merge review (#1266)

**Dependency safety.** `npm audit` reports no advisory against `pdfjs-dist` or its optional `@napi-rs/canvas`; the 25 existing findings are in unrelated packages. The `package-lock.json` entry carries a sha512 integrity hash from the registry. Node: `engines` ≥ 20; CI runs Node 22 and the Docker base is `puppeteer:24`. A past pdf.js arbitrary-JS-execution advisory affected versions before 4.2.67 (its `isEvalSupported` path); 4.10.38 is later, but no advisory ID was independently verified for this exact version. Untrusted-PDF posture (tests assert it): `isEvalSupported:false`, `enableXfa:false`, `disableFontFace`, `useSystemFonts:false`, `useWorkerFetch:false`, `disableAutoFetch`, `maxImageSize:0`; pdf.js scripting lives only in its viewer and is never loaded, and an `/OpenAction /JavaScript` PDF is read as text with no execution. Extraction runs in an isolated worker thread with `env:{}` and heap limits (192 MB old generation).

**Resource enforcement.** The 6 s processing limit calls `worker.terminate()` and awaits it; a test spins a worker in `while(true)` and asserts the result is `pdf_processing_timeout`, the main event loop kept ticking and no worker handle leaked. A memory-hog worker is contained. The 8-retrieval cap is counted per HTTP request through a `beforeRequest` hook that runs before every hop: listing, solicitation PDFs, addenda, each redirect hop and failed (404) requests all consume budget, and a hop past the cap is refused before it is sent.

**CI coverage.** `Max orchestration` is skipped by the path-based planner: none of this PR's paths map to the `max` domain, and the `ci-workflows` / `npm-dependencies` escalation rules deliberately exclude it. Max-directed execution is covered by the `anchor-outbound` job, whose Manchester PostgreSQL test drives `runBoundedMaxOutboundControl` with the production successor mission and production limits (`cycleUsd` 2, `serpQueries` 8), asserting the shared eight, the 2-query procurement sub-cap, the $2 ceiling, attribution, and the allocation state (purchasing deficit consumed once, other categories untouched, batch size respected).
