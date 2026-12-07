# PENNY-GADS-008 — Acquisition Attribution Integrity

Status: implemented on a branch, not merged and not deployed. Builds on
SPEC-PENNY-GADS-005 (`docs/SPEC-PENNY-GADS-005-FIRST-PARTY-ATTRIBUTION.md`).
Penny stays analytical and recommendation-only. This change makes no
advertising mutation, changes no outbound execution, backfills no data and
expands no agent permissions.

## 1. Architecture findings (before this change)

| Area | Finding |
|---|---|
| Capture (`lib/walkthroughAttribution.js`, Anchor site JS) | GCLID, GBRAID, WBRAID, all five UTM fields and `campaign_id` were already captured as strings. Missing: the `{campaignid}` aliases (`campaignid`, `gad_campaignid`), any landing timestamp, scope and confidence. |
| Client merge (commercial page, `sessionStorage`) | Two paid clicks were merged field by field, so the "original" could mix one click's GCLID with another's campaign. |
| Client merge (residential pages, `localStorage` with a 90-day TTL) | `Object.assign({}, incoming, existing)`: a first organic visit beat a later paid click, and later clicks filled gaps in the original. |
| Prospect mirror (`mirrorAttributionToProspect`) | `acquisition_metadata || {attribution: record}` replaced the original on every repeat submission. |
| Opportunity snapshot | Written once at admission; no code updates `opportunities.attribution_metadata` afterwards (now enforced by a structural test). |
| Read model | First walkthrough as the original, plus campaign-deterministic only with a stored numeric id: both sound. Day boundaries were UTC, while Google's `segments.date` is account-local. |
| Gate2 adapter | `campaign.status IN ('ENABLED','PAUSED')` dropped REMOVED campaigns from historical spend, and there was no account-level total to reconcile against. |
| Revenue chain | `revenue_jobs` and `revenue_outcomes` copy source and status from the opportunity. There is one customer and revenue model and no competing one. |

## 2. What changed

### Capture
- Campaign-id parameters, in precedence order: `campaign_id`, `campaignid`,
  `gad_campaignid`. An unsubstituted `{campaignid}` is ignored. `campaign_id_param`
  records which parameter was used. A non-string id is dropped, never coerced.
- A Google campaign id is `^[1-9][0-9]{4,19}$`, the same shape the read model
  accepts. A 20-digit id survives exactly.
- `landed_at` is the client landing time. The server accepts it only if it is
  at most 5 minutes in the future and at most 90 days old; otherwise
  `acquired_at` is the submission time and the basis says so.
- `normalized` gains:
  - `attribution_scope`: `deterministic_campaign`, `deterministic_channel`, `inferred` or `unknown`;
  - `attribution_confidence`: `high` with a click id, `medium` with paid UTMs only, `low` if inferred, `none`;
  - `campaign_id` (only for `deterministic_campaign`), `campaign_id_valid`, `campaign_evidence`, `click_id_type`;
  - `acquired_at` and `acquired_at_basis`;
  - `touch_role: 'original_acquisition'`.
- Client merge, on all three Anchor pages: the first paid touch is kept whole,
  paid beats organic, and later clicks never fill in fields.

### Continuity
- Prospect: the first `acquisition_metadata.attribution` is permanent. Later
  submissions are appended to `acquisition_metadata.attribution_touches` with
  `touch_role: 'subsequent_touch'`. The list keeps the newest 20. This happens in
  one atomic, tenant-bound UPDATE. `acquisition_source` is still COALESCE.
- Opportunity snapshot (insert-once): copies the new normalized fields and
  `campaign_id_param` / `landed_at` when present. Absent fields are not invented.
- Job, outcome and payment continue to resolve through the opportunity. The
  read model exposes `attribution.originalAcquisition`, with basis, evidence id,
  `acquiredAt` and `capturedAt`.

### Integrity
- `attributionClass` on every record and ledger row, plus `byAttributionClass`
  aggregates:
  - `deterministic_campaign` requires a deterministic channel and a stored Google campaign id;
  - `deterministic_channel`;
  - `inferred`, which includes campaign-name matches;
  - `unknown`.
- Campaign names alone are never deterministic campaign attribution.
- Milan stays `deterministic_channel` on Google Ads.

### Temporal
- Reporting time zone: the Google Ads `customer.time_zone`, else
  `clients.timezone`, else UTC. The source is disclosed in
  `window.timeZoneSource` and `reportingTimeZone`.
- Stored timestamps are never rewritten. Only the day a timestamp is counted in
  changes.
- Date-only values and exact UTC-midnight instants are operator-entered calendar
  dates (receipt `effectiveAt`, lifecycle effective dates) and keep their date.
- The default window's "today" is the reporting zone's today. Windows are inclusive.
- Date bases are labelled separately (`window.dateBases`):
  - `ad_interaction_date`: Google `segments.date`;
  - `ad_conversion_date`: `conversions_by_conversion_date`;
  - `first_party_lifecycle_date`;
  - `payment_collection_date`.

### Historical economics
- `readGoogleAdsGate2PlatformEvidence({ campaignScope: 'historical' })` is
  opt-in. Only the Penny workspace uses it, so other consumers are byte-identical.
  It does three things:
  - includes REMOVED campaigns;
  - reads `customer.time_zone`, the currency, account totals (cost, impressions,
    clicks, conversions, all conversions) and conversion-date conversions;
  - treats each extra read as best-effort (`partialFailures`).
- `campaignPerformance.scopes` holds `historical`, `currentOperational`
  (ENABLED), `optimizationEligible` (ENABLED + PAUSED) and `removed`. Each
  campaign row carries `currentlyOperational` / `optimizationEligible`.
- `campaignPerformance.accountReconciliation` (also on `platform`) compares the
  account totals with the historical campaign sum. Spend is compared in whole
  cents and conversions to 1/1000. The result is `RECONCILED`, `MISMATCH`
  (listing each field) or `UNAVAILABLE`, which is never presented as reconciled.

## 3. Contract versioning

| Contract | Version | Change |
|---|---|---|
| `penny_acquisition_object_v1` (workspace objects) | **unchanged** | Additive only: same ids, types and v1 fields. New fields are `attributionClass`, `scopes`, `accountReconciliation` and the campaign flags. |
| `penny_acquisition_workspace_v1` | unchanged | Adds `readModel`, `specRevision`, `reportingTimeZone`, `byAttributionClass` and `sourceAvailability.tenantTimeZone`. |
| Read model | `penny_first_party_acquisition_v1` → **`_v2`** | Semantics changed: counted day = reporting zone, not UTC. `readModelCompatibleWith: ['penny_first_party_acquisition_v1']` because the shape is a superset. `spec` stays `SPEC-PENNY-GADS-005`; `specRevision: 'PENNY-GADS-008'`. |

## 4. Migration requirements

None. All new data lives in existing JSONB columns:
- `agent_actions.payload`;
- `prospects.acquisition_metadata`;
- `opportunities.attribution_metadata`.

`clients.timezone` already exists; it is read only if present, and its absence
is disclosed. No production data is backfilled; historical records keep exactly
what they have.

## 5. Tracking configuration requirements (operator, in Google Ads, not done here)

1. Keep auto-tagging on (GCLID / GBRAID / WBRAID).
2. Add the account-level (or campaign-level) **final URL suffix**
   `campaign_id={campaignid}`. The site also accepts `campaignid` and Google's
   own `gad_campaignid`.
3. Optional: `utm_source=google&utm_medium=cpc&utm_campaign={_campaign}` for
   human-readable names. Names are never used as deterministic campaign evidence.
4. Publish the updated `sites/anchor-cleaning` pages to the separate
   `anchor-cleaning` repository (see `deploy/anchor-cleaning-pages/DEPLOY.md`).
   Until then the live site keeps the old merge and does not send `landed_at`
   or the aliases.

## 6. Tests

`packages/penny-paid-acquisition/tests/specPennyGads008AttributionIntegrity.test.js`
has one describe per acceptance category (1–15). It includes:
- a disposable-PostgreSQL test of the real prospect-mirror SQL; it fails rather
  than skips under `CI`;
- the three Anchor page scripts executed in a `vm` sandbox;
- a structural test that `opportunities.attribution_metadata` is never updated.

## 7. Limitations

- An event whose stored instant is exactly `00:00:00.000Z` is treated as a
  calendar date. A real event at that instant (19:00 or 20:00 New York the
  previous day) would be counted one day later.
- Account and tenant time zones can differ. The default "today" uses the tenant
  zone; counting uses the account zone once platform evidence arrives.
- `conversions_by_conversion_date` is reported as an account total. Per-campaign
  conversion-date figures are not read.
- The site changes take effect only after the separate site repo sync.
- `utm_medium` / `utm_source` alone still count as a paid signal in the
  client merge (unchanged behaviour). An `utm_medium=organic` link is treated
  as a touch to keep.
