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

### Paid evidence (final review B)
- Paid acquisition evidence means an ad click identifier (`gclid`, `gbraid`,
  `wbraid`, `oppref`, `opref`) or an explicit paid medium (`cpc`, `ppc`, `cpm`,
  `cpv`, `paid*`, `display`).
- None of these alone is paid evidence:
  - a UTM source;
  - a campaign name;
  - a non-paid medium (email, organic, social, referral);
  - a bare campaign or ad id.
- `utm_source=chatgpt(.com)` / `openai` without a paid medium is `referral`
  (inferred). ChatGPT tags organic answer links this way.
- The same rule runs in `lib/walkthroughAttribution.js` and in all three Anchor
  pages; a parity test compares them on the same inputs.
- Every stored client touch is one coherent visit:
  - the first paid touch is kept whole;
  - a paid touch replaces an earlier non-paid visit whole;
  - otherwise the first visit is kept whole.
- Campaign id aliases that disagree set `campaign_id_conflict: 'true'`. The claim
  then never becomes campaign-level, at capture or in the read model.
- Capture records `campaign_verification: 'captured_claim_unverified'`. The read
  model adds `campaignVerification`:
  - `verified_in_linked_account`;
  - `claim_not_found_in_linked_account`;
  - `claim_unverified_platform_unavailable`;
  - `no_campaign_claim`.
- `attributionClass: deterministic_campaign` requires `verified_in_linked_account`.
  An unverified claim stays `deterministic_channel`; its campaign id is kept,
  not erased.

### Continuity
- Prospect: the first `acquisition_metadata.attribution` is permanent. Later
  submissions are appended to `acquisition_metadata.attribution_touches` with
  `touch_role: 'subsequent_touch'`. The list keeps the newest 20. This happens in
  one atomic, tenant-bound UPDATE. `acquisition_source` is still COALESCE.
- Opportunity snapshot (insert-once): copies the new normalized fields and
  `campaign_id_param` / `landed_at` when present. Absent fields are not invented.
- Job, outcome and payment resolve through the opportunity. Customer → prospect
  links are taken from canonical rows (an opportunity or outcome naming both).
  Repeat work that names only the customer joins the original subject, without
  copying attribution. A customer linked to two prospects is not merged; the
  count is in `integrity.customerProspectLinksAmbiguous`.
- The read model exposes `attribution.originalAcquisition`, with basis, evidence
  id, `acquiredAt` and `capturedAt`.
- Later walkthroughs are subsequent touches, never attribution candidates.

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
- Date semantics come from the originating field and its provenance, never from
  the clock value alone (final review A). Each stage and money value carries
  `dateSemantics`:

  | Source | Semantics |
  |---|---|
  | `agent_actions.created_at`, `revenue_events.occurred_at`, `opportunities.created_at`, `revenue_jobs.created_at/updated_at`, `revenue_payments.created_at`, receipt `confirmedAt` | `event_instant`: always converted, including a value at exactly 00:00:00Z |
  | Receipt `effectiveAt` (the operator date input, persisted as `YYYY-MM-DDT00:00:00Z`) | `operator_calendar_date`: keeps the entered day. A value carrying a time of day is an explicit instant. |
  | `revenue_jobs.scheduled_start/actual_end`, `revenue_outcomes.occurred_at` for a job a confirmed receipt created or completed (`receipt_json.after.jobId`, step `entityIds`) | `operator_calendar_date` (same rule) |
  | `revenue_payments.received_at` named by a receipt's `record_payment` step (`entityIds.paymentId`, or the job plus the same effective instant) | `operator_calendar_date` |
  | `revenue_payments.received_at` with a non-`manual` provider or an `external_payment_id` | `event_instant` |
  | Any other job / payment / outcome date stored at exactly 00:00:00Z (manual, no linking receipt) | `legacy_ambiguous_date`: counted on its stored date, no time of day invented, listed in `integrity.dateSemantics.legacyAmbiguousSubjects` |
  | The same fields with a time of day | `event_instant` |

- The default window is resolved in the Google Ads account's zone, which is read
  first (`readGoogleAdsAccountIdentity`, before any metric). If it cannot be
  read, both the window and the counting use the tenant zone, never a mix.
  Windows are inclusive.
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

## 5. Tracking configuration requirements (operator, in Google Ads)

> **Status (2026-12-07): done by the operator and verified. See §9.**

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

- Legacy manual job or payment dates at exactly 00:00:00Z with no linking receipt
  are genuinely ambiguous. They are counted on their stored date and disclosed,
  not resolved.
- Campaign verification uses the linked account's evidence for the reporting
  period. A campaign with no activity in the period (for example, a click before
  the window) shows as `claim_not_found_in_linked_account` even if it exists.
- `conversions_by_conversion_date` is reported as an account total. Per-campaign
  conversion-date figures are not read.
- The site changes took effect when `anchor-cleaning` `34eab5e` was published (§9).
- Paid leads that landed before the suffix went live carry no `campaign_id` and stay
  channel-level. There is no backfill.

## 8. Unrelated pre-existing test failure

`test/walkthroughRoutes.test.js` › `Anchor homepage ads contract` › `exposes
clickable phone and email contact paths` fails on the base commit `29a2c60`
without this change. It asserts `Call/Text: (603) 420-2430` and a "Greater
Manchester, New Hampshire … janitorial service" footer line. The page says
`Call/Text (603) 420-2430` and has no such footer. The assertion came in #1127;
the page copy predates it. Lean CI runs this file with
`--test-name-pattern='walkthrough'`, which does not select that test.

## 9. Activation evidence (recorded 2026-12-07)

### 9.1 Anchor website (`goanchorcleaning.com`)
- `pulseforgeatmns-ops/anchor-cleaning` `main` fast-forwarded `fff6692` to
  `34eab5edec5d4f82b9db1d4fae378dc88458344b`. The change is the reviewed
  attribution-only patch: 3 files (`index.html`, `residential/index.html`,
  `residential/one-time/index.html`), +57/-22.
- All three production pages serve the updated logic (`ATTRIBUTION_PAID_MEDIUM`,
  `campaign_id_conflict`, `landed_at`, `gad_campaignid`). Outside the attribution
  block they match the previous live pages. HOLIDAY40 (ends 2027-01-10), the
  navigation CSS and the submit handler are unchanged.
- The production-served attribution code passed 24/24 behaviour checks on each page;
  the previous version failed 12/24 and 8/24.
- Sandboxed browser landings on the production pages, with no submissions
  (0 POST requests): `?gclid=...&campaign_id=24371561008` stored `campaign_id`,
  `gclid`, `landed_at`, `campaign_id_param`; a disagreeing `gad_campaignid` set
  `campaign_id_conflict`; `utm_source=google` alone stored no paid evidence.

### 9.2 Google Ads tracking (operator-applied, operator-verified)
Account 4171164743, residential search campaign 24371561008. Reported by the
operator; Claude had no Google Ads write access and made no change.

| Item | Before | After |
|---|---|---|
| Account final URL suffix | empty | `campaign_id={campaignid}` |
| Auto-tagging | enabled | enabled (unchanged) |
| Tracking template | empty | empty (unchanged) |
| Campaign, ad group (3) and ad (4) overrides | none | none, so the account suffix is inherited everywhere |

Google Ads tracking tests passed all four samples. They substituted campaign ID
24371561008 and resolved the landing pages. No live ad was clicked.

Rollback: clear the account final URL suffix (previous value was empty).
Auto-tagging stays on.

### 9.3 What this does not prove yet
No genuine paid click carrying `campaign_id` has reached the server. Penny's
`verified_in_linked_account` / `deterministic_campaign` for new leads is
unobserved in production until one arrives, and an uncorroborated claim does not
count as acceptance. See §10.

## 10. Production attribution lifecycle verification plan

Two evidence classes are kept apart. Only class B can close acceptance.

| Class | Source | Allowed to prove | Never allowed to |
|---|---|---|---|
| A. Controlled synthetic | Sandbox browser, offline harness, read-only queries | The mechanism: capture, payload shape, classification, read-model rules | Appear in acquisition metrics, count as acquisition, or close acceptance |
| B. Genuine paid acquisition | A real visitor who clicked a real ad, then a real submission | The lifecycle end to end | Be created, prompted or simulated by us |

### 10.1 Prohibitions (both classes)
No live ad click, no synthetic production prospect, no production POST to
`/api/public/walkthrough`, no Google Ads conversion upload or conversion-action
change, no outbound send, no database write, no backfill.

### 10.2 Class A: done or runnable without production side effects
| # | Check | Status |
|---|---|---|
| A1 | Production pages serve the 008 logic; unrelated content unchanged | Done (§9.1) |
| A2 | 24 behaviours on the served code (aliases, click IDs, paid classification, conflict, first-paid-touch) | Done |
| A3 | Sandbox landing stores the attribution record, no POST | Done |
| A4 | Offline server parity: the test suite posts the captured shape into the intake handler with the DB stubbed and asserts payload, `campaign_verification: captured_claim_unverified` and the stored `acquisition_metadata.attribution` | Repo tests |
| A5 | Read model with a fixture ledger: `deterministic_campaign` only when the campaign exists in the linked account for the period | Repo tests |
| A6 | Operator read-only SQL: no prospect in the last 7 days has `attribution.landed_at` unless it came through the new site | Run after first lead |

### 10.3 Class B: acceptance on the first genuine paid lead
Trigger: a real paid lead arriving after 2026-12-07 (the suffix is live). We do
not wait on it, create it or influence it. Until one arrives, acceptance stays
open for this item.

| # | Check (read-only) | Pass when |
|---|---|---|
| B1 | Prospect `acquisition_metadata.attribution` | Has a click ID, `click_id_type`, `campaign_id` = `24371561008`, `landed_at`, `campaign_id_param`, no `campaign_id_conflict` |
| B2 | Intake `agent_actions` payload | Carries the same fields; `campaign_verification` = `captured_claim_unverified` |
| B3 | Penny workspace row for that prospect | **Corroborating pass:** `campaignVerification` = `verified_in_linked_account` and `attributionClass` = `deterministic_campaign`. **Expected but not accepting:** `claim_not_found_in_linked_account` (the campaign had no activity in the reporting window). That is the correct, fail-safe result under reporting-period activity semantics, but it does **not** satisfy campaign-level attribution acceptance (see 10.3.1) |
| B4 | Scope tables | **Corroborating pass:** the lead appears under campaign 24371561008 as `deterministic_campaign`. An uncorroborated claim stays at channel level and does not satisfy this check |
| B5 | Reporting window | `landed_at` and the account-timezone day agree |
| B6 | Earlier leads | Unchanged: no backfill, Milan still channel-level on 2026-11-11 |
| B7 | Governance | No outbound, no new external-action claims, `enabled_agents` unchanged |

### 10.3.1 Acceptance gates for the first genuine paid lead
The checks split into two gates so an expected, fail-safe result is never mistaken for acceptance:

| Gate | Checks | Passes when |
|---|---|---|
| Capture and integrity | B1, B2, B5, B6, B7 | Every one passes. The captured record is complete, dated correctly, earlier leads are unchanged and governance is unchanged. |
| Campaign-level attribution | B3, B4 | The claim is **corroborated** (`verified_in_linked_account`, `deterministic_campaign`). |

- If the lead passes the capture gate but the claim is uncorroborated, record the result as **captured, uncorroborated**. The campaign-level gate stays **PENDING**. GADS-008 production acceptance stays open.
- Corroboration needs no new lead. Verification is computed when the workspace loads, from the stored claim and the linked account's evidence for the reporting period. Re-run B3 and B4 with a reporting window that includes the click date, once the linked account shows activity for that campaign in that window. The claim must still be present and unchanged, and nothing is backfilled or edited.
- An uncorroborated claim is never promoted, and a campaign name or UTM label is never accepted in its place.

### 10.4 Remaining acceptance requirements
1. First genuine paid lead passes the capture gate (B1, B2, B5, B6, B7) **and** the campaign-level gate (B3, B4: corroborated). An uncorroborated claim leaves the campaign-level gate **pending**. **Open.**
2. GADS-005 authenticated browser checks (B1 to B7 in the earlier plan). **Open, operator.**
3. Check 11g: historical outbound flag-value comparison. **Open, UNVERIFIED by design.**
4. Check 8e closed as reconciled on reporting-period activity semantics. **Closed.**
5. Wording: `claim_not_found_in_linked_account` overstates a zero-activity campaign. **Proposed for 009**, no change now.
6. Site and monorepo drift (holiday content, navigation CSS, sync script omits `residential/one-time/`). **Open follow-up**, separate change.
