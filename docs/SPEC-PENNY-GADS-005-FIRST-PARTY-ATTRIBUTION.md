# SPEC-PENNY-GADS-005 — First-Party Revenue Attribution + Visual Acquisition Workspace

> Naming note: `specPennyGads005Gate2*.test.js` is the earlier Gate 2 audit. This
> increment uses the files listed below; tests are `specPennyGads005FirstPartyAttribution`
> and `specPennyGads005AcquisitionWorkspace`.

## What it is

Penny's first Living Workspace surface. It joins Google Ads **platform** evidence
with Pulseforge **first-party** acquisition, lifecycle and revenue evidence, and
keeps them as separate measures with their source on every number.

| Piece | File |
|---|---|
| Canonical read model (pure) + READ ONLY loader | `packages/penny-paid-acquisition/firstPartyAcquisitionReadModel.js` |
| Workspace composition (objects) | `packages/penny-paid-acquisition/acquisitionWorkspace.js` |
| Data API + page (GET only) | `routes/pennyAcquisitionWorkspace.js`, mounted from `routes/commandDeck.js` |
| Render-only UI | `public/penny-acquisition/{index.html,workspace.css,workspace.js}` |

`GET /penny/acquisition` · `GET /api/v1/penny/acquisition-workspace?start=YYYY-MM-DD&end=YYYY-MM-DD` (or `?days=N`).
Roles: admin/manager (active workspace, may pass `client_id`), viewer (own tenant only, fail-closed).

## Sources (all `WHERE client_id = $1`, one `BEGIN TRANSACTION READ ONLY`)

`agent_actions` (walkthrough_request) · `opportunities` · `revenue_jobs` · `revenue_payments` ·
`revenue_outcomes` · `revenue_events` (opportunity stage events) · `operator_outcome_receipts`
(confirmed; step provenance) · `customers` / `prospects` (display label only).
Platform: `readGoogleAdsGate2PlatformEvidence` for the same window (campaigns + daily series).

## Rules

- **Platform ≠ first-party.** Google platform conversions are reported beside, never
  instead of, Pulseforge outcomes (and vice versa).
- **Subject identity:** prospect → customer → opportunity. Jobs/outcomes/payments are
  de-duplicated by id (outcomes also by job), so revenue cannot be double-counted.
- **Attribution scope:** `campaign_deterministic` (deterministic Google channel + stored
  numeric Google campaign id), `channel_deterministic`, `campaign_inferred` (utm_campaign
  exactly matches a platform campaign name, or a campaign id on an inferred channel),
  `channel_inferred`, `non_google`, `unattributed`. Primary measures use deterministic
  scopes only; inferred is reported separately; nothing is allocated proportionally.
- **Event dates:** captured = walkthrough created_at; qualified/quoted/booked = receipt
  effective date, else revenue_events, else revenue_jobs (booked), else derived; completed =
  job actual_end; paid / collected = payment received_at. Booked revenue is dated by the
  booked effective date (Milan: 2026-11-11, not the 2026-12-05 confirmation).
- **Stage evidence:** `OBSERVED`, `DERIVED_FROM_CONFIRMED_OUTCOME` (receipt step), or
  `DERIVED_FROM_LATER_STATE` (dated by the later stage).
- **Money:** booked, completed (delivered) and collected are separate; collected is net
  of refunds and comes from payments. Ratios with zero/unavailable denominators are
  `{ value: null, status: 'UNAVAILABLE' }`; partially unknown revenue makes ROAS unavailable.
- **Read-only:** no Google Ads mutation, no DB writes, GET routes only.

## Known gaps

- Campaign-level attribution needs `campaign_id` captured on the walkthrough (e.g. a
  `{campaignid}` ValueTrack in the final URL). Milan has none, so it is channel-scoped.
- Platform dates are Google account-timezone `segments.date`; first-party dates are UTC days.
- Stage dates for non-ingested opportunities come from `revenue_events` wall-clock time.
- `resolveAdAccountsForClient` still runs its idempotent `ensureAdAccountsSchema` (pre-existing).
- Layout persistence is per browser (localStorage), not a shared server-side workspace.
