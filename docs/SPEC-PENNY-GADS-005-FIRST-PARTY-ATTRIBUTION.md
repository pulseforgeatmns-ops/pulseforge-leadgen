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
- **Read-only:** no Google Ads mutation, no DB writes, GET routes only. The load path
  opens two dedicated `BEGIN TRANSACTION READ ONLY` transactions (first-party bundle and
  Google Ads account lookup), so PostgreSQL refuses any write. Account lookup uses
  `resolveAdAccountsForClientReadOnly` (`accountResolution.js`): same tenant scoping and
  row shape as `resolveAdAccountsForClient`, but no `ensureAdAccountsSchema`
  (`CREATE TABLE IF NOT EXISTS` / `ALTER TABLE … ADD COLUMN IF NOT EXISTS`). An absent table
  or `client_id` column reads as "no linked account". The other Google Ads consumers
  (collector, Gate 6/7 audits, operator brief, readiness) are unchanged. The Gate 2 platform
  read is HTTP only. Regression test: `tests/specPennyGads005ReadOnlyBoundary.test.js` records
  every statement of the default load path and fails on any mutating statement or any
  statement outside a READ ONLY transaction. A negative control proves it catches the
  legacy ensure.

## Living Workspace boundary

This page is one renderer of the objects. It is not the canonical workspace.

- **Identity:** each object has a stable `id` (`OBJECT_IDS`) and `type` (`OBJECT_TYPES`),
  independent of data and renderer. Canonical Explore / Focus / Spatial views and Max
  address objects by `id`.
- **Data contract:** `{ id, type, contract: 'penny_acquisition_object_v1', title, data }`.
  `data` is plain JSON. It carries source labels, scope, and observed/derived provenance, and
  no layout, order, pin, collapse, size or theme.
- **Layout:** not served. `composition.layoutState` declares `served:false, canonical:false,
  ephemeral:true`. The current page keeps reorder/pin/collapse in `localStorage`
  (`penny-acq-layout:<tenant>`) and never sends it to the server. This storage is temporary
  and is meant to be replaced by canonical workspace state. Half-width sizing is a renderer
  choice (`HALF_OBJECTS` in `workspace.js`).
- **No competing state or navigation:** no server-side layout, no workspace tables, no new
  view/navigation model. The page is reached from a link.
- **Max access:** `selectPennyAcquisitionObjects(workspace, { ids, types })` (pure, deep copies)
  or `GET /api/v1/penny/acquisition-workspace`. Neither reads rendered UI.
- **Not done here:** registration with the Command Deck spatial overview or any
  Explore/Focus/Spatial container. The repo has no generic object registry for those views
  yet: the spatial overview composes its own domain nodes, and "Explore" is a domain action.
  That integration is a later step that consumes this contract unchanged.

## Known gaps

- Campaign-level attribution needs `campaign_id` captured on the walkthrough (e.g. a
  `{campaignid}` ValueTrack in the final URL). Milan has none, so it is channel-scoped.
- Platform dates are Google account-timezone `segments.date`; first-party dates are UTC days.
- Stage dates for non-ingested opportunities come from `revenue_events` wall-clock time.
- Other Google Ads consumers still use `resolveAdAccountsForClient` with its idempotent
  schema ensure (pre-existing, out of scope). Only this workspace is read-only.
- Layout persistence is per browser (localStorage), not a shared server-side workspace. It is
  deliberately non-canonical (see Living Workspace boundary).
