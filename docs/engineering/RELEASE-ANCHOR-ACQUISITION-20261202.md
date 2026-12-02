# RELEASE: Anchor acquisition (production review package)

**Branch:** `cursor/anchor-acquisition-rollout-bb99`  
**HEAD:** see `git rev-parse HEAD` at bundle build time  
**Base:** `migration/render-current-main` @ `353096117324cd47cba073d76d8839397a1fec99`  
**Production sending:** OFF — shadow/preparation-only until operator authorization.

## Git publishing status

| Mechanism | Result |
|-----------|--------|
| `git push` (HTTPS) | **Blocked** — no credential helper on agent VM |
| `gh auth` | **Not logged in** |
| Cursor `cursor-github` MCP | **Read-only** (no blob/tree/commit/ref write tools) |
| Portable bundle | **Available** — see downloadable artifacts below |

Remote branch `cursor/anchor-acquisition-rollout-bb99` **does not exist** on GitHub (404). Local commit ancestry is intact on the VM through the bundle.

### Tree equivalence (local)

Compare against base:

```sh
git diff --name-status migration/render-current-main..cursor/anchor-acquisition-rollout-bb99
git log --oneline migration/render-current-main..HEAD
```

Remote `migration/render-current-main` tree SHA: `353096117324cd47cba073d76d8839397a1fec99` (verified via GitHub Git Trees API). Remote branch rollout tree is **not published** until bundle import + push.

## Migration order

1. Existing governed outbound schema (must already be on DB).
2. `migrations/2026-12-02-anchor-acquisition-candidate-decisions.sql`
3. (Existing, if not applied) `migrations/2026-10-06-ao-mailbox-001.sql` for `ao_communication_identities` — Tony seed is **non-sending** until mailbox is ready.

Do **not** modify `migration/render-current-main` from this package.

## Test results (local, 2026-12-02)

| Suite | Result |
|-------|--------|
| `test/anchorAcquisitionRollout.test.js` | PASS |
| `test/anchorAcquisitionE2E.test.js` | PASS |
| `test/governedEnvelopeSupersessionPostgres.test.js` | PASS (disposable Postgres 16) |
| `test/anchorAcquisitionAmoIntegration.test.js` | PASS (qualified path, Josh negative, requalify, Max explain) |
| `test/maxObjectiveContractPostgres.test.js` | PASS (durable admission / replay / conflict) |

Command:

```sh
export PATH="/usr/lib/postgresql/16/bin:$PATH"
ANCHOR_OUTBOUND_TEST_POSTGRES=true node --test \
  test/anchorAcquisitionRollout.test.js \
  test/anchorAcquisitionE2E.test.js \
  test/governedEnvelopeSupersessionPostgres.test.js \
  test/anchorAcquisitionAmoIntegration.test.js
```

### AMO path covered

Discovery evidence → Max qualification (persisted decision) → governed Paige (Gemini fixture) → message evaluation → frozen envelope snapshot matching Paige body → Josh rejected at qualification → historical `investigate` → `pursue` after requalify.

### Known supersession follow-up

After supersession cancel, a **new** freeze on the same `local_day` still uses a deterministic envelope PK (`daily_<hash>`). Replacement preparation on the **same calendar day** must use the governed replenishment path that allocates a new envelope identity, or the next local day. Integration tests assert supersession + replacement on a **subsequent** day.

## Tony AO sender (exact configuration)

From `migrations/2026-10-06-ao-mailbox-001.sql` and `ao_communication_identities`:

1. Ensure Anchor user **Tony** exists: `users` where `client_id=10`, `role='ao'`, `active=true`, name ILIKE `Tony%`.
2. Run migration segment or insert/upsert identity row:
   - `email_address`: `tony@goanchorcleaning.com`
   - `reply_to_address`: same
   - `phone_number`: `+1 978 505 1501`
   - `sender_enabled`: **`false`** until operator enables
   - `mailbox_status`: `configured` until OAuth/mailbox integration reaches **`ready`**
   - `mailbox_integration_id`: reference to `tenant_mailbox_integrations` when using a **shared or delegated mailbox** (architecture supports this; credentials stay in integrations table, not in identity row)
3. Governed preparation resolves sender via `resolveOutboundSenderForProspect`; without a ready identity + enabled sender, prospects with `assigned_ao_id=24` return **`ao_identity_not_configured`** (no silent fallback impersonation).

## Shortest safe production rollout

1. Import bundle branch or merge PR into a review branch (not `migration/render-current-main` until approved).
2. Apply migration `2026-12-02-anchor-acquisition-candidate-decisions.sql`.
3. Deploy application commit; **keep autosend disabled** and shadow/preparation-only grants.
4. Configure Tony mailbox integration + set `mailbox_status=ready` and `sender_enabled=true` only when operator approves AO-originated shadow canary.
5. Supersede rejected Josh frozen envelope via `supersedeFrozenEnvelope` (preserves manifest in `envelope_superseded` event).
6. Re-run preparation under shadow caps after inventory passes qualification, verification, and governed Paige evaluation.
7. Shadow tick only — no authorize-for-send until explicit operator sign-off.

## Remaining blockers

| Blocker | Owner action |
|---------|----------------|
| GitHub branch publish | Import bundle + `git push -u origin cursor/anchor-acquisition-rollout-bb99` from authenticated environment |
| Same-day envelope replacement PK | Confirm replenishment path issues new envelope id after supersede (operational procedure) |
| Live Gemini spot-check | Optional bounded call in staging with metered credentials (fixture tests cover deterministic path) |