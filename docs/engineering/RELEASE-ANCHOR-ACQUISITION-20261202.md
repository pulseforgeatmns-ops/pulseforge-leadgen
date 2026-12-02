# RELEASE: Anchor acquisition (production review package)

**Branch:** `cursor/anchor-acquisition-rollout-bb99`  
**HEAD:** bundle tip — `git rev-parse cursor/anchor-acquisition-rollout-bb99` after import (recorded in `anchor-acquisition-rollout-import.md`)  
**Base:** `migration/render-current-main` @ `353096117324cd47cba073d76d8839397a1fec99`  
**Production sending:** OFF — shadow/preparation-only until operator authorization.

## Downloadable release artifacts

Import on an authenticated workstation (do not rely on agent `git push`).

| Artifact | Purpose |
|----------|---------|
| `anchor-acquisition-rollout-bb99-release.tar.gz` | Full branch tree snapshot |
| `anchor-acquisition-rollout-bb99.bundle` | `git bundle` — clone or `git fetch` the branch |
| `anchor-acquisition-rollout-bb99.bundle.sha256` | Bundle checksum |
| `anchor-acquisition-rollout-bb99.patch` | Binary-safe unified diff `base..HEAD` fallback |

See `anchor-acquisition-rollout-import.md` in the artifact bundle for import commands.

## Git publishing status

| Mechanism | Result |
|-----------|--------|
| `git push` (HTTPS) | **Blocked** — no credential helper on agent VM |
| GitHub MCP | **Read-only** — do not retry authentication from the agent |
| Portable bundle / tarball / patch | **Authoritative transfer** |

Remote branch `cursor/anchor-acquisition-rollout-bb99` is published only after bundle import + operator push.

### Tree equivalence

```sh
git diff --name-status migration/render-current-main..cursor/anchor-acquisition-rollout-bb99
git rev-parse HEAD
git diff migration/render-current-main..HEAD  # should match shipped .patch
```

## Migration order (strict)

1. Existing governed outbound schema (must already be on DB).
2. `migrations/2026-12-02-anchor-acquisition-candidate-decisions.sql` (partial unique index: one active envelope per tenant/program/local day).
3. `migrations/2026-12-02-anchor-envelope-program-day-index.sql` (unique tenant+program+local day for active envelopes).
4. `migrations/2026-10-06-ao-mailbox-001.sql` only if `ao_communication_identities` is not already present (Tony seed remains non-sending until mailbox ready).

Do **not** modify `migration/render-current-main` from this package.

## Same-day envelope supersession (shipped)

Operators may reject an **unsent, unauthorized** frozen envelope and freeze a **replacement on the same `local_day`**:

- **Identity:** `envelopeIdForFreeze(day, revision, programId)` → `daily_<hash(tenant, day, program, revision)>` so cancelled history keeps distinct PKs.
- **Invariant:** at most one active envelope (`status` not in `cancelled`, `expired`) per tenant + program + local day (`FOR UPDATE` in `freeze()`).
- **Audit:** `envelope_superseded` event retains `preservedManifest`, `previousManifestHash`, `previousRevision`; cancelled envelope row remains queryable.
- **Limits:** `assertPreparationBudget` / `preparationCounts` count items only on non-cancelled envelopes — same-day replacement does not double-charge daily/total preparation caps; provider spend and attempt history on superseded items are preserved on cancelled rows.
- **Guards:** `supersedeFrozenEnvelope` refuses attempted, sent, uncertain, or authorized envelopes; requires non-empty `approvalRef` (`supersede_approval_ref_required`).
- **Concurrency:** second `freeze()` while an active envelope exists → `active_envelope_exists`.

## Test results (Postgres 16, disposable)

| Suite | Result |
|-------|--------|
| `test/anchorAcquisitionRollout.test.js` | PASS |
| `test/anchorAcquisitionAmoIntegration.test.js` | PASS |
| `test/governedEnvelopeSupersessionPostgres.test.js` | PASS (same-day replacement) |
| `test/governedEnvelopeSameDayReplacementPostgres.test.js` | PASS (cancel → replace, caps, races) |
| `test/anchorAcquisitionMaxPrepareAcceptancePostgres.test.js` | PASS (control loop observability → governed refill → same-day supersession) |
| `test/anchorAcquisitionBouncerSchemaPostgres.test.js` | PASS (schema preflight) |
| `test/maxConversationalObjectiveAdmissionPostgres.test.js` | PASS (chat create + durable admit) |

```sh
export PATH="/usr/lib/postgresql/16/bin:$PATH"
ANCHOR_OUTBOUND_TEST_POSTGRES=true node --test \
  test/anchorAcquisitionRollout.test.js \
  test/anchorAcquisitionE2E.test.js \
  test/anchorAcquisitionQualification.test.js \
  test/anchorAcquisitionAmoIntegration.test.js \
  test/governedEnvelopeSupersessionPostgres.test.js \
  test/governedEnvelopeSameDayReplacementPostgres.test.js \
  test/anchorAcquisitionMaxPrepareAcceptancePostgres.test.js \
  test/anchorAcquisitionBouncerSchemaPostgres.test.js \
  test/maxConversationalObjectiveAdmissionPostgres.test.js \
  test/governedOutboundContextInvariant.test.js \
  test/babrunMaxOutboundPreparation.test.js
```

Integration baseline (qualification → governed Paige → evaluation → freeze) and Josh rejection remain as accepted at `7c0b7593` and subsequent same-day commit.

## Consolidated production rollout procedure

**Keep autosend and production sending disabled throughout.**

1. **Import and publish**
   - `git clone anchor-acquisition-rollout-bb99.bundle pulseforge-leadgen` (or fetch into existing repo per import doc).
   - Checkout `cursor/anchor-acquisition-rollout-bb99`.
   - `git push -u origin cursor/anchor-acquisition-rollout-bb99` from authenticated environment (or merge via approved PR).

2. **Verify remote tree equivalence**
   - `git fetch origin migration/render-current-main`
   - `git diff --stat origin/migration/render-current-main..origin/cursor/anchor-acquisition-rollout-bb99`
   - Confirm `HEAD` matches release notes SHA and `.patch` checksum if used.

3. **Apply migrations** (order above) on production/staging DB **before** code that depends on partial unique index and candidate-decisions tables.

4. **Deploy application** with environment kill switches and program mode **`shadow`** / `preparationOnly` — **sending disabled**.

5. **Supersede rejected Josh envelope** (same business day)
   - Call `supersedeFrozenEnvelope(store, { envelopeId, actor, reason, approvalRef })` on the frozen Josh canary.
   - Confirm `envelope_superseded` event and cancelled envelope retain manifest audit.

6. **Continue qualification and preparation**
   - Re-run inventory through Max qualification (facility buyer evidence); reject misclassified office-interiors paths.
   - `governedOutbound.prepare` with persisted `latestDecision` and governed Paige (no `approvedCopies` bypass).

7. **Shadow preparation with metered Gemini**
   - Staging: set `GEMINI_API_KEY` for bounded composition during shadow ticks only (fixture tests cover deterministic CI path).

8. **Bouncer verification refresh**
   - Run `emailVerificationRefresh` path; refuse stale or mx-only fallback per rollout gates.

9. **Present replacement canary**
   - Freeze replacement manifest with **new `revision`** on **same `local_day`** after supersede.
   - Operator reviews item with **Max persisted rationale** (`acquisition_candidate_decisions` / explain chat) and explicit replacement `approvalRef`.
   - Do **not** authorize-for-send until separate operator sign-off.

## Sender identity (Tony / Jacob)

- **Tony AO:** `ao_communication_identities` — `sender_enabled=false` and `mailbox_status` not `ready` yields `ao_identity_not_configured` for AO-assigned prospects (no silent impersonation).
- **Jacob:** When program/ownership policy permits an unassigned authorized program sender and Tony’s mailbox is not ready, preparation may use Jacob’s existing authorized sender — **do not** change sender authorization or impersonate Tony without operator action on identity rows and mailbox integration.

## Optional follow-ups (out of scope)

- Live Gemini spot-check in staging (metered).
- Enable Tony `sender_enabled=true` only after mailbox integration `ready` and AO-originated send approval.