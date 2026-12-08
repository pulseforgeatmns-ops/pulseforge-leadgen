# PAIGE-P0-004 Workstream A: production reliability

Status: **prepared, nothing executed against production.** Every command below is read-only unless it says otherwise, and the only write step (the migration) needs separate authorization.

## 1. The one command (Render shell, read-only)

```
node scripts/paige-p0-004/provenanceInvestigation.cjs > /tmp/paige-provenance.json; echo "exit=$?"; node -e "const r=require('/tmp/paige-provenance.json');console.log(JSON.stringify({totals:r.totals,reasonCounts:r.reasonCounts,reconciliation:r.reconciliation},null,2))"
```

It writes the full case file to `/tmp/paige-provenance.json` and prints only the totals, reason counts and reconciliation. Send back the full file (it contains no communication bodies).

Guarantees, each pinned by `test/paigeProvenancePostgres.test.js` against a real PostgreSQL:

- One `BEGIN READ ONLY` transaction, `statement_timeout` 30s, always rolled back. A write attempt raises `read-only transaction`.
- Bodies are read only to compute `sha256` copy hashes. Before printing, the report is checked against every fetched body; if any body text would appear the script prints nothing and exits 3.
- Optional sources (`paige_content_backlog`, `specialist_delegations`, `agent_log`) are savepoint-isolated, so a missing table cannot abort the run.

### What each case contains

| Field | Meaning |
|---|---|
| `artifactId`, `tenantId`, `clientId`, `platform`, `label` | identifiers (label is the short title, not the copy) |
| `exceptionReasons[]` | which queue-exception predicates fired (list below) |
| `publicationClass` | `verified_published`, `accepted_unverified`, `outcome_unknown`, `in_flight`, `failed`, or `unclassified_*` |
| `chronology[]` | created, mirror created, approved / rejected, published_at recorded, last updated, `agent_log` actions (id, action, status only), backlog and delegation events, sorted by time |
| `lineage` | `missionId`, `delegationId` + status, backlog ids, duplicate artifact ids, and id-shaped revision / parent / supersede / delegation refs found in `meta`, `provenance`, `publication`. Prose values are never emitted |
| `approval` | state, timestamps, binding presence, binding hash, binding content hash, bound account id, mirror id and mirror status |
| `publish` | state, timestamps, URL present, provider post id, verification hash, attempt count, error presence only |
| `copyHashes` | `artifactBodySha256`, `mirrorCopySha256`, `artifactMatchesMirror`, `bodyLength` |
| `actionable` | `actionable_now`, `blocked` (with the reason), `terminal`, or `review` |

Queue-exception predicates (`services/paigeProvenance.js`): `mirror_missing`, `mirror_state_mismatch`, `mirror_copy_mismatch`, `stale_pending` (over 14 days), `approved_without_binding`, `approved_binding_content_drift`, `publish_state_without_approval`, `legacy_published_approval_state`, `duplicate_copy_in_queue`, plus `pending_comment_without_artifact` for legacy queue rows with no canonical artifact.

Unclassified publication = the stored evidence cannot establish what happened: `unclassified_legacy_published_no_evidence`, `unclassified_published_incomplete_evidence`, `unclassified_residue_on_unpublished`.

### Reconciliation caveat, stated plainly

The PAIGE-P0-003 report's selection rule for "15 queue exceptions" and "2 unclassified publication records" is not in this repository. The predicates above are my definition of those terms. The output's `reconciliation` block compares counts to 15 and 2 and says `queueExceptionsMatch` / `unclassifiedMatch` true or false. **A mismatch is information, not an error to be forced.** If it mismatches, send the PAIGE-P0-003 selection rule or its 17 case ids and the predicates get aligned to it.

## 2. Canonical schema ownership

Decision: **the versioned SQL migrations own the Paige schema.** Nothing else defines it.

| Piece | Role |
|---|---|
| `migrations/2026-09-18…`, `2026-09-24…`, `2026-10-07…`, **`2026-12-09-paige-social-artifacts-canonical-schema.sql`** (new) | the definition |
| `services/paigeSchemaContract.js` | derives the contract by parsing those files (tables, column types, nullability, indexes, named CHECKs); never hand-written |
| `ensureOrganicSocialSchema` / `ensureSocialContentArtifactsTable` | legacy DDL path while `PAIGE_SCHEMA_MODE` is unset or `legacy` (today's behavior); with `PAIGE_SCHEMA_MODE=verify` they only verify against the contract, never write, and throw `paige_schema_not_migrated` naming what is missing |
| `test/paigeSchemaOwnership.test.js` | CI guard: fails if legacy runtime DDL and migrations differ in any table, column, type, nullability, index or CHECK; includes a negative control proving the detector detects |

### Reconciliation findings (all found by running the guard)

1. **The artifacts table had no creating migration.** `2026-09-18` and `2026-09-24` only `ALTER` it; only runtime code created it, so a database built from migrations alone had nothing to alter. Closed by the new `2026-12-09` migration (identical to runtime DDL; verified on a fresh PostgreSQL 16: before, 8 objects missing, after, none).
2. **Index drift.** `2026-10-07` creates `paige_media_assets_client_discovered_idx`; runtime DDL never did. Runtime DDL now creates it (so legacy databases converge), and the guard keeps them equal.
3. **A repeated data write inside a "schema" call.** The runtime artifact ensure ran `UPDATE … WHERE approval_state='PUBLISHED'` on every call (including inside generation transactions). `verify` mode removes it. It stays only in the legacy path and in `2026-09-18`, run once.
4. **Known, accepted difference:** migration `id UUID … DEFAULT gen_random_uuid()` vs runtime `id UUID` (application supplies ids). Defaults are not part of the contract comparison; the migration is the superset.

## 3. Organic-social migration execution plan (needs your authorization; none executed)

Scope of change on production: **additive only.** No row is read-modified. Production most likely already has the tables (inferred: runtime ensure runs on use; step 2 of the preconditions confirms it), so the expected effect is indexes and recorded ownership.

Preconditions
1. Run the section 1 command first and save `/tmp/paige-provenance.json` off-box. The migrations below do not touch rows, but the evidence should be captured before any change.
2. `node scripts/paige-p0-004/schemaVerify.cjs` (read-only). Expected on production today: exit 0 or exit 1 listing only index objects. Anything else (a missing table or column) stops the plan and comes back to me.
3. Confirm a Render Postgres point-in-time recovery point exists.

Apply, in this order, each in its own transaction (`-1`); stop at the first error:
```
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -1 -f migrations/2026-12-09-paige-social-artifacts-canonical-schema.sql
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -1 -f migrations/2026-10-07-paige-anchor-organic-social-002.sql
```
**Do not apply `2026-09-18` or `2026-09-24` to production.** Their columns are already identical in `2026-12-09` (the guard proves it) and `2026-09-18` contains a data `UPDATE` of legacy `PUBLISHED` rows (the runtime legacy path already repeats it on every call, so it adds nothing but a row-rewrite risk while those rows are under investigation). On a fresh database, apply `2026-12-09` first, then the other three (verified on PostgreSQL 16, and a second pass over a runtime-built database applies as pure no-ops).

Verify
```
node scripts/paige-p0-004/schemaVerify.cjs        # expect conforms:true, exit 0
```

Cutover (separate step, after verify passes and a day of clean operation)
1. Set `PAIGE_SCHEMA_MODE=verify` in the Render environment and redeploy. Runtime now cannot write DDL.
2. Watch for `paige_schema_not_migrated`. **Rollback is instant and lossless:** unset the variable (or set `legacy`).
3. A later change deletes the legacy DDL functions; the guard test is then simplified to migration-vs-live verification.

Rollback of the migrations themselves: not provided for `2026-12-09` by design (dropping the artifacts table destroys approval and publication evidence). `2026-10-07.rollback.sql` drops the organic tables and must not be run if they hold data.

## 4. Max to Paige delegation verification (bounded procedure)

Static analysis of the code path: Max builds a `specialist_delegations` row (specialist `paige`, authority `draft`, exactly one `allowedChannels`), `runPaigeSocialContent` generates with `missionId = delegation.id`, the capability writes a `paige_social_content_artifacts` row per draft plus a `pending_comments` mirror, and the delegation layer stores a `specialist_results` row whose `artifact_refs` name the artifacts, then a `specialist_evaluations` row.

Expected persisted relationships (each is a named invariant in `services/paigeDelegationVerification.js`):

| Invariant | Requirement |
|---|---|
| I1 | delegation is specialist `paige`, authority `draft`, one allowed channel |
| I2 | delegation reached a terminal status |
| I3, I4 | exactly one result; result status equals delegation status; same tenant, specialist `paige` |
| I5 | `completed` result has at least one `social_content_draft` ref; any other status has none and no artifact carries this `mission_id` |
| I6, I7 | every ref resolves to an artifact; no artifact has `mission_id = delegation.id` without being in the result |
| I8 | artifact tenant and client equal the delegation tenant, `mission_id = delegation.id`, platform is the allowed channel |
| I9 | draft only: approval state is PENDING_APPROVAL, APPROVED or REJECTED; pending means no binding, `NOT_PUBLISHED`, no URL |
| I10 | artifact created inside the delegation to result window |
| I11 | mirror row exists, `pending` while artifact is pending, copy hash equals artifact copy hash |
| I12 | an evaluation row references the result and is never `accepted_as_ground_truth` |

Procedure (bounded: one delegation, one channel, one tenant, no publication). **The generation step is a production write and needs your go-ahead; steps 1, 3, 4 are read-only.**
1. Baseline: `node scripts/paige-p0-004/provenanceInvestigation.cjs --tenant <id>` (saved, to diff later).
2. *(authorized write)* One Max request to Paige for one named channel, single post, draft authority. Record the returned delegation id.
3. `node scripts/paige-p0-004/delegationVerification.cjs --delegation <id>`: expect `allPass:true`, exit 0. A failing invariant names the broken relationship.
4. Re-run step 1; the only differences must be one new artifact and one new mirror for that delegation.
5. Operator rejects the draft in Paige social review (no publish authority is ever granted in this procedure).

`--tenant <id> --latest N` (N up to 20) verifies recent delegations instead of one id.

## 5. Tests and evidence

`npm run test:paige:p0-004` (the two PostgreSQL files need `PAIGE_PROVENANCE_TEST_DATABASE_URL` pointing at a **throwaway** database; they run one at a time because they share its tables; without the variable they skip, matching `paigeSocialPostgres.test.js`). Results are in the delivery report.
