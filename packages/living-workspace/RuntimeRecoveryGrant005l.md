# 005L preparation recovery and runtime grant evidence

## Baseline and boundary

The isolated 005L branch starts at accepted 005K
`0f076401e8c4ffb10124f1bb6989f2b3fabfdd8c`. Remote
`migration/render-current-main` was
`ca70c222a4f057a92ed7b7c6f75a0b7e2850547c` at initial verification;
there were no intervening release commits. All database acceptance uses
disposable PostgreSQL 18.7 and synthetic records. No production service,
credential, grant, database, provider, outbound control, or P0 gate changed.

## Owner-preparation recovery matrix

`scripts/prepareRuntimeSchema005d.js` still requires explicit operator
approval and the exact expected migration-owner role. The 005K receipt store
and advisory-lock transaction boundary are reused. A step's `committed`
receipt is written in the same transaction as its schema and backfill effects;
failure leaves a durable classified failure and retry correlation. Ordinary
prepared runtime performs prerequisite reads and does not run these owner
actions.

| Phase | Entry and effects | Failure, retry, and evidence |
| --- | --- | --- |
| `call_disposition` | `calBatchAgent.ensureCallDispositionSchema(db)` creates/extends `cal_queue`, delegates legacy `call_dispositions` schema, backfills NULL `source` to `cal`, and creates indexes. Phase 3D reconciliation remains owned by `utils/callDispositions.js` when that schema exists. | A post-action injected failure rolls back the table, index, and legacy-row backfill. Retry preserves one legacy row, gives it `source='cal'`, and preserves the next sequence value. The failed receipt has no commit timestamp; retry and repeat have committed receipts. |
| `acquisition_targets` | Existing `ensureAcquisitionTargetsSchema(db)` creates the pgcrypto prerequisite, target table, uniqueness/check constraints, and score/city indexes. | A post-action injected failure leaves no target table. Retry and repeat produce one set of objects, a valid UUID default, and duplicate place-ID refusal. Failed and committed receipts are checked. |

The full owner-preparation test also verifies `committed:true` for these two
phases, preserves existing CRM records, and repeats preparation with stable
schema shape. The injected Cal test exercises the legacy-only branch; the
Phase 3D-present trigger and callback backfill branch has not received a
separate injected-failure test. The 005H–005K recovery evidence remains
unchanged. The 005K
inventory identifies the other earlier phases whose individual rollback or
forward recovery is not established. In particular, `closer` uses its own
client-architecture and users-role transaction; `lifecycle` and
`open_signal` cache readiness; `places_attribution` caches a resolved schema
promise against a database object. Retrying any of these after an outer
rollback without handling its cache or nested transaction would create a
false success claim. They remain `recovery_required` in durable receipts.
The remaining phases listed in `RuntimeReceiptRecovery005k.md` are still
unverified individually. No phase was silently skipped.

## Provider-dependent SQL and exact grants

`GET/POST /cron/enrich_prospects` uses the legacy cron secret and tenant
enablement before `enrichProspects.run`. That agent is scoped to client 1,
checks the paid-research pilot policy, reads eligible prospect/company rows,
and calls `utils/hunterSpend.meteredHunterDomainSearch` only with an approved
Hunter budget. The provider response is independent from content-review,
AMO, and outbound authorization. Actual production scheduling and enablement
were not inspected here.

The 005L test invokes the existing metered Hunter function with an in-memory
transport stub, then invokes the existing enrichment agent in a child process
with a network-denying preload. Synthetic policy limits and tenant records are
installed only in the disposable database. It verifies the budget reservation
and settlement, paused-provider refusal before transport, CRM update, and
`agent_log` bookkeeping. The bounded revenue
fixture lacks `prospects.created_at` and `updated_at`, so the test supplies
those application prerequisites synthetically; it does not claim production
schema equivalence. The fixture also lacks `prospect_signal_events`, whose
canonical schema is in
`migrations/2026-07-15-max-prospect-orchestration-v1.sql`. Max signal
ingestion logs a missing-schema error and is **not accepted** by this probe.
That migration and any Max grants need separate acceptance under the existing
Max authority. No real Hunter, provider, email, or outbound call occurs.

| Exact source operation | Named object/right | Denial and success evidence |
| --- | --- | --- |
| `reserveApiCall` `INSERT INTO api_usage_events` after policy SELECT and provider advisory lock | `api_usage_events` INSERT on `id, provider, agent_name, tenant_id, mission_id, operation, requested_model, model, status, reserved_usd, pricing_basis, usage`; existing SELECT on it and `api_spend_policies` | Revoking these INSERT columns causes PostgreSQL 42501 before the stub transport is called. Regrant creates one reservation. |
| `settleApiCall` `UPDATE api_usage_events` by reserved ID | `api_usage_events` UPDATE on `status, estimated_usd, usage, http_status, model, finished_at` | Without these UPDATE columns, PostgreSQL 42501 leaves the row `reserved`; after regrant, settlement reaches `ok`. Updating `operation` remains denied. |
| `logEnrichmentAttempt` `INSERT INTO agent_log ... RETURNING id, ran_at` | `agent_log` INSERT (preexisting) and SELECT on `id, ran_at` (new, required for RETURNING) | Revoking these SELECT columns causes PostgreSQL 42501 for the exact source statement. Regrant permits one synthetic agent audit row; `SELECT *` remains denied. |
| `enrichProspectRow` `UPDATE prospects` after gated stub response | `prospects` UPDATE (preexisting) and prior SELECT | One synthetic client-1 prospect receives an eligible email. No send authority follows. |

These are the only new entries in the **test-only**
`test/fixtures/runtimePrivileges005g.sql` manifest: the named `api_usage_events`
INSERT/UPDATE columns and `agent_log` SELECT columns. No table-wide write or
`agent_log` read privilege, schema ownership,
role administration, protected Living Workspace table right, or signing-key
right was added. The grant evidence covers this bounded Hunter path, not all
Scout research, Max/Mira, Paige/social, Setter/Cal/AMO, Signal, or dedicated
cron branches. `RuntimeReceiptRecovery005k.md` retains their source-reachable
inventory and gate descriptions. Active production status and each remaining
terminal SQL path are unverified.

## Historical migration and protected authority

No newly located repository file supplies the interactive operator approval
for `migrations/2026-06-22-closer-status-fix.sql` or an authoritative
`pending_comments` base-schema creation before
`2026-06-23-linkedin-slot-test.sql`. The Railway catalog remains metadata
only. The bounded replay still stops at SQLSTATE 42P01 after two diagnostic
files; it is not complete historical acceptance. Faithful replay needs the
original base schema or an independently verified isolated restore, plus an
approved execution procedure for the operator-confirmed migrations.

The ordinary runtime role remains denied access to governed draft history,
content reviews, gateway claims, signing-key administration, preparation
receipts, protected DDL, and elevated roles in the disposable PostgreSQL
test. Living Workspace services remain unmounted and default-off. Separate
protected gateway and production-shaped PostgreSQL suites remain required
regression evidence.

## Results and verdict

The focused disposable database suite covers new failure/retry receipts and
the Hunter denial/grant sequence. PostgreSQL suites used the local 18.7
`initdb`/`pg_ctl` binary path and library path. `test/hunterSpendControl.test.js`
contains six preexisting environment-gated PostgreSQL tests that were skipped
in the combined focused command; the dedicated 005L restricted-role Hunter
probe ran in `test/preparedRuntimeSchema005d.test.js`.

| 005L check | Result | 005K comparison |
| --- | --- | --- |
| Preparation, historical blocker, Hunter spend, and call-disposition focused files | 22 total: 16 pass, 6 skipped, 0 fail | 005K preparation/historical files: 11/11 before the new recovery case; Hunter and Cal files were not in that focused command. |
| Living Workspace projection, Max navigation, presentation browser, draft and retention contracts, Command Deck brief | 38/38 | 38/38 |
| Governed draft PostgreSQL, privileges, protected gateway, production-shaped PostgreSQL | 28/28 | 28/28 |
| Migration fingerprints, target, split manifest | 14/14 | 14/14 |
| Max; mission; Paige; tenant; Signal | 3246/3247 plus one todo; 248/254; 242/242; 35/35; 327/329 | Same counts |
| AMO; Scout owner evidence; Levi Scout; serial portal; SPEC-071; Scout queue | 498/544; 201/206; 132/133; 51/51; 5/12; 1/1 | Same counts |

The seven SPEC-071, 46 AMO, five Scout owner-evidence, six mission, and two
Signal failures match 005K. Levi Scout's sole failure is the inherited missing
`psql` client executable. The 005K baseline also recorded two SPEC-118
failures and one AO setup cancellation; those were not rerun or claimed
resolved. No reproducible new regression is established. The unchanged
release head was not rerun through all broad suites here; comparison to that
head uses the prior 005K/005J evidence and is correspondingly limited.

**Repository: partial / NO-GO.** The two new owner phases and one bounded
provider-dependent path have SQL and receipt evidence. Other owner phases,
Max signal ingestion in the bounded fixture, and remaining provider-dependent
paths lack individual acceptance. Full historical replay remains blocked by
authoritative prerequisites. **Production: NO-GO.** No role transition,
migration, deployment, credential provisioning, or Living Workspace activation
is authorized or implied.
