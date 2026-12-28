# 005J runtime grant and migration recovery evidence

## Revision and scope

The isolated branch `feat/living-workspace-grant-recovery-005j` starts at
`0c18c0cac3093848390fc5ca491112d939f1ec61` (005I). At verification,
remote `migration/render-current-main` remained
`ca70c222a4f057a92ed7b7c6f75a0b7e2850547c`; there were no intervening
release commits. No release or production resource was changed. This document
extends [the 005I inventory](RuntimeMigrationAcceptance005i.md); it does not
supersede that inventory's unverified paths.

## Authorized runtime path and grant evidence

The only newly exercised authorized cron entry point is
`GET /cron/analytics?client_id=901&secret=<synthetic>` in `routes/cron.js`.
`CRON_SECRET` and `clients.enabled_agents` gate the generic dispatcher. The
test proves a missing secret returns 401, enables Analytics for a synthetic
tenant, then observes the real agent's `fetch_metrics` completion in
`agent_log`. The HTTP 200 alone is not counted as agent completion. Provider
credentials are absent; the agent's provider-free database path runs against
the restricted PostgreSQL role. `PF_DISABLE_BACKGROUND_WORKERS=1` and the
separate Levi and Max research disable flags keep test startup bounded.

| Entry / service | Reached SQL and required named right | Denial and coverage |
| --- | --- | --- |
| `/cron/analytics` -> Analytics | Read tenant enablement (`clients` SELECT); agent run logging (`agent_log` INSERT); analytics summary read/insert/update (`content_performance_summary` SELECT/INSERT/UPDATE). | Missing secret 401; authorized request 200 and subsequent `agent_log` row. Provider calls and additional Analytics branches are not accepted. |
| `reportAgentRun` stranded alert | `agent_run_health` SELECT/INSERT and sequence USAGE; `agent_alert_dispatches` SELECT/INSERT and sequence USAGE. | Removing `agent_alert_dispatches` INSERT yields PostgreSQL permission denial; restoring the preexisting 005I grant allows one `sent=false` receipt. No SMS or email delivery succeeds. |

These rights already exist in `test/fixtures/runtimePrivileges005g.sql`; 005J
adds no grant. The synthetic cron gate validates dispatch, not the complete
set of authorized cron, provider, outbound, or worker branches. Their entry
points, gate types, potential SQL dependencies, prepared-mode limitations, and
specific gaps remain in the 005I scheduled-path inventory. In particular,
active provider-dependent paths cannot be called least-privilege accepted from
source inspection or from an HTTP response alone. No permission was added on
the basis of an unreached error.

## Preparation recovery

The owner preparation script now executes `email_verification`,
`scout_unenriched`, and `scout_lock` through the existing advisory-lock and
single-client transaction boundary. `utils/scoutLock.js` accepts the supplied
transaction client, retaining its normal pool default. The previously
transactional seven 005H and two 005I steps are unchanged.

Disposable PostgreSQL 18.7 tests inject failure after the email-verification
backfill and after the Scout staging schema/index action. Each failed action
rolls back, emits `rolledBack:true`, and can be retried. The email test preserves
the legacy row, normalizes its missing status to `unknown`, then repeats the
action without duplicating the row. The Scout test confirms the staging table
is absent after rollback and its index exists after retry. Full owner
preparation reports `committed:true` for the three new steps; existing
populated-schema checks preserve records, relationships, sequences, and
restricted-runtime schema shape. The receipts are process output, not a
durable migration ledger.

Earlier autocommit helpers in `scripts/prepareRuntimeSchema005d.js` still
include multistatement and shared-pool phases, beginning with
`call_disposition`, `closer`, `icp_score_history`, `lifecycle`, and
`scout_expansion`. Per-phase rollback or forward recovery has not been
established for that remaining set. The existing partial-application test
proves honest receipt behavior for one injected autocommit failure; it cannot
be generalized to all helpers. Ordinary prepared runtime uses read-only
prerequisite checks, and the restricted-role Express probe observes no DDL.

## Historical migration dependency

The first of 198 forward SQL files,
`migrations/2026-06-22-closer-status-fix.sql`, contains an interactive psql
`\prompt` and operator-confirmed COMMIT. It is intentionally outside a blind
Node SQL replay and was not skipped, rewritten, or auto-confirmed as a valid
migration. `migrations/2026-11-24-levi-scout-cycle-claim-unique.sql` also needs
an operator precheck and `CREATE INDEX CONCURRENTLY` outside a transaction.

In a diagnostic bounded replay excluding those two operator files, two
forward files apply; `migrations/2026-06-23-linkedin-slot-test.sql` then fails
with SQLSTATE 42P01 because `pending_comments` is absent from
`test/fixtures/revenueBaseSchema.sql`. The first four forward SQL files do not
create that table. `docs/migration/railway-source-catalog-20261117.json` lists
it as a historical object but explicitly labels the catalog **METADATA ONLY**.
No authoritative bootstrap SQL or isolated restored source schema is available
to establish this prerequisite. The bounded probe is not complete historical
migration acceptance. The four Living Workspace migrations have separate
synthetic PostgreSQL acceptance; populated production-schema recovery remains
unverified.

## Verification and acceptance status

All PostgreSQL checks used disposable PostgreSQL 18.7 and synthetic records.
Commands used the local 18.7 `initdb`/`pg_ctl` path and library path.

| Check on 005J | Result | 005I comparison |
| --- | --- | --- |
| `node --test test/preparedRuntimeSchema005d.test.js test/runtimeMaxCalQueuePreparation005g.test.js test/historicalMigrationReplay005i.test.js` | 8/8 | 6/6 before the two new rollback cases |
| Living Workspace projection, Max navigation, presentation browser, draft contract, retention contract, Command Deck brief | 38/38 | 38/38 |
| Governed draft privileges, protected gateway, governed draft PostgreSQL, production-shaped PostgreSQL | 28/28 | 28/28 |
| Migration fingerprint, target, split-manifest tests | 14/14 | 14/14 |
| Max; mission; Paige; tenant; Signal | 3246/3247 plus one todo; 248/254; 242/242; 35/35; 327/329 | Same counts |
| AMO; Scout owner evidence; Levi Scout; portal; SPEC-071 outbound; Scout queue | 498/544; 201/206; 132/133; 51/51; 5/12; 1/1 | Same counts |

The Levi failure is the inherited missing `psql` client executable. The
inherited failures remain seven SPEC-071, 46 AMO, five Scout owner-evidence,
six mission, and two Signal. The 005I baseline also records two SPEC-118
failures and one AO setup cancellation; these were not rerun on 005J and are
not claimed resolved. Portal initially had one parallel-run teardown failure;
the suite passed 51/51 when rerun alone. No reproducible new regression is
established. An initial migration-unit invocation lacked the local PostgreSQL
binary path (13/14); the identical tests passed 14/14 with that path set.

Protected PostgreSQL suites verify the ordinary runtime role cannot access
draft history, review, gateway claims, protected DDL, or elevated roles. The
protected service stays unmounted and there is no direct database fallback.
No provider, outbound delivery, sending, live issuer, or gateway was activated.

**Repository 005J: partial / NO-GO.** The newly covered rollback phases and
Analytics cron/grant probe pass, but the remaining authorized cron/provider
branches, earlier preparation phases, durable receipt recording, and faithful
historical replay are not accepted. **Production: NO-GO.** Dedicated identity
custody, isolated restore evidence, migration recording and approval, final
retention/erasure policy, inherited reliability failures, and independent P0
clearance remain separate gates. This branch is not merged or deployed.
