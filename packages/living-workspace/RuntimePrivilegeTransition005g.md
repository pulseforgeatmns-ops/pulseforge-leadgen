# 005G prepared runtime and grant verification

Repository-only evidence for the branch based on 005F
`a6376911a184067b7cdfe6ac182d2d49d2c78a5d`. The release branch was
`e3b87b076a21df6cc4117faeb4ce357973d9a7a0` at initial verification,
then advanced to `c76353251d3ddb44a2f44d4e4777414ef40cdef1` during
the work. The intervening Atlas Integration E merge (#1330) changes only
Atlas mission panel assets, review/collaboration services, tests and its
acceptance document. It adds an `acquisition_missions` SELECT to the Atlas
review path, for which the disposable manifest already grants SELECT.
There is no changed-file overlap with 005G. Combined runtime behavior at
the new release HEAD remains unverified because this isolated branch did
not merge that release work.
No release merge, production role change, migration, provider call, or
activation is part of this work.

## Confirmed DDL closure

Each row is an active call path. `PF_PREPARED_RUNTIME_SCHEMA=1` runs a
read-only prerequisite check; the original default behavior remains in the
helper. `scripts/prepareRuntimeSchema005d.js` invokes the original helper
before ordinary runtime with the existing explicit approval and exact-owner
checks. It emits one result per step.

| Helper and active caller | Owner preparation | Prepared runtime / operational DML | Coverage |
| --- | --- | --- | --- |
| `leadgen.js` `ensureSetterQueueColumns`, `ensureCompanyColumns`, `ensureScoutQueue`; Scout save and target resolution | `scout_agent_queue`: prospect/company fields, queue table, unique index, legacy queue deduplication, vertical/location/threshold backfills, prospect vertical normalization | Columns and unique index key columns verified. Queue normalization runs at preparation; prepared Scout verifies normalized prospect verticals. Queue count updates remain operational DML. | PostgreSQL prepared check, nonunique index refusal, populated prospect backfill, queue count update, Scout queue suites |
| `maxAgent.js` `ensureCalQueueTable`; Max digest | `max_cal_queue`: call queue and dispositions tables/indexes. Refuses populated legacy integer-key queue before the historical default helper can drop it. | UUID column type, columns and indexes checked; no repair attempt. | Missing-index fail closed; populated legacy queue refusal; Max suites |
| `paigeAgent.js` `ensurePendingCommentsLinkedInColumns`; canonical Paige persistence | `paige_pending_comments`: columns and two constraints including `dialogue` format | Columns, constraint identity and `dialogue` definition checked. Paige draft/media writes use existing stores. | Prepared check, draft/media persistence, Paige suites |
| `analyticsAgent.js` `ensureSchema`, `ensureBufferMetricsSchema`; analytics run and metric refresh | `analytics_agent`: analytics tables and additive fields | Required columns checked; metric updates remain in the agent. | Prepared checks and bounded reads; no external metric fetch |
| `veraAgent.js` `ensureSchema`; Vera run after credential gate | `vera_last_review`: company timestamp field | Field checked; company timestamp update remains operational DML. | Prepared check and synthetic company update; no GBP call |
| `setterHandoffAgent.js` `ensureSetterQueueColumns`; Setter run | `setter_handoff`: prospect fields | Fields checked; setter visibility recomputation remains operational DML. | Prepared check, synthetic recomputation, Setter suites |

Source review found `routes/cron.js` monitor-state DDL, `routes/client.js`
client-table DDL, auth role-constraint refresh, and the primary API/Setter
schema helpers already guarded by the 005D–005F prepared branch.
`services/anchorEmailRecoveryRetirement.js` applies its DDL only through a
separate explicitly confirmed operator action. Historical migrations,
backfills, and test-only SQL are not ordinary startup or request-time DDL.

## Explicit disposable API grants

The exact grants exercised in the 005G PostgreSQL acceptance test are in
[`test/fixtures/runtimePrivileges005g.sql`](../../test/fixtures/runtimePrivileges005g.sql).
The fixture revokes PUBLIC database CONNECT and public-schema USAGE/CREATE,
then grants the synthetic API role CONNECT and schema USAGE. It enumerates
table SELECT/INSERT/UPDATE/DELETE and sequence USAGE by named object. It
grants no public-schema CREATE, role administration, protected Living
Workspace table access, protected function EXECUTE, or gateway credentials.
`pg_catalog.pg_advisory_xact_lock(integer,integer)` needs no additional
application-specific grant in this PostgreSQL instance; the test checks its
EXECUTE privilege. Table-level writes are used where existing dynamic SQL
and `RETURNING *` make a narrower column grant impractical in this probe.

This manifest is **exact for the exercised test paths**, not a certified
minimum for every production route, cron job, and agent run. Runtime SQL in
unsimulated worker/provider paths may require additional named grants.
No blanket grant over all public tables or sequences is used. The ordinary
API role is checked against every installed Living Workspace protected table
for SELECT/INSERT/UPDATE/DELETE denial, and every gateway function for
EXECUTE denial. It cannot set the migration-owner or gateway role.

## Populated PostgreSQL 18.7 acceptance

`node --test test/preparedRuntimeSchema005d.test.js
test/runtimeMaxCalQueuePreparation005g.test.js`: 3/3.

The disposable test installs the governed draft, gateway authority, session
snapshot, and durable challenge migrations in order. A preexisting tenant,
company, prospect, pending comment, and analytics record survive owner
preparation. The preexisting prospect vertical is normalized to `unknown`.
The accepted operator-objectives migration is applied to the same synthetic
database. The test covers real Express startup, admin login, durable
session, tenant switch, user create/update, Command Deck, CRM prospect
insert/read, strategic objective create/update, AMO mission and audit writes,
paused-provider refusal, Scout queue bookkeeping, Paige draft/media writes,
analytics reads, Vera timestamp update, Setter visibility recomputation,
Signal and attribution checks, portal, scheduler listing, shutdown and
restart with the same session and tenant. External providers, background
workers, sending and execution remain disabled. The public-schema relation,
column and constraint counts remain unchanged across prepared runtime and
restart. Removing Max's required queue index causes an explicit missing
prerequisite error; restoring it recovers the check. A populated integer-key
legacy queue is refused without dropping its row.
The general schema preparation is performed by the disposable `postgres`
bootstrap owner with an exact-role check. The Living Workspace protected
migrations use their distinct `lw_migration_owner` role. A non-superuser
general migration-owner rehearsal is still required before production use.

The owner preparation runner logs completed and failed steps. A failure
receipt explicitly marks `partialApplicationPossible: true`. Existing steps
are not universally transaction-scoped, so a failed multi-statement step
may leave partial schema changes requiring operator inspection and forward
recovery. The test confirms honest recording, **not atomic rollback of every
preparation step**. This remains a repository acceptance limitation.

## Regression comparison

Same commands ran on this branch and the exact 005F source archive. The
initial release archive ran the focused groups available on that reference;
mission, Paige, tenant, and Atlas suites also ran at the advanced release HEAD.

| Command or group | 005G | 005F | Release where run |
| --- | ---: | ---: | ---: |
| Scout queue, Paige PostgreSQL, Setter, Max/portal, protected gateway focused groups | 74/74 | 74/74 | 64/64 at initial release HEAD; gateway files absent |
| `npm run test:mission` | 248/254 | 248/254 | 248/254 at current HEAD |
| `npm run test:paige` | 242/242 | 242/242 | 242/242 at current HEAD |
| `npm run test:tenant` | 35/35 | 35/35 | 35/35 at current HEAD |
| `npm run test:signal-v1` | 327/329 | 327/329 | not rerun |
| `npm run test:anchor-portal` | 51/51 | 51/51 | not rerun |
| `npm run test:max` | 3246 passed, 1 skipped, 0 failed | same | not rerun |
| `npm run test:scout:levi` | 132/133 | 132/133 | not rerun |
| `spec071ExecuteOutbound.test.js` (mock sender) | 5/12 | 5/12 | not rerun |
| `npm run test:amo` | 498/544 | 498/544 | not rerun |
| `npm run test:scout-owner-evidence` | 201/206 | 201/206 | not rerun |
| Current release Atlas Integration E tests | branch does not contain new tests | branch does not contain new tests | 19/19 |

The six mission, two Signal, seven SPEC-071, 46 AMO, and five Scout owner
evidence failures reproduce with the same counts and names on 005F.
The previously reported SPEC-118, `psql ENOENT`, and AO setup failures
were not rerun and remain open. Matching failures are not P0 clearance.

## Gate and production transition

**Repository 005G: partial / NO-GO for full acceptance.** The opt-in
prepared path now covers the confirmed Max, Scout, Paige, analytics, Vera,
and Setter DDL in this inventory, and the real Express probe passes with
explicit grants. The grant manifest does not yet cover every active
scheduled job and provider-disabled agent path. Atomic recovery of every
owner-preparation step is unproved, as is a complete populated-schema
historical migration replay. These gaps prevent a complete least-privilege
claim.

**Production: NO-GO.** Future transition requires independent inventory of
all live SQL paths, approved migration-owner execution and recording,
populated restore proof, dedicated production roles and credentials,
independent gateway and issuer custody, P0 reliability clearance, final
retention policy, and explicit release authorization. This branch changes
none of those production controls.
