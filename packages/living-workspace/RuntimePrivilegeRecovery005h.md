# 005H restricted runtime and preparation recovery evidence

This isolated candidate starts at 005G `d0fec77e654829428f063eb640396fec5226867f`.
The release reference remained `c76353251d3ddb44a2f44d4e4777414ef40cdef1`
at verification. No release work was merged. All database work below uses synthetic
records in disposable PostgreSQL 18.7. The test role and grants are not a
production privilege transition.

## Prepared owner steps and recovery

`scripts/prepareRuntimeSchema005d.js` continues to require an explicit approval
flag, exact `current_user`, and schema `CREATE`. Its seven final steps for
`pending_comment_publish`, Scout, Max call queue, Paige pending comments,
Analytics, Vera, and Setter now run each action on one pinned connection inside
`BEGIN`/`COMMIT`, with a shared transaction advisory lock to serialize those
seven owner steps across concurrent preparations. A prepared receipt is emitted only after `COMMIT`; an action
failure attempts `ROLLBACK` and records whether rollback succeeded. The Max
precheck still refuses a populated legacy integer-key call queue before the
historical helper could drop it. The default release path is unchanged.

The PostgreSQL test interrupts the actual Scout vertical backfill after its
write, verifies that the old value remains, retries, and obtains the normalized
value. It also interrupts DDL and insert inside a generic transactional step,
verifies the table is absent and no prepared receipt was emitted for that step,
then retries successfully. A concurrent step waits on the owner advisory lock
and cannot create its table until the first transaction commits. Running the complete preparation twice leaves the
same schema object counts and existing records. Runtime restart does not rerun
owner preparation. The test does not establish atomicity for the earlier
005D–005F steps: many use shared module pools and execute multiple statements
outside one transaction. Their failed-step receipt still states
`partialApplicationPossible: true`. An operator must inspect and forward-recover
those phases before treating the whole preparation sequence as recoverable.

## Executed path and SQL grant evidence

The only grant manifest is `test/fixtures/runtimePrivileges005g.sql`. Additional
grants in 005H are limited to SQL observed while running Analytics without
provider credentials. All named rights remain explicit; the role has no schema
`CREATE`, table ownership, role administration, gateway credential, or Living
Workspace protected-table privilege.

| Entry and authority gate | SQL dependency exercised in disposable test | Grant evidence | Remaining coverage |
| --- | --- | --- | --- |
| `server.js` prepared startup, authenticated login, tenant switch, user administration, Command Deck, CRM, objectives and AMO; synthetic session | `clients`, `users`, `session`, `companies`, `prospects`, `tenant_workspaces`, `operator_objectives`, `missions`, `acquisition_missions`, execution audit, and named sequences | 005G Express acceptance and 005H retry use the restricted role; object counts do not change | Other production routes and tenant variants not exhaustively traversed |
| `leadgen.js` Scout queue bookkeeping; provider run held | `scout_queue` INSERT/UPDATE/SELECT and sequence USAGE, prospect SELECT; unique index and vertical prerequisite | `upsertQueueItem` insert and conflict update, `refreshQueueCounts`, and prepared checks execute under restricted role | Full Scout research and provider-dependent paths not run |
| `maxAgent.js` call queue schema check and Command Deck reads; autonomous execution held | catalog reads for queue/index; Command Deck canonical reads | Prepared check and UI reads pass | Full Max `run()` may enter operational triggers, so its full SQL privilege set is unverified |
| `setterHandoffAgent.run({client_id:901})`; tenant 901 has no Sheets handoff | `clients` SELECT; `prospects` read/update by visibility recomputation | Real run completes under restricted role with synthetic prospect | Tenant 1 Sheet-enabled path and `agent_log` outcome differ |
| `analyticsAgent.run()` twice; Facebook/Buffer credentials absent | `post_analytics` SELECT/UPDATE, `content_performance_summary` INSERT then conflict UPDATE, `agent_log` INSERT, `agent_run_health` INSERT/RETURNING and sequence USAGE | Exact new table and sequence grants in manifest; two runs pass, no provider calls | Provider metrics fetch and stranded alert path remain untested; alert dispatch and metrics-write SQL may need further grants |
| `veraAgent.run()` with credentials absent | tenant configuration SELECT; no external review operation | Startup gate refuses provider execution without credentials | Review ingestion and company update path unverified as an agent run; synthetic company update tested directly |
| Paige social artifact and organic media stores; generation held | `paige_social_content_artifacts` INSERT/SELECT; `paige_media_assets` INSERT/UPDATE/SELECT | Existing 005G acceptance retained | Live Paige generation and publish path not run |
| Signal, attribution, portal and tenant scheduler read | prepared catalog checks; portal and schedule SELECT | 005G acceptance retained; Signal/portal suites run | Signal delivery, scheduled send enqueue/claim and tenant mailbox polling not run |
| AMO and governed outbound hold | mission/audit INSERT/SELECT, spend policy UPDATE, paused reservation refusal | Existing 005G acceptance retained; SPEC-071 mock tests run separately | Outbound execution intentionally not run; no send authority established |

`routes/cron.js` can dispatch Scout, Max, Paige, Analytics, Vera, Setter and
other agents when its cron secret is supplied; this test never supplies it.
`PF_DISABLE_BACKGROUND_WORKERS=1`, `SCOUT_LEVI_RESEARCH_ONLY_ENABLED=0`, and
`MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED=0` hold the independent startup workers
for the synthetic Express probe. Those flags prove inactivity in that probe,
not inactivity of authorized production cron routes. Scheduler and provider
paths outside the rows above therefore remain explicit grant blockers.

## Populated schema and protected boundary

The disposable fixture contains a tenant, users/session, company and prospect,
pending comment, Analytics row, then installs operator objectives and the four
accepted Living Workspace migrations. It exercises mission and audit writes,
Paige artifacts, prospect visibility, Scout queue counts, Signal/attribution
checks, portal and scheduler reads. Preexisting company/prospect and content
rows survive preparation. The Scout normalization is tested for rollback and
retry. PostgreSQL identity checks confirm `NOSUPERUSER`, `NOCREATEDB`,
`NOCREATEROLE`, `NOINHERIT`, database `CONNECT`, schema `USAGE`, and no schema
`CREATE`. Direct draft, revision, review, gateway claim/key, immutable-history
DDL, and `SET ROLE` attempts fail. The test checks all installed protected
tables and gateway functions for denied table/execute privileges. No draft
route, gateway, signing, erasure, or outbound action is activated.

This fixture does **not** replay a complete populated historical application
migration sequence, verify every foreign key and sequence across every
operational table, or rehearse recovery of all earlier owner phases.

## Regression comparison

Current branch results after the changes below use the same commands and
match the reported 005G counts:

| Command | 005H | 005G comparison |
| --- | ---: | ---: |
| PostgreSQL prepared and rollback tests | 4/4 | 3/3 before new rollback test |
| `npm run test:mission` | 248/254 | 248/254 |
| `npm run test:paige` | 242/242 | 242/242 |
| `npm run test:tenant` | 35/35 | 35/35 |
| `npm run test:signal-v1` with PostgreSQL 18.7 on `PATH` | 327/329 | 327/329 |
| `npm run test:amo` | 498/544 | 498/544 |
| `npm run test:scout-owner-evidence` | 201/206 | 201/206 |
| `npm run test:max` | 3246 passed, 1 todo, 0 failed | same |
| `npm run test:anchor-portal` | 51/51 | 51/51 |
| `npm run test:scout:levi` | 132/133 | 132/133 |
| `node --test test/scoutQueue.test.js` | 1/1 | not rerun on 005G |
| `spec071ExecuteOutbound.test.js` | 5/12 | 5/12 |
| Living Workspace projection/navigation/presentation/contracts and Command Deck group | 38/38 | affected group had no changed runtime contract |

The first Signal run lacked `initdb`/`pg_ctl` on `PATH` and produced 16
additional environment failures; rerunning with PostgreSQL 18.7 restored the
two inherited failures. SPEC-118, `psql ENOENT`, and AO setup failures were
not rerun. The seven SPEC-071, 46 AMO, five Scout owner-evidence, six mission,
and two Signal failures remain inherited; no P0 gate is cleared.

## Verdict and next bounded acceptance work

**Repository 005H: partial, NO-GO for full acceptance.** The seven 005G owner
steps have tested transaction and retry behavior, and the expanded restricted
role probe passes. The manifest remains exact only for the tested paths.
Before a least-privilege claim, exercise or prove inactive every authorized
cron and worker path, including full Scout research, Max autonomous triggers,
Analytics provider and alert branches, Vera review ingestion, Paige generation,
tenant scheduling, and outbound hold/claim checks. Grant each newly observed
SQL operation by named object and rerun the real application under that role.
Rehearse forward recovery and ledger capture for every earlier 005D–005F owner
step on a populated synthetic database; the new per-step transaction boundary
does not retroactively cover them.

**Production: NO-GO.** Production identity, migration owner, dedicated roles,
credential custody, populated restore, historical migration recording, final
retention policy, and independent P0 clearance remain separately gated. No
production database, grant, credential, deployment or release branch changed.
