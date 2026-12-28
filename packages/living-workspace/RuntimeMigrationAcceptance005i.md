# 005I restricted runtime and historical migration acceptance

This isolated branch starts at 005H
`e1d798498a00467d11680d917b1fd8acb8421639`. The release reference was
`c76353251d3ddb44a2f44d4e4777414ef40cdef1` at initial verification,
then advanced during this work to `ca70c222a4f057a92ed7b7c6f75a0b7e2850547c`
through Atlas Integration F (#1332). The added offline measurement review,
panel rendering, tests, and documentation do not overlap 005I files. Its
`acquisition_missions` read uses an already named SELECT grant, but combined
runtime behavior is not verified on this unmerged branch. The exact new
release archive's Atlas collaboration and measurement suites passed 19/19;
its Max and mission suites also matched the previous release counts at
3246/3247 (one todo) and 248/254.
No release code, production
database, credential, provider, deployment, or P0 gate changed.

## Scheduled and agent path inventory

`routes/cron.js` has a legacy `CRON_SECRET` gate followed by
`isAgentEnabledForClient` for the generic `/cron/:agent` dispatcher. Some
research paths have an additional research-provider pause. An authorized
request sends its HTTP success response before the agent promise settles.
Consequently a successful cron HTTP response alone is not SQL or execution
evidence. The dispatcher can load these modules when their tenant and gate
permit it:

| Trigger and module set | Gate and database dependency | Isolated evidence and gap |
| --- | --- | --- |
| `scout`, `scout_unenriched_enrichment`, `enrich_prospects`, `tiered_enrichment`, `scoutExpansion`, `scout_levi` | Cron secret or dedicated Levi auth, tenant enablement, research pause, provider budget; prospect/company/queue/Scout ledgers and locks | Scout queue insert, conflict update and count refresh passed under restricted role. Full research and enrichment SQL/provider branches remain untested. |
| `max`, `max_decay`, `mira_digest`, `mira_transcription`, `mira_classifier`, `mira_router`, `warm_routing` | Cron or dedicated route authority; Max and Mira state, mission, audit, health and agent logs | Command Deck/Max reads and prepared queue checks passed. Autonomous Max and Mira writes remain untested. |
| `paige`, `paige_reflection`, `faye`, `link`, `vera`, `analytics`, `rex`, `penny` | Cron and tenant gate; provider and content approvals; content, review, analytics, observability and agent logs | Paige stores, credential-free Analytics run, stubbed Buffer metric update, stranded observability hold, and Vera missing-credential refusal passed. Generation, review ingestion, paid metrics and publishing remain untested. |
| `setter_handoff`, `handoff_utility`, `sync_setter`, `cal`, `cal_batch`, `sam`, `riley`, `warm_signal`, `emmett`, `tenant_outreach_executor` | Cron and tenant gate, recipient/contact eligibility, DNC, approvals, outbound hold, and provider credentials; prospects, mission, scheduler, touchpoint and audit stores | Tenant 901 Setter run and scheduler listing passed. Tenant 1 Sheets, inbound provider, contact execution and outbound paths remain untested. |
| Dedicated clarity, governed outbound tick/replies/control, Max attention, Scout diagnostics, Penny daily, pulse health, tenant mailbox poll, Signal shadow and Max context cleanup routes | Each dedicated handler has its own bearer/cron/feature gate; state and audit dependencies vary | Restricted Express denies a missing-secret `/cron/analytics`. Dedicated authorized paths were not invoked because their provider/outbound authority is outside this safe probe. |
| `server.js` background workers | `PF_DISABLE_BACKGROUND_WORKERS=1` disables Signal/Mira/warm routing/Anchor/outbound workers in the synthetic startup. Levi and Max research clocks have their own explicit flags. | All three disable flags were set in the real Express probe. This proves those workers inactive in that probe only; it does not prove production cron routes inactive. |

No provider stub is treated as evidence of external success. The Buffer stub
intercepts `axios.post` before `fetchBufferMetrics` is imported, accepts only
the Buffer URL, and returns synthetic metrics. The test verifies only the
resulting authorized PostgreSQL update. Missing credentials prevent Vera,
Facebook/Buffer in the ordinary Analytics run, and observability SMS/email
delivery. The stranded alert test records `sent=false` in the audit table.

## Explicit grant-to-SQL matrix

The tested manifest remains `test/fixtures/runtimePrivileges005g.sql`.
`SELECT`, `INSERT`, `UPDATE`, `DELETE`, and sequence `USAGE` below refer to
specific named objects in that file. A source-level reference is not called
an executed grant unless the restricted-role probe reached it.

| Named objects and grant | SQL operation / owner | Restricted-role evidence |
| --- | --- | --- |
| `clients`, `users`, `session`: SELECT; users/session INSERT/UPDATE; clients UPDATE | Express auth, session, user administration and tenant selection | Login, user create/update, tenant switch and session continuity passed. `session` DELETE grant remains unexercised by this probe. |
| `companies`, `prospects`: SELECT/UPDATE; prospects INSERT | CRM, Setter and Scout | Synthetic CRM insert/read and Setter visibility update passed. Vera's company update was tested as bounded SQL, not live review ingestion. |
| `tenant_workspaces`, `aim_models`, `cie_business_blueprints`, `cie_interview_sessions`, `emmett_schema_migrations`, `emmett_warmup_config`: SELECT; CIE sessions UPDATE | Tenant workspace/CIE/Emmett read projection and related persistence | Command Deck and startup passed, but no per-object SQL trace establishes that every one of these grants was used. CIE session UPDATE remains unexercised. |
| `missions`, `acquisition_missions`, `acquisition_mission_execution_audit`: SELECT/INSERT; `mission_audit_events` INSERT | Mission and AMO persistence | Synthetic mission, acquisition mission and audit insert/read passed. |
| `acquisition_knowledge_objects`: SELECT/UPDATE | Canonical acquisition knowledge | Schema check passed; operational UPDATE was not exercised. |
| `api_spend_policies`: SELECT/INSERT/UPDATE; `api_spend_policy_changes` INSERT and sequence; `api_usage_events`, `places_api_requests`: SELECT | API spend policy and usage reservation | Policy update and paused-provider refusal passed. Active reservation and usage-history branches remain unexercised. |
| `scout_queue`: SELECT/INSERT/UPDATE and `scout_queue_id_seq` USAGE | `leadgen.js` queue upsert and refresh | Insert, conflict update and count refresh passed. |
| `operator_objectives`: SELECT/INSERT/UPDATE | Strategic objective service | Create and update passed. |
| `paige_social_content_artifacts`: SELECT/INSERT; `paige_media_assets`: SELECT/INSERT/UPDATE | Paige stores | Synthetic content batch and media upsert/read passed. |
| `post_analytics`: SELECT/UPDATE; `content_performance_summary`: SELECT/INSERT/UPDATE | Analytics run and metric refresh | Two provider-free runs exercise summary insert and conflict update; stubbed Buffer metrics exercise post update. |
| `agent_log`: INSERT; `agent_run_health`, `agent_alert_dispatches`: SELECT/INSERT and named sequence USAGE | Analytics and observability | Success and stranded runs persist health and a failed-delivery alert receipt; no SMS/email call succeeds. |
| `tenant_outreach_scheduled_sends`: SELECT | Scheduler read | Tenant schedule listing passed; enqueue/claim permissions are not in this manifest or verified. |
| `users_id_seq`, `api_spend_policy_changes_id_seq`: USAGE | User and policy-change inserts | Both are named; user and policy change paths passed. Sequence positions were checked for users, Scout, and observability. |

The role remains `NOSUPERUSER`, `NOCREATEDB`, `NOCREATEROLE`, `NOINHERIT`.
It has database `CONNECT` and public schema `USAGE`, without `CREATE` or
ownership. Tests deny direct draft/revision/review/gateway claim/key reads and
writes, protected DDL, gateway function execution, and `SET ROLE` to gateway,
challenge, signing-key admin, and migration owner. The protected draft service
remains unmounted, with no direct database fallback.

**The manifest is not yet an exact production minimum.** Several named grants
in the table have only source-level or startup coverage; authorized cron and
worker branches can still require additional rights. No blanket grant was
added to suppress a privilege error.

## Owner preparation recovery

The seven 005G steps remain transaction-scoped under one advisory lock.
`agent_actions` and `monitor_state`, two earlier single-statement owner steps,
now use the same transaction boundary. Disposable PostgreSQL receipts show
`committed:true` only for these transaction-scoped steps. The full preparation
is run twice with stable schema counts and preserved synthetic records. The
existing test also interrupts Scout's backfill inside its transaction,
verifies rollback, and retries safely.

For a legacy autocommit phase, a controlled failure after its first committed
statement leaves its row present and emits `partialApplicationPossible:true`.
An idempotent, inspected retry completes without a duplicate. That proves the
receipt is honest for this pattern; it does not prove all earlier helpers are
idempotent or have checkpoints. Many 005D–005F steps still use shared module
pools and multiple statements. Their exact recovery behavior and full
preparation ledger capture remain open.

## Historical migration replay limit

There are 198 forward `.sql` files after excluding rollback files. The first,
`2026-06-22-closer-status-fix.sql`, contains psql meta-commands and an explicit
interactive `COMMIT` prompt. It cannot be passed to the Node PostgreSQL client
as plain SQL or silently auto-confirmed. Another file,
`2026-11-24-levi-scout-cycle-claim-unique.sql`, requires a separate precheck
and `CREATE INDEX CONCURRENTLY` outside a transaction. These are operator
migrations, not a generic replay batch.

In the disposable PostgreSQL 18.7 probe, temporarily excluding those two
operator files allows two forward migrations to apply. The next,
`2026-06-23-linkedin-slot-test.sql`, fails with SQLSTATE `42P01` because
`test/fixtures/revenueBaseSchema.sql` lacks `pending_comments`. The focused
`test/historicalMigrationReplay005i.test.js` reproduces that exact boundary.
The fixture intentionally captures only a bounded revenue base and is not a
restored production schema. Therefore **full available-repository migration
replay and production-schema restore compatibility remain unverified**. The
accepted four Living Workspace migrations still pass in their separate
populated synthetic PostgreSQL acceptance path.

## Regression and verdict

The exact 005I branch and the initially verified release archive were run with the same
PostgreSQL 18.7 tool path. Results matched for Max 3246/3247 (one todo),
mission 248/254, Paige 242/242, tenant 35/35, Signal 327/329, AMO 498/544,
and Scout owner evidence 201/206. Max and mission were rerun at `ca70c222`
and matched; the other broad suites were not rerun at that later SHA.
Levi Scout also matched at 132/133 on 005I and the initial release reference;
its one failure is the inherited `spawnSync psql ENOENT` because this test
environment's PostgreSQL 18.7 package lacks the `psql` client binary.
On 005I, portal passed 51/51, SPEC-071 outbound mocks 5/12,
Living Workspace/Command Deck 38/38,
migration unit tests 14/14, protected Living Workspace PostgreSQL suites
28/28, and Scout queue 1/1. The focused PostgreSQL suite,
including the historical blocker test, passed 6/6. The matching failures are
the inherited seven SPEC-071, 46 AMO, five Scout owner-evidence, six mission,
and two Signal failures. Focused SPEC-118 Max Ask tests matched on 005I and
release at 6/8, with the same two failed cases. The AO setup test also
matched at six passed and one cancelled: its hook receives an undefined
`pool` and then calls `.query`. Passing tests do not clear P0 gates.

**Repository 005I: partial / NO-GO.** Safe SQL grant and recovery evidence
expanded, but authorized operational paths and earlier owner phases remain
unverified, and the historical chain is blocked by the exact operator and
base-fixture prerequisites above. Next acceptance work needs a representative
restored schema or an approved complete base fixture, a controlled procedure
for operator migrations, per-phase recovery checkpoints, and provider-stubbed
coverage for each authorized cron/agent branch. Every new right must be tied
to a reached SQL statement. **Production: NO-GO.** Separate credential,
role-transition, restore, migration-recording, policy, and P0 authorization
gates remain unchanged.
