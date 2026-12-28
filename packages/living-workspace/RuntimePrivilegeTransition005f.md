# 005F runtime DDL closure: repository evidence and remaining gates

This is an isolated, incomplete repository implementation based on 005E
`e7c9ccf763fc7bb43cdf9049491d597212cc4055`. At inspection, the release
reference remained `e3b87b076a21df6cc4117faeb4ce357973d9a7a0`.
Neither branch is changed here. `PF_PREPARED_RUNTIME_SCHEMA=1` remains opt in;
the release-default path still runs the existing schema helpers.

## Converted active DDL

The table identifies the source of the old DDL and its active caller. Each
source now checks named objects through `utils/preparedRuntimeSchema.js` in
prepared mode. The matching step in `scripts/prepareRuntimeSchema005d.js`
runs the original helper with owner credentials and records the step. All
objects are in `public`. The preparation script still requires explicit
approval, an exact owner role, and schema CREATE privilege.

| Source helper | Active invocation | Prepared objects / preparation step | Residual risk |
| --- | --- | --- | --- |
| `services/operatorScorecardPersistence.js` | scorecard reads and writes | scorecard tables / `operator_scorecards` | column shape checked; full privilege set not verified |
| `services/emmettOutboundPersistence.js` | outbound evidence persistence | Emmett outbound tables / `emmett_outbound` | operational DML not exercised under minimal grants |
| `services/commandDeckPriority.js` | Command Deck priority read and reconcile | priority table / `command_deck_priority` | browser path not exercised with minimal grants |
| `utils/missionBoundCrmSchema.js` | Max admission and governed outbound adapter | company fields and index / `mission_bound_crm` | authorization behavior needs targeted role test |
| `utils/openSignalGate.js` | Riley, warm routing, ICP, Brevo events | enum, email-event fields and indexes / `open_signal` | provider paths disabled in test |
| `packages/scout/memory/MemoryStore.js` | Scout memory persistence | memory tables and indexes / `scout_memory` | full worker path not exercised |
| `services/aicPersistence.js`, `utils/cogSchema.js` | AIC and COG persistence | respective tables and indexes / `aic`, `cog` | operational writes not exercised under minimal grants |
| `services/preparedCadenceAnnotationPersistence.js` | cadence annotations | annotation table / `prepared_cadence` | backfill script is separate |
| `utils/acquisitionTargetsSchema.js`, `utils/scoutSkipLog.js` | Scout targets and skip logging | targets and skip log/view / `acquisition_targets`, `scout_skip_log` | Scout worker disabled in Express smoke |
| `utils/agentObservability.js`, `utils/scoutPersonalizationEvidence.js` | agent run evidence and Scout personalization | evidence tables / `agent_observability`, `scout_personalization` | audit DML still needs targeted grants |
| `utils/prospeoBreaker.js`, `utils/emailEventIdentitySchema.js` | provider accounting and event ingestion | usage and event identity objects / `prospeo_usage`, `email_event_identity` | no provider calls tested |
| `services/tenantMailbox.js` | mailbox store operations | seven mailbox tables and indexes / `tenant_mailbox` | no send attempted; runtime DML unverified |
| `packages/capabilities/playbook/PostgresClientPlaybookStore.js` | client intelligence handoff | playbook table and indexes / `client_playbooks` | targeted DML unverified |
| `packages/capabilities/discovery/PostgresDiscoveryProfileStore.js` | mission runtime | discovery table and indexes / `discovery_profiles` | targeted DML unverified |
| `packages/capabilities/contentGeneration/SocialContentStore.js` | Paige social routes and content review | social artifact table, constraints and index / `social_content` | historical PUBLISHED backfill remains owner-side; targeted DML unverified |
| `packages/capabilities/paigeOrganicSocial/store.js` | Paige organic service | organic social tables / `organic_social` | no publishing tested |
| `packages/max/scoutAcquisition/AcquisitionState.js` | Command Deck and operating evidence | acquisition state table / `acquisition_intelligence` | targeted DML unverified |
| `packages/penny-paid-acquisition/accountResolution.js` | Penny agent | ad-account table / `penny_ad_accounts` | Penny agent not run |
| `services/websiteOpportunityPersistence.js`, `utils/studioSubstralScoutSchema.js` | website assessment and Studio Scout | opportunity tables and prospect fields / `website_opportunities`, `studio_substral` | worker disabled; full SQL shape not checked |
| `services/emmettTenantMailboxCapacity.js`, `services/tenantOutreachScheduler.js` | capacity gate and scheduling | capacity and scheduled-send tables/indexes / `tenant_mailbox_capacity`, `tenant_outreach_scheduler` | scheduling and sending not invoked |
| `dbClient.js`, `utils/publishPipeline.js` | pending comment publication | `pending_comments.posted_at` / `pending_comment_publish` | publishing not invoked |

The preparation script is independently invoked. No converted helper is
called by that script in prepared mode. Original DML outside schema helpers
is retained. The `SocialContentStore` legacy-status backfill runs only in the
owner preparation path in prepared mode.

## Active dependencies still requiring separation

These are confirmed calls, not merely search hits. They prevent a claim of
complete DDL closure:

| Source | Invocation and objects | Required next boundary |
| --- | --- | --- |
| `leadgen.js` `ensureScoutQueue`, `ensureSetterQueueColumns`, `ensureCompanyColumns` | Scout target resolution and lead persistence; `scout_queue`, `prospects`, `companies` | owner-side preparation must preserve queue normalization/backfill DML and prepared runtime must retain queue writes |
| `maxAgent.js` `ensureCalQueueTable` | Max digest; `cal_queue`, `call_dispositions` | replace destructive legacy integer-key repair with an explicit owner decision; never drop populated table during runtime |
| `paigeAgent.js` `ensurePendingCommentsLinkedInColumns` | Paige run; `pending_comments` columns and constraints | owner-side preparation plus read-only constraint/column checks |
| `analyticsAgent.js` `ensureSchema`, `ensureBufferMetricsSchema` | analytics run and Buffer metric refresh; `post_analytics`, `content_performance_summary` | owner-side preparation and prepared checks, preserving metric writes |
| `veraAgent.js` `ensureSchema` | Vera run; `companies.last_review_check` | owner-side preparation and prepared column check |
| `setterHandoffAgent.js` `ensureSetterQueueColumns` | Setter handoff run; `prospects` setter fields | owner-side preparation and prepared column check |
| `utils/canonicalVerticals.js` | vertical normalization path; client/prospect check constraints | distinguish operator backfill from routine reads before conversion |

Additional DDL-bearing modules (`server.js`, `routes/api.js`, `routes/setter.js`,
`utils/usersRoleConstraint.js`, `services/anchorEmailRecoveryRetirement.js`,
and historical migrations/scripts) require call-path classification against
005D/005E coverage. The Anchor retirement DDL documents an explicit operator
step, not startup. Source search alone does not prove it active.

## Privilege boundary and acceptance evidence

The 005E Express test still uses `GRANT SELECT,INSERT,UPDATE,DELETE ON ALL
TABLES` and sequence-wide grants over the preexisting public schema. This
proves non-ownership and no CREATE privilege; it **does not prove least
privilege**. The 005F extension applies all four accepted Living Workspace
migrations in the same disposable database, then explicitly revokes all
protected-table access from the synthetic API role. The role is denied draft
read/revision/review writes, gateway claim/key reads, table ALTER, and `SET
ROLE` to migration owner or gateway. This is a protected-domain denial test,
not an exact operational grant manifest.

An exact runtime grant manifest remains unverified. It must be derived from
the SQL actually exercised by session, tenant, CRM, Max, Scout, AMO, outbound,
Signal, portal, and audit paths, including row locks, sequences, functions,
and advisory locks. A role with only those named privileges must pass the
same populated Express and operational suite. A list inferred from table
presence would be speculative, so no deployable GRANT script is asserted.

The populated synthetic test retains a preexisting tenant, company and
prospect through preparation and checks the CRM foreign-key join. It tests
login, session persistence, tenant switch, user create/update, Command Deck,
CRM insertion, mission persistence, audit write, paused provider refusal,
portal, and completed startup phases on PostgreSQL 18.7. It does not yet
cover a populated Scout queue, backfill recovery, owner-preparation failure
rollback, restart, or full worker paths.

The separate 004Y production-shaped and 004R protected-gateway PostgreSQL
suites continue to test gateway claims, replay, audit rollback, role
separation and immutable history. Their gateway role is independent of the
ordinary Express API role.

## Reproducible checks on this branch

All PostgreSQL commands require `PATH` to include the disposable PostgreSQL
18 binaries and `LD_LIBRARY_PATH` to include its packaged libraries.

| Check | 005F result | Same command on 005E and release where run |
| --- | --- | --- |
| `node --test test/preparedRuntimeSchema005d.test.js` | 1/1; PostgreSQL 18.7, Express, protected denial | prior 005E test 1/1; 005F additions not present |
| `node --test test/livingWorkspaceProtectedGatewayPg18.test.js test/livingWorkspaceProductionShapedPg18.test.js` | 10/10 | not rerun on baselines |
| `npm run test:capabilities` | 102/103; SPEC-031 failure | 102/103 on 005E and release, same failure |
| `npm run test:aim` | 22/22 | not rerun on baselines |
| `npm run test:aic` | 14/14 | not rerun on baselines |
| `npm run test:osi` | 18/18 | not rerun on baselines |
| `npm run test:eoi` | 38/39; SPEC-117 failure | 38/39 on 005E and release, same failure |
| `npm run test:tenant` | 35/35 | not rerun on baselines |
| `npm run test:mission` | 248/254; six existing failures | 248/254 on 005E and release, same failure names |
| mailbox/capacity/open-signal focused tests | 57/63; six SPEC-256 failures | 57/63 on 005E and release, same failure names |
| Living Workspace projection, Max navigation, browser, Command Deck | 53/53 | not rerun on baselines |
| Command Deck brief and Studio Scout focused tests | 20/20 | not rerun on baselines |

The previously reported SPEC-118, SPEC-071, AMO, `psql ENOENT`, and AO
identity failures were not independently rerun in this check. They remain
open baseline items and are not counted as resolved.

## Release gate

Repository acceptance: **NO-GO for completed 005F**. The converted paths are
reviewable, but active DDL remains and minimum operational grants have not
been demonstrated. Production role transition and Living Workspace
activation remain **NO-GO**. Existing P0, retention, credential custody,
migration recording, and explicit release approvals remain unchanged.
