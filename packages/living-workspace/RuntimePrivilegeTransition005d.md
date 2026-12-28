# 005D restricted-runtime compatibility boundary

**Status: partial repository implementation; production role transition NO-GO.**
The release-default path is unchanged. `PF_PREPARED_RUNTIME_SCHEMA=1` is an
isolated opt-in for the two converted paths below; it does not activate Living
Workspace authority. The explicit `scripts/prepareRuntimeSchema005d.js` entry
point requires `PF_SCHEMA_PREPARATION_APPROVED=1`, an exact
`PF_SCHEMA_PREPARATION_EXPECTED_ROLE`, and a schema-CREATE capable connection.
No production use or migration recording is authorized by 005D.

## Confirmed active DDL inventory and disposition

The source search for DDL terms finds 96 non-test JavaScript files, including
comments and dormant code. This table records confirmed invocation paths;
the remaining files require call-graph and real-app coverage before cutover.
`CREATE TABLE IF NOT EXISTS` and `ALTER ... IF NOT EXISTS` still require
privileges; existence does not make the statement safe for a restricted role.

| Source/function | Trigger and objects | Backfill/repetition, privilege, replacement and risk |
| --- | --- | --- |
| `middleware/auth.js` `ensureUsersTable` | `initAuth` during startup and portal readiness; `users`, columns, role constraint | DDL and role constraint refresh need ownership; email-verification NULL backfill uses UPDATE. Converted opt-in runtime path checks columns/constraint read-only; explicit owner preparation retains existing DDL/backfill. Admin bootstrap INSERT remains runtime DML. Missing prepared schema fails. |
| `utils/clientContext.js` `ensureClientArchitectureOnce` | `runClientsStartup`, tenant functions; `clients`, scoped tables, prospect status constraint | Repeated DDL, tenant seed/upsert, data normalization, sequence `setval`; owner preparation retains these semantics. Converted opt-in runtime path checks columns, constraints, and base tenant, then returns. Pre-existing production client column types and backfill needs must be validated before use. |
| `utils/anchorPortalSchema.js` `ensureAnchorPortalTables` | Portal readiness on startup; eight portal tables and indexes, `users` role constraint | Creates/alters and verifies portal schema. Not converted; 005D restricted probe reports `must be owner of table users`. Existing portal migration/owner path must replace runtime DDL without weakening portal readiness. |
| `server.js` startup ensures | Startup invokes Closer, Scout, ICP, email, Mira, lifecycle, AO, Signal, attribution and other helpers | Many CREATE/ALTER paths; current errors are logged and startup continues. Not converted. Each must have owner preparation, verified schema, and correct failure behavior before role cutover. |
| `routes/api.js` `ensureProspectSetterAssignmentSchema`, `ensureAgentLogStatusSchema`, `ensureLinkedInSlotTestSchema` | Request-time route calls; `prospects`, `agent_log`, `pending_comments` | ALTER paths require table ownership. Not converted; route tests must prove no lazy DDL under restricted role. |
| `services/tenantWorkspace.js` `ensureTenantWorkspaceSchema` | Tenant workspace calls; `clients`, `tenant_workspaces` | ALTER/CREATE path. Not converted; tenant-selection and account-management acceptance required. |
| `services/acquisitionMissionPersistence.js` `ensureAcquisitionMissionSchema`, `ensureExecutionAuditSchema` | AMO operational calls; mission, outcome, audit tables/indexes | CREATE/ALTER paths recur during mission operations. Not converted; AMO execution and audit contracts prevent skipping these without prepared-schema proof. |
| `packages/mission-engine/PostgresMissionStore.js` `ensureSchema` | Mission store CRUD; missions and audit tables/indexes | Lazy CREATE path on normal operations. Not converted. |
| `utils/emailVerificationSchema.js`, `utils/aoFieldSchema.js`, `utils/miraSchema.js`, `utils/placesCostAttribution.js` | Startup; prospect, AO, capture, attribution tables | Confirmed CREATE/ALTER and some data normalization. Not converted. |

The prepared-mode checks are bounded catalog reads. They do **not** prove
that every column type, index, default, foreign key, backfill, or historical
record is correct. The owner-side script reuses legacy preparation only for
auth and client architecture; it is **not** a complete, recorded migration
sequence. An owner-generated application record must eventually include
source SHA, SQL/script digest, actor, database, time, result, and verified
catalog state before any live role transition.

## Disposable PostgreSQL 18.7 evidence

The synthetic 005C restricted probe returned `/healthz` 200 and login POST
500, with DDL denial. `test/preparedRuntimeSchema005d.test.js` prepares the
converted paths as owner, grants ordinary DML and sequence permissions to a
non-owner test login, and starts actual `server.js`. It verifies no schema
CREATE permission, DDL denial, `/healthz` 200, login page 200, admin login
302, stored session, authenticated Command Deck 200, and no Living Workspace
tables. Other startup helpers still emit DDL permission failures. These are
real unresolved compatibility blockers; health and login do not establish
complete operational acceptance.

## Future transition sequence

1. Verify the live API connection identity from its existing pool without
   exposing `DATABASE_URL`; inventory all request and worker DDL call paths.
2. Rehearse the current populated schema, including role, sequence, function,
   default and index state, in a separately authorized recovery copy.
3. Move remaining startup and lazy DDL/backfills into controlled owner-side
   migrations. Preserve authorization and audit behavior; replace each runtime
   ensure with a read-only, shape-aware prerequisite check.
4. Provision a distinct API login with only proven operational DML, sequence,
   function and lock rights. It must have no schema ownership, role admin,
   protected draft, key-admin or gateway claims access. Keep gateway,
   challenge, issuer and migration owner separate under 004G–004Z contracts.
5. Run complete Express, tenant, CRM, Max, Scout, AMO, outbound, audit and P0
   acceptance with the actual restricted role. Confirm all startup phases and
   request paths succeed before any future credential switch.

No production credential, grant, migration, deploy, issuer, gateway, review,
outbound or retention action was performed for this repository milestone.
