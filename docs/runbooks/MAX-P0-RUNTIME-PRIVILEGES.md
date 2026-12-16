# Max P0 database runtime separation

**Review only. Production transition is not authorized.** Jacob Maynard owns the decision. This procedure targets only the existing Pulseforge Render service `pulseforge-api-migration` and its existing PostgreSQL 18 database `pulseforge_production`. It makes no change to other databases, the protected release process, the freeze or the execution boundary.

## Production record and decision

The operator's 2026-12-15 23:15:13 UTC inspection of `8b9527c1dfaaa8923fc995b45647c0127ee2214d` is complete. Record `7cGzqz7JZpYLBk76qT2WzY` supplements the operational acceptance record.

* **PASS for retirement.** Tenant 10 returned `mode=legacy`, `retired=true`, `approvalOnFile=true`. The recovery reader validates the armed latch, null manifest and hashed retirement decision. Preserve `ANCHOR_EMAIL_RECOVERY_MAINTENANCE=false`. The research-only grant guard still requires literal maintenance true. This retired state does not authorize another grant or a send. See [state](../../services/anchorEmailRecovery.js), [decision](../../services/anchorEmailRecoveryRetirement.js) and [grant](../../services/scoutResearchOnlyGrant.js).
* **FAIL for production least privilege.** The application principal owns the database, has CREATEDB, CREATEROLE and CREATE in public, effectively owns all 13 inspected relations and can SELECT, INSERT, UPDATE, DELETE, TRUNCATE and TRIGGER on each. Superuser, replication and RLS bypass were false. Administration and schema upgrades need an administrative path. Request handling and durable task processing do not need those powers. No repeat of the completed diagnosis is required.
* Retain MAX-P0-006 PASS (`71PLWmUtaZnMZzrSkreG7x`), Stage 3 (`w64C9byoyvsv5ePRFz5Jbi`), authentication (`erf4W5w2XxyAnPeZRuGKfC`), Package G and the existing release and retention procedures. Preserve all 20 historical UNKNOWN holds, the NOT_SENT_DEFINITIVE mailbox disposition, no retry or release, C11 deferral, leases, fencing, quarantine and evidence. Scout and Emmett remain separate.

## Dependencies and scope

| Component | Responsibility and limits |
|---|---|
| Existing database owner | Retain in the operator vault for migrations, independently approved restore or rollback, schema initialization, data maintenance and privilege reconciliation. No owner URL, alternate owner credential, operator service file or mounted administrator secret in the restricted container. |
| Application | `db.js`, HTTP and session store, Max ownership and independent reader pools use the service's single restricted `DATABASE_URL`. Use `PF_DB_RUNTIME_ROLE=pulseforge_runtime` with the supplied Docker CMD. Direct `node server.js` fails when that setting is present without the pool check. Keep dedicated Signal routing and existing tenant and provider controls unchanged. If a dedicated Signal URL exists, confirm it is independent and restricted. |
| Setup | [Offline initializer](../../scripts/database/initialize.cjs) calls the normal boot helpers for users, clients, agent actions, portal, registration, Emmett, AO, CRM, closer, Scout, ICP, verification, calls, Mira, lifecycle, setter, API spend, Places, shared Signal, Max attention, decision, ingestion, memory and voice, Scout queue, tenant mailbox and the persistent graph and dual-write schema. It never starts the API. Helpers can backfill, seed or change constraints and are not one atomic migration. Base tables including session and application-specific migrations remain prerequisites. |
| Startup and lazy schemas | [Pool check](../../utils/runtimeSchema.js) switches the existing ensure functions to externally managed schema only after verification. Portal and spend paths check their schemas. Optional features no longer create missing tables in restricted mode. Review feature-specific migrations, including Max memory, attention and decision paths, acquisition, CRM, tenant mailboxes, knowledge, publishing, Signal and website opportunities before cutover. No catch-all migration, SQL filtering or fallback to privileged connections. |
| Durable and tenant data | [Manifest](../../scripts/database/runtime-grants.json) lists exact per-relation DML for 374 possible public relations. [Policy](../../scripts/database/runtime-policy.cjs) specifies required relations, row-lock columns, conflict key reads, sequences and routines. Only installed names receive access. No grants on future tables, ownership transfer, TRUNCATE, TRIGGER, REFERENCES or MAINTAIN. Tenant predicates and RLS remain in force. This is a shared application login and does not create per-tenant database roles. |
| Sequences and functions | USAGE on owned serial or identity sequences for insert targets. Direct EXECUTE for installed invoker functions `max_p005_effective_task_id(text,uuid)` (required) and `acquisition_outbound_suppress(text,text,text,text,text,text,jsonb)` (optional). The four bounded operations below are the only permitted owner-executed helpers. Existing triggers continue to run. No shared PUBLIC or default ACL edits. |
| Locks and keys | PostgreSQL requires a column UPDATE right for locking reads and SELECT on explicit conflict keys. The policy scopes these separately. The recovery singleton is constrained to true. The retirement and dependency keys require enabled immutable triggers. Manifest, latch and decision contents cannot be edited. Keep destructive maintenance such as AMO reset and cleanup under the operator path. |

## Restricted operations

[All 95 original guards](../audits/MAX-P0-RUNTIME-COMPATIBILITY.md) and [the fixed operations](../../scripts/database/runtime-operations.cjs) are part of the review. The application still uses the existing tenant, approval, conflict and evidence checks. Schema setup and one-time data migrations remain offline. Review the following before authorizing provisioning.

* The existing governed suppression invoker receives only `INSERT (tenant_id, email, prospect_id, company_id, state, next_action)` through the caller on `acquisition_outbound_lifecycle` in addition to its established read and update rights. Spreadsheet suppressions receive SELECT and INSERT. `knowledge_claims` receives SELECT, INSERT and UPDATE.
* `pf_runtime_lock_spreadsheet()` takes the original ordered 16-table SHARE ROW EXCLUSIVE lock through the caller's transaction. There is no caller-controlled SQL, lock mode or relation. None of the six append-only targets receive column or table UPDATE for this lock.
* `pf_runtime_finish_merge(text,text,text)` requires distinct evidence IDs in one tenant, a survivor written by this transaction, merge provenance and transferred ABOUT links. It deletes only the secondary and its incident edges. The application locks both rows in ID order and commits or rolls back the complete merge. No direct evidence or claim DELETE.
* `pf_runtime_deduplicate_scout()` removes only later rows in an existing normalized client, vertical and location group. Runtime refresh still updates names and thresholds. `pf_runtime_backfill_activity_client()` can only assign client 1 to legacy NULL activity rows. There is no direct Scout queue DELETE or general activity UPDATE. Emmett warmup seeding and the verifier status repair preceding NOT NULL remain owner-only.
* Only `--apply` can install these four SQL SECURITY DEFINER signatures as the existing database owner. The transaction revokes their default PUBLIC EXECUTE before commit and grants EXECUTE only to the restricted login. No replacement of pre-existing definitions. Both provisioning and boot validate the exact bodies, signature, owner, language, result, pinned `pg_catalog, pg_temp` path and access. Stop for unexpected definitions, PUBLIC access, unreviewed triggers, policies, rules or object ownership. The fixed operations do not authorize granting the owner role to the service.

## Current handoff · one read-only production inspection

Use an isolated, trusted checkout of the corrected PR commit with locked packages installed before injecting credentials. Run inside the existing approved operator network with vault-injected owner `DATABASE_URL` for `pulseforge_production` and the normal TLS policy. Use no dotenv file, Render service environment, app secret, alternate connection or owner credential in the web service. Never type the URL into the command. Set `REVIEW_SHA` to the full reviewed commit from the PR handoff. Verify a clean checkout. The report is private and the summary contains only approved table names and counts. The commands below perform one database inspection. Summary generation reads only the local file.

```sh
(
  set -eu
  umask 077
  test "$(git rev-parse HEAD)" = "${REVIEW_SHA:?set reviewed PR SHA}"
  test -z "$(git status --porcelain)"
  test ! -e .env
  test -n "${DATABASE_URL:-}"
  test -z "${PF_DB_RUNTIME_ROLE:-}${RENDER_SERVICE_ID:-}"
  report=$(mktemp "${TMPDIR:-/tmp}/max-runtime.XXXXXXXX")
  rc=0
  PF_DISABLE_BACKGROUND_WORKERS=1 DOTENV_CONFIG_QUIET=true \
    PGOPTIONS='-c default_transaction_read_only=on -c statement_timeout=15000 -c lock_timeout=3000' \
    node scripts/database/runtime-role.cjs --plan pulseforge_production > "$report" || rc=$?
  printf 'review_sha=%s plan_exit=%s\n' "$REVIEW_SHA" "$rc"
  case "$rc" in 0|2) ;; *) exit "$rc" ;; esac
  node scripts/database/runtime-summary.cjs < "$report"
  printf 'Private report retained at %s\n' "$report" >&2
  exit "$rc"
)
```

The owner plan uses one REPEATABLE READ READ ONLY transaction and always rolls it back. Exit 0 indicates no automated blocker. Exit 2 retains findings, including missing prerequisites. Exit 1 or invalid output means incomplete inspection. Stop in either nonzero case. Do not rerun the defective planner. No schema initialization, login, grant, worker or delivery is authorized by the inspection.

**Return only** the reviewed SHA, exit code and redacted JSON, plus a sanitized disposition of each finding. Review `blockers`, `missingRequired`, `operationsToInstall`, `changes`, `unmapped`, `optionalAbsent` and `rowSecurity` locally. Confirm columns and types against the installed features, sequence ownership, function signatures, trigger coverage, effective defaults, membership and RLS dependencies. Supply mapped object and column names, missing rights and non-sensitive finding categories. Use counts and a local disposition for unrelated objects, accounts and databases. Withhold the private path, raw ACLs, catalog, database names other than the target, role names, URLs, row data, function bodies, secrets and policy expressions. Retain the file under the existing evidence procedure. Missing planned operations and grant deltas are expected before provisioning. A previously missing `max_conversation_memory` requires review of `2026-10-06-max-conversation-memory.sql` under separate schema authorization. Do not activate interpretation shadow to fill a catalog gap.

**Shared cluster exposure.** Review `XMMGm1sf5Y3iMqS1YGxwsB` established PUBLIC CONNECT and TEMP on the production database and PUBLIC CONNECT on six other connectable databases while the runtime role was absent. Connection rights alone do not prove table access. The corrected plan considers grantee zero, including implicit database, schema and routine defaults and explicit default ACLs, even when no login exists. It reports cross-database rights from shared catalogs. It cannot inspect the contents of another database. Account for all reachable databases with the responsible owners. Document necessary access or enforce appropriate login scope through existing approved provider controls or separately reviewed targeted ACL changes that preserve legitimate clients. A direct role REVOKE cannot override PUBLIC. Do not revoke shared rights wholesale. Unexplained access keeps the transition blocked.

## Before any transition

1. Review the draft and isolated evidence. Obtain separate approval for the production plan, release SHA, exact role and grants, connection switch, maintenance window and paired rollback. Reconcile changes after the certified baseline with the tested protected release candidate. Only the reviewed tip of `migration/render-current-main` with successful push-triggered Full platform regression is eligible. Check the actual Render start command uses the Docker CMD and the target supports the PostgreSQL 18 catalog checks.
2. Capture the current healthy release SHA, deployment ID, current secret reference, service-specific environment sources and access to the original owner credential. Confirm a recoverable backup/PITR point and rollback access under the existing procedure. Keep values out of transcripts. Inventory consumers, scheduled work, external connections and pooled sessions. Defer during any in-flight execution, restoration or schema change. Do not start, resume, cancel or unlock anything to create a window.
3. Rehearse against a disposable schema matching the target. Review every missing optional feature, view, sequence, grant, routine, default privilege, RLS policy and object outside the manifest against enabled paths. Include schema differences, dynamic SQL and any additional changes in the integrated release. The synthetic fixture covers selected dependencies only. For each absent required feature, apply its existing reviewed migration as the owner in isolation and recheck. Stop for a separate decision on any production DDL, unreviewed right, missing dependency or shared credential.
4. Use an isolated operator checkout of the approved candidate with locked dependencies and no project dotenv files. Have the vault inject only the owner `DATABASE_URL` into this shell. Preserve existing TLS and network restrictions. Do not use the service shell for owner commands. The local libpq service alias `pulseforge_owner` below must point to the same verified target using a private service file and a protected credential source. Do not pass connection URLs or passwords on the command line.

### Owner plan and provisioning after approval

Only after separate approval, use the same verified owner environment and the reviewed read-only results above. Run each command separately. Stop on any error. Keep `PF_DISABLE_BACKGROUND_WORKERS=1` for the offline process. Keep the read-only PGOPTIONS scoped to the inspection command. An absent role has no actual memberships to inspect until provisioning. Existing memberships and effective rights must also pass the restricted preflight.

```sh
export PF_DISABLE_BACKGROUND_WORKERS=1
```

**Conditional owner operation only.** Skip this on an already prepared database. If the separately approved schema plan specifically requires boot helpers, run the following in the maintenance window after reviewing their data effects. Existing migration scripts still use the owner's original connection and mode with the runtime setting absent. The initializer does not replace those scripts. If a helper fails, stop and review the last completed step and any committed effects before proceeding.

```sh
node scripts/database/runtime-role.cjs --initialize pulseforge_production
node scripts/database/runtime-role.cjs --plan pulseforge_production
```

**After confirming the exact reviewed plan**, provision without a login password. Do not run concurrently with migrations. The grant transaction checks the owner and target, creates a database-marked NOLOGIN role on first use, installs only the reviewed fixed operations and verifies access before commit. A failed grant transaction rolls back. It never rotates a password, removes pre-existing grants or modifies the owner. Re-planning must show zero changes, missing operations or blockers.

```sh
node scripts/database/runtime-role.cjs --apply pulseforge_production
node scripts/database/runtime-role.cjs --plan pulseforge_production
psql -X -v ON_ERROR_STOP=1 'service=pulseforge_owner dbname=pulseforge_production'
```

In the private operator psql session, review accessible databases, TEMP, schema visibility, routines and ACLs. A PostgreSQL role is cluster-wide. Check other connectable databases for effective PUBLIC access separately with their owners. The tool does not revoke PUBLIC defaults, inspect other databases' objects or modify shared clients. Stop for unexpected access before enabling login.

```sql
SELECT datname, has_database_privilege('pulseforge_runtime',oid,'CONNECT') AS can_connect,
       has_database_privilege('pulseforge_runtime',oid,'TEMP') AS can_temp
FROM pg_database WHERE datallowconn ORDER BY datname;
SELECT n.nspname, p.oid::regprocedure AS callable, p.prosecdef
FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
WHERE n.nspname !~ '^(pg_|information_schema$)'
  AND has_schema_privilege('pulseforge_runtime',n.oid,'USAGE')
  AND has_function_privilege('pulseforge_runtime',p.oid,'EXECUTE')
ORDER BY 1,2;
\ddp
```

For the newly created NOLOGIN role only, generate a unique credential in the operator vault. Enter it at the hidden prompts. Check that login can be enabled by the existing managed owner. If a provider-level restriction blocks this step, stop. Never give the runtime an administrative membership to work around it.

```sql
SET password_encryption = 'scram-sha-256';
\password pulseforge_runtime
ALTER ROLE pulseforge_runtime LOGIN;
\q
```

End the owner shell. Preserve its credentials privately for rollback. In a clean isolated application environment supply only the new service credential in `DATABASE_URL` with URL-encoded password, the same verified database, host, port and TLS policy. Remove any inherited admin connection variables, libpq overrides, service files and alternate secret mounts from that environment. Do not bundle an owner connection with the runtime credential.

```sh
export PF_DB_RUNTIME_ROLE=pulseforge_runtime
node scripts/database/check-runtime.cjs pulseforge_production
```

Require exit 0, login `pulseforge_runtime`, correct database and `read_only=on`. No server, worker, execution or notification is needed for this check.

## Authorized cutover and acceptance

1. In Pulseforge → `pulseforge-api-migration` → Environment, stage **together** the service-specific restricted `DATABASE_URL` secret and `PF_DB_RUNTIME_ROLE=pulseforge_runtime`. Preserve the verified TLS settings, session secret, execution controls, all independent pauses and the operator allowlist. Check for conflicting shared environment groups and automatic database bindings. Leave migration receiver and staging modes off. No owner credential may remain accessible to this container.
2. With separate release authorization, use Save only and deploy the exact tested candidate once through the [Render production release gate](../../.github/workflows/render-release-gate.yml) in standard mode if the platform can bind code and both settings in one release. Never restart an older image with the restricted URL. If atomic staging is unavailable, first release the approved compatible code in existing mode, verify its SHA and health, then apply both settings together to that same build in one coordinated restart. Stop if neither sequence is possible without changing other services or starting work.
3. Verify Render live status, image, SHA, health and startup logs for every instance. Use the independently approved full 40-character SHA when prompted below. In the service shell run only these non-executing checks after the authorized transition.

```sh
read -r -p 'Approved release SHA: ' APPROVED_SHA
test "${#APPROVED_SHA}" = 40 &&
  node scripts/database/check-runtime.cjs pulseforge_production "$APPROVED_SHA" &&
  node scripts/max-reliability/recover.cjs --tenant 10 --objective 94904f8c-1dec-4224-967e-1f9a004c626a
```

From an independent operator terminal check health.

```sh
curl --fail --silent --show-error https://pulseforge-api-migration.onrender.com/healthz
```

4. Require the restricted identity, correct database, read-only check, matching SHA, `drift=[]`, `retirementVerified=true` and successful health response. The [control check](../../scripts/database/check-runtime.cjs) validates the existing flag values and allowlist format. Compare allowlist membership privately to the approved record. Confirm no migrations, worker activation, provider traffic or unauthorized execution occurred. Inspect logs for permission errors, failed initialization, missing objects and session errors.
5. The read-only recovery **plan** must show completed and achieved, three verified steps, both predicates verified, consistent, no pending action or intervention, and `applied=false`. Expect USD 10 / 1.50 / 8.50 and calls 400 / 57 / 343 for cap / used / remaining. Compare the existing held records and ownership evidence with the retained snapshot. Do not issue a recovery apply, live login, provider probe, test objective, grant or notification. Preserve the existing session and historical decisions.
6. Retain sanitized timestamps, release/deployment IDs, approved plan, effective role and control results, health and rollback status under the existing retention procedure. This transition requires independent operator acceptance. A successful local test cannot close the production finding.

### Rollback

On a failed verification, stop the rollout. If nothing was switched, do not touch the service. If switched, restore the original secret reference for `DATABASE_URL` and remove `PF_DB_RUNTIME_ROLE` in **one paired service update** through the approved rollback process. Use the same known-compatible build in legacy mode or use the existing Render Events rollback to restore the approved previous image with its original configuration. Never roll back code alone to an image expecting owner DDL with the restricted URL. Keep all execution controls and holds unchanged. A rollback restores the original privilege finding.

Verify the previous release and health in the same manner, using the previous approved SHA and the following legacy-mode checks in Render Shell. The restricted preflight deliberately rejects the owner.

```sh
read -r -p 'Approved rollback SHA: ' PREVIOUS_SHA
test "${#PREVIOUS_SHA}" = 40 &&
  test "$RENDER_GIT_COMMIT" = "$PREVIOUS_SHA" &&
  test -z "${PF_DB_RUNTIME_ROLE:-}" &&
  test "$PF_DISABLE_BACKGROUND_WORKERS" = 1 &&
  test "$ANCHOR_EMAIL_RECOVERY_MAINTENANCE" = false &&
  test "$ANCHOR_GOVERNED_PREPARATION_ENABLED" = false &&
  test "$ANCHOR_RESEARCH_PROVIDERS_PAUSED" = true &&
  test "$ANCHOR_GOVERNED_OUTBOUND_ENABLED" = false &&
  node scripts/max-reliability/recover.cjs --tenant 10 --objective 94904f8c-1dec-4224-967e-1f9a004c626a
```

Compare the entire retained control inventory and health, confirm the original connection through the operator vault and let the restricted pool drain. In the private owner environment, if the new login was enabled, disable it only after all consumers have reverted.

```sh
psql -X -v ON_ERROR_STOP=1 'service=pulseforge_owner dbname=pulseforge_production' <<'SQL'
SELECT current_database()='pulseforge_production'
  AND shobj_description('pulseforge_runtime'::regrole, 'pg_authid') =
    'Pulseforge runtime for database ' || (SELECT oid::text FROM pg_database WHERE datname=current_database())
  AND NOT EXISTS (SELECT FROM pg_stat_activity WHERE usename='pulseforge_runtime') AS drained \gset
\if :drained
ALTER ROLE pulseforge_runtime NOLOGIN;
SELECT rolcanlogin FROM pg_roles WHERE rolname='pulseforge_runtime';
\else
\echo 'Stop. Check target binding and remaining sessions before proceeding.'
DO $$ BEGIN RAISE EXCEPTION 'Rollback precondition failed'; END $$;
\endif
SQL
```

Recheck for late sessions. Do not kill clients, drop the role, reassign ownership or undo durable data. Any separately approved schema operation needs its own reviewed rollback. Retain the backup, owner credential and sanitized evidence. Report any discrepancy to Jacob Maynard.

## Independent coordination

No additional confirmations were supplied. Leave `MIRA_TELEGRAM_BOT_TOKEN` and `MIRA_TELEGRAM_CHAT_ID` to the operator after confirming the shared Mira briefing and digest destination. No synthetic test has been consumed. Delivery and acknowledgement remain open. Keep the four restore/swap approvals untouched pending confirmation of no active restoration dependency and the coordinated operator window. Do not silently include either change in this database rollout.

| Reserved name | Existing dependency to exclude before removal |
|---|---|
| `MIGRATION_RESTORE_APPROVED` | Legacy restore receiver |
| `MIGRATION_FINAL_SWAP_APPROVED` | Final primary database swap |
| `MIGRATION_RESTORE_ONE_TIME_APPROVED` | One-time restore gateway |
| `MIGRATION_FINAL_RESTORE_APPROVED` | No reference found at the certified SHA. Confirm absence of an external final-restore consumer. |

No changes to legacy retirement policy, Anthropic retirement, outbound controls or global freeze are included.
