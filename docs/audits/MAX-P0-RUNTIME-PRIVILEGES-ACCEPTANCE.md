# Max P0 restricted runtime evidence

**Local isolated tests passed. Production least privilege remains failed.** This report covers the change based on `8b9527c1dfaaa8923fc995b45647c0127ee2214d`, tested on December 15, 2026 UTC. It does not certify later release-branch changes, actual Render configuration or the live schema. See the [dependency inventory, production evidence and transition runbook](../runbooks/MAX-P0-RUNTIME-PRIVILEGES.md).

## Restricted-login acceptance

The [PostgreSQL integration test](../../test/databaseRuntimePostgres.test.js) reported **10 passed, 0 failed, 0 skipped** in 8.3 seconds, including the parent test. The server reported PostgreSQL 18.7. It ran under Node 22.24.0 with a disposable local database, separate non-superuser owner and runtime logins, synthetic accounts and data, local Scout callbacks and no production credentials. The API and initializer subprocesses use the external-transport denial helper. The server binds only to loopback. No real objective, grant or provider was used.

| Check | Observed result |
|---|---|
| Owner setup and isolation | Wrong target rejected. Plan created no role. First apply produced NOLOGIN. Reapplication required zero additional grants. Runtime rejected owner connections, mixed credentials, membership, disabled retirement trigger, excessive table grants and missing session access. |
| Read-only preflight | Matched the expected synthetic release, verified retirement and read-only mode. A changed execution control returned a failure and its name. |
| Startup, restart and authentication | Real HTTP health 200, account-backed login 302, authenticated dashboard 200. The remembered cookie identified the same account on a second server process. |
| Application data | Agent action insert, read and update succeeded. The other client's filtered update affected zero rows. Existing API policy UPSERT succeeded in the fixture. Duplicate-key suppression succeeded without read access to payloads. Extra column privilege rejected. |
| Denials and containment | Database, role and public table creation, role switching, schema changes, event truncation/deletion and private table/sequence reads denied. Locked recovery inspection still verified retirement. Latch, manifest, retirement evidence and quarantine mutations blocked. |
| Durable Max execution | Tenant 10 admission, two Scout tasks, internal verifier, three completed steps with epoch 1, one local discovery callback, zero external claims. Approved outcome achieved. Cross-tenant recovery rejected. Mismatched epoch rejected and current owner heartbeat accepted. Recovery plan applied nothing. |
| Budget | 57 durable debits including uncertain and reserved attempts. USD 1.50 used and 8.50 left. 57 calls used and 343 left. |
| Migration compatibility and preservation | Applied the Max fixture migration chain and boot initializer. Replayed the reliability core migration and initialization as owner. Task, event, session, debit and hold counts survived. A new owner table was inaccessible. Dependency mutation failed with the existing immutability trigger. |
| Rollback | Drained the runtime pool, disabled LOGIN and observed SQLSTATE 28000 on a new runtime connection. Owner reads still returned the original event count and two held rows. |

Reproduce from a clean disposable checkout with Node 22, PostgreSQL 18 binaries on PATH, installed lockfile dependencies and no real credentials or local dotenv files.

```sh
env -i PATH="$PATH" HOME="$HOME" NODE_ENV=test \
  DATABASE_URL=postgresql://localhost:1/pulseforge_test_only DATABASE_SSL=false \
  PF_DISABLE_BACKGROUND_WORKERS=1 MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1 \
  node --test test/databaseRuntimePostgres.test.js
```

## Local platform regression

Ran the commands from [Full platform regression](../../.github/workflows/full-regression.yml) locally during implementation, including native Anchor browser approval and the existing acquisition mission ratchet. Used the unchanged lockfile, PostgreSQL 18.7 and system Chromium in place of the hosted Chrome path. These results cover the ordinary platform lanes. Only the targeted suite above exercises a restricted login end to end.

| Job | Final local result |
|---|---|
| Global startup smoke | PASS · 10/10 |
| Signal v1 and startup | PASS · 332/332 |
| Paige social | PASS · 244/244 |
| Anchor outbound and recovery | PASS · 1,242/1,242 |
| Decision shadow | PASS · 116/116 |
| Revenue PostgreSQL | PASS · 156/156 |
| Max including reliability, crash recovery and attention | PASS · 3,998 passed, 1 existing semantic-generalization TODO, zero failures |
| Studio Substral | PASS · 46/46 |
| Acquisition mission ratchet | PASS · 60 files, 71 failures within the 72-entry reviewed baseline, zero new failures |

The startup smoke was rerun after the startup refactor and VM import fix. Signal was rerun after a detached browser element and again after the dedicated pool guard. Revenue initially failed on disposal checks in this container. An OS child subreaper collected orphaned PostgreSQL processes and the unchanged assertions passed. No thresholds or baselines were edited.

## Limits of this evidence

The fixture uses the existing Max migration chain, boot helpers and representative base tables. It is not a restored production catalog. It does not exercise every optional lazy schema, every installed routine, all 372 possible relations, the other databases on the instance, managed-service password provisioning, real network TLS or a Render restart. The runtime checks and production plan must be reconciled against the actual installed dependencies and any intervening release changes. Hosted push regression on the approved integrated SHA and separate production authorization remain required by the protected release process. No production credentials, grants, roles, objects, configuration or deployment were changed.
