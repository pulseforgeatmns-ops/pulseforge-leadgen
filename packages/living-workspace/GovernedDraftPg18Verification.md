# 004K: disposable PostgreSQL 18 verification

**Status:** isolated repository evidence, not production clearance. Source is
004J `e7ffb4848467d54a506582eb2e5bb4bffd06ba8f`. No production database,
Render role, service mount, endpoint, AMO path, or retention behavior changed.

## Environment and scope

The local test used PostgreSQL 18.7 (`18.7-1.pgdg13+5`, Debian 13 amd64),
extracted under `/workspace/work/pg18` from the PGDG package with SHA-256
`c3c67b3eff04872768ba8f001dfd1c71486ec0f0c77d67afc0fe7943930ce3c7`.
The local Debian `liburing2` dependency was extracted alongside it. The
existing disposable PostgreSQL harness starts and removes an isolated cluster
per suite. No production credential or data is used. For reproducibility in
an environment with PostgreSQL 18 on `PATH`:

```sh
MAX_P005_EXPECT_PG_MAJOR=18 node --test \
  test/livingWorkspaceGovernedDraftPostgres.test.js \
  test/livingWorkspaceGovernedDraftExistingSchema.test.js \
  test/livingWorkspaceGovernedDraftPg18Privileges.test.js
MAX_P005_EXPECT_PG_MAJOR=18 npm run test:postgres:harness
```

The 004D test reconstructs application-shaped tenant/auth, UUID CRM, AMO,
Acquisition Knowledge, and CRM operationalization dependencies, then applies
004C. The 004C test exercises the governed draft service. The new 004K test
uses minimal application-shaped prerequisites to isolate migration ownership,
role privileges, contention, and recovery. None is a full historical migration
replay or a restored production schema.

## Migration and recovery evidence

The four target tables are absent before applying 004C. PostgreSQL 18.7
creates all four tables, their indexes, foreign keys, immutable-history
triggers, and `gen_random_uuid()` audit IDs. Source tenant, actor, CRM, and
mission rows survive. An advisory-lock holder makes a competing application
time out without leaving partial objects; rollback of the failed transaction
and a later single retry succeeds. A second application fails as documented
because plain `CREATE TABLE` is one-time, and leaves the installation intact.
The existing empty rollback succeeds, while populated rollback refuses to
destroy history. Existing service tests cover revision CAS, concurrent review,
idempotency, audit transaction rollback, DNC, exact-current-revision review,
and safe disable. Local lock timings are diagnostic only.

There is no repository-wide migration ledger for 004C. The production
`emmett_schema_migrations` table is domain-specific and must not be used to
claim 004C was applied. A future release record must bind the exact approved
migration checksum, target database identity, one-time application outcome,
and post-migration object verification without rewriting historical ledgers.

## Disposable privilege matrix

The test creates a `NOLOGIN` migration owner with `USAGE, CREATE` on `public`
and `REFERENCES` on `clients` and `users`. It owns the four new tables and
applies the authorized migration. A distinct login runtime role receives only:

| Object | Runtime grant needed by current service |
| --- | --- |
| `public` schema | `USAGE` |
| `clients`, `users`, `companies`, `prospects`, `acquisition_missions` | `SELECT` |
| `living_workspace_email_drafts` | `SELECT`, `INSERT`, `UPDATE` of `current_revision_id`, `recipient_ref`, `updated_at` |
| `living_workspace_email_revisions`, `living_workspace_email_content_reviews`, `living_workspace_email_audit` | `SELECT`, `INSERT` |

Catalog checks show that the runtime has no schema `CREATE`, migration-owner
membership, historical `UPDATE` or `DELETE`, or tenant-ID `UPDATE` privilege.
The immutable triggers remain enabled, and the normal service works with the
listed grants. The test does not attempt prohibited DDL, trigger changes,
cross-tenant direct reads, or direct review writes.

**Unresolved critical boundary:** the catalog shows the runtime role has
table-wide `SELECT` and `INSERT` on reviews, as required by the current
direct-SQL service. Those grants alone do not enforce tenant-scoped reads or
authenticated human-review events at the database boundary. No direct bypass
probe is run under the 004K verification constraint, so a safe database-level
authority boundary is **unverified**, not certified. Existing service tests
establish the service-level guards. A later, separately reviewed authority
design must close or formally accept this database-credential exposure before
mounting the service. Column grants reduce the surface but cannot close it.
No RLS, security-definer procedure, new store, or production grant is
introduced by 004K.

The production database observed during 004E has one named Pulseforge role
that owns `public` and can create schema objects. The disposable separation
does not establish that production already has a safe runtime role or that
backup, restore, lock budget, and full historical migration compatibility
have been verified. Production activation remains **NO-GO**.

## Local acceptance results

With PostgreSQL 18.7 on `PATH` and `MAX_P005_EXPECT_PG_MAJOR=18`, the final
focused Living Workspace, tenant, CRM, Command Deck browser, Max navigation,
AMO approval, and outbound-governance run passed **132/132**. This includes the
004C and 004D disposable database suites and the new 004K suite (**5/5**).
The PostgreSQL harness passed **22/22** on 18.7 and **22/22** on 17.12 after
the narrowly scoped zombie-process check. Before that check, the same three
harness cleanup assertions failed **19/22** on both the 004J candidate and
unchanged release under PostgreSQL 18.7.

`spec071ExecuteOutbound.test.js` remains **5 passed, 7 failed** on both the
candidate and release. The full AMO suite remains **498 passed, 46 failed**
on both, with identical failing test names. Those are tracked baseline
failures, not cleared by 004K. No live provider or outbound operation was run.
