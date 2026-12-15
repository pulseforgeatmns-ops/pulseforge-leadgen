# 004P PostgreSQL authorization boundary: verification technology blocked

**Outcome:** no successor migration or database authorization function was
implemented. The approved 004N evidence is a raw Ed25519 signature over the
domain-prefixed canonical Base64URL claim. The available PostgreSQL 18.7
environment and repository have no established function that verifies those
bytes with a public key. 004P explicitly forbids substituting an unsigned
session variable, shared HMAC key, or Node-only verification. The database
enforcement path therefore stops before changing schema or grants.

## Revision and release reconciliation

The isolated implementation base `feat/living-workspace-trusted-issuer-004o`
remained at `585cc819e42cef3e82698b75ec3055f4af1dee4f`. The authoritative
release branch advanced from the stated `5af8ae8588dca35215c02a6efb41b8311b77de39`
to `48cfaf3b0f128dffc57a248c749876da79e0a7e1` through PR #1324.
Those intervening changes concern Scout/Max direct execution guards and
their fixtures. Their changed paths have no overlap with the Living
Workspace issuer, draft service, or draft migration. They are not merged
into this branch and require normal P0 regression verification before any
future release integration.

## Reproduction evidence

On a new, disposable PostgreSQL 18.7 instance with only synthetic data:

1. `pg_available_extensions` filtered for `ed25519`, `crypto`, `sodium`,
   `rust`, `python`, `openssl`, and `sign` returned only `pgcrypto` 1.4.
2. After `CREATE EXTENSION pgcrypto` **in that disposable instance only**,
   `pg_proc` entries matching `ed25519`, `verify`, or `signature` returned no
   rows. The `pgcrypto` SQL definitions expose `hmac` and PGP public-key
   encryption/decryption, not verification of the approved raw Ed25519
   signature.
3. The repository contains no migration, extension, or PostgreSQL function
   that implements Ed25519 verification. The 004O PostgreSQL test round-trips
   a public key and claim bytes, then verifies in Node; it expressly does
   not verify a signature inside PostgreSQL. The 004M database harness uses
   HMAC and a database-held shared secret, which does not meet 004N/004P.

These observations establish the **available test/repository capability**,
not the extension catalog or privileges of a production database. Production
was not queried. A new, independently reviewed verification mechanism may
be possible later, but none is established by this milestone.

## Consequences for the 004P acceptance criteria

| Requirement | Evidence and state |
| --- | --- |
| Exact Ed25519 claim verification in PostgreSQL | **Blocked:** no supported verifier established. Node verification passes the 004N/004O contract only. |
| Key registry, rotation and revocation | 004N/004O synthetic Node contract passes; no database registry or admin role implemented. |
| Atomic nonce consumption with a governed operation | **Blocked:** a nonce table alone cannot establish authorization. The 004O disposable test shows uniqueness, not claim verification or atomic domain execution. |
| Tenant/role/artifact/revision/evidence controls in database | **Blocked:** current service checks these in application code, and 004K direct grants remain insufficient. |
| Runtime direct access denial | 004M/004O synthetic catalog tests show a possible limited role; the existing governed draft service still uses direct SQL grants. No successor grant change was applied. |
| Immutable history and AMO separation | Existing 004C constraints and focused tests remain the source of evidence. No review claim is execution approval or send authority. |

The required 20 database acceptance cases cannot be marked passed by
relabeling 004M HMAC tests or 004O Node tests. In particular, concurrency,
rollback, audit and replay tests for **Ed25519-verified governed operations**
remain unrun because that operation boundary does not exist.

## Minimum successor design after a verifier is established

This is a specification, **not an applied migration**:

- An independently reviewed PostgreSQL 18.7 Ed25519 public-key verifier must
  accept the exact 004N domain prefix, canonical payload bytes and raw
  signature; reject noncanonical Base64URL, altered claims, unsupported
  algorithms, unknown issuers and key IDs; and pass cross-language vectors.
  Its installation, privilege model, upgrade path and availability on the
  intended hosting platform must be verified first. A protected gateway
  would need a separately approved trust model and cannot be silently
  treated as database verification.
- A successor migration, never an edit to the 004C migration, would add a
  migration-owned public-key registry with `kid`, public key, state,
  `not_before`, `signing_not_after`, and `not_after`; only a separate verifier
  administrator may register, rotate or revoke keys. Ordinary runtime has
  no key DML. The private key never enters PostgreSQL.
- A migration-owned `(issuer,kid,nonce)` primary key records claim use,
  actor, tenant, operation, artifact, request correlation and timestamp.
  A controlled operation verifies signature, clock, key state, current
  session/actor/tenant facts and exact operation scope, then inserts the
  nonce, performs the tenant-scoped domain operation and inserts audit in
  **one transaction**. A unique conflict rejects replay. Concurrent calls
  serialize on that key so at most one commits. If a transaction rolls back
  after nonce insertion, the nonce and domain write both roll back; the
  signed claim may be retried only while still valid, and a request with an
  unknown commit outcome requires readback before retry. No refusal path
  may accidentally commit a partial mutation.
- The runtime role receives only schema `USAGE` and `EXECUTE` on approved
  controlled operations. It has no direct `SELECT`, `INSERT`, `UPDATE`, or
  `DELETE` on governed drafts, revisions, content reviews, audit, nonce or
  key registry; no schema `CREATE`, owner membership, trigger control, or
  role assumption. Migration owner, key administrator and runtime must be
  distinct. Existing 004K grants are a prior compatibility fixture, **not**
  the future grant set.

  | Future role | Governed schema/key rights | Draft/history/nonce rights |
  | --- | --- | --- |
  | Migration owner (`NOLOGIN`) | Own tables, verifier and controlled functions; install through a separate migration credential | Owns schema objects; no ordinary request session |
  | Verifier administrator | Register/activate/revoke **public** keys through reviewed maintenance operation; no signing secret | No draft content or review authority |
  | Ordinary runtime | Schema `USAGE`; `EXECUTE` only on exact controlled functions | No direct table DML or key/nonce administration; no owner membership |
- The eight governed workflows remain: create; read; list; append;
  recipient-evidence refresh; readiness; exact human content review; and
  history (revision and review lists). These correspond to nine existing
  service methods. Each controlled operation enforces 004G admin/tenant-
  bound-manager policy and current tenant scope. Review also binds current
  revision, content digest, recipient identity/version/digest and the
  explicit 004O human event. Read operations must consume a claim once for
  the complete bounded result, rather than once per row. Existing immutable
  triggers, revision CAS, idempotency, CRM ownership and
  `send_authority=false` stay in force.
- The later service adapter must remove all direct-SQL fallback and pass
  approved claims for every method. It must preserve existing error shapes,
  audit identity and no-execution semantics. It remains unmounted until
  independent workload isolation, production role inventory, full
  PostgreSQL 18.7 acceptance and all P0 gates are cleared.

**Readiness:** this branch is a reviewable blocker record, not an 004P
implementation completion. Repository database-enforcement GO: **NO-GO**.
Production activation: **NO-GO**. No production database, migration, role,
credential, endpoint, provider or outbound operation was touched.
