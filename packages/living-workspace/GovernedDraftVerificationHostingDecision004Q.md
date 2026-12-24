# 004Q Ed25519 verification hosting and authorization decision

**Decision:** select a separately protected Render private-service gateway as
the smallest currently supported *conditional* architecture. Render's
published PostgreSQL extension list does not include an Ed25519 verifier,
and `pgcrypto` does not verify the approved raw Ed25519 signature. The gateway
can verify the unmodified 004N claim with Node's Ed25519 implementation and
use an exclusive database identity to consume that claim with its exact
governed operation in one transaction. The disposable test proves the core
mechanics. Actual workload, session-store, and credential isolation remain
unverified, so production activation is **NO-GO**. This branch adds no live
gateway, migration, service adapter, credential, or deployment configuration.

## Revisions and release movement

The remote 004P head was `b7f04d51ea736b1bfa5266f41293e569dae8f1f0`;
004O `585cc819e42cef3e82698b75ec3055f4af1dee4f` is an ancestor. The
remote release head remained `48cfaf3b0f128dffc57a248c749876da79e0a7e1`.
The isolated 004Q branch starts at 004P. The release's newer Scout/Max
direct-execution guard remains outside this branch and P0-gated.

## Hosting evidence and bounded options

Official Render documentation read during 004Q:

- `https://render.com/docs/postgresql-extensions.md` lists supported
  PostgreSQL 13+ extensions, including `pgcrypto`, but no Ed25519 verifier,
  `pgsodium`, `plrust`, or `plpython3u`. Its documented `CREATE EXTENSION`
  path applies to supported extensions. An extension merely available to a
  self-hosted PostgreSQL installation is not thereby supported on Render.
- `https://www.postgresql.org/docs/18/pgcrypto.html` describes HMAC and PGP
  encryption/decryption, not verification of the 004N raw Ed25519 signature.
  The disposable 18.7 catalog probe in 004P likewise found no Ed25519 or
  signature-verification function after installing `pgcrypto` locally.
- `https://render.com/docs/private-services.md` confirms private services
  have no public URL and are reachable from services on the private network.
  `https://render.com/docs/private-network.md` says that network is scoped
  by region and workspace. Network reachability is **not** an operator or
  service authorization proof. Gateway credentials and claim checks remain
  mandatory.

| Option | Technical finding | Decision |
| --- | --- | --- |
| A. Managed PostgreSQL native verifier | No approved Ed25519 verifier is in Render's published extension set or the inspected PostgreSQL 18.7 catalog. `pgcrypto` HMAC/PGP does not match 004N bytes. Custom C or untrusted-language extensions would need hosting/support approval and an independent security review; no such support is established. | **Unsupported on current evidence.** Do not write a migration that assumes it exists. |
| B. Private verification gateway | Render documents private-service hosting. Node already verifies the exact 004N Ed25519 contract. A separate process, exclusive DB credential, and transaction can keep ordinary app DB credentials away from draft tables and correlate replay/audit. | **Selected for successor implementation**, conditional on proven credential, session, and deployment isolation. It is a trusted gateway boundary, not database-native signature verification. |

No production database was accessed; official documentation, repository
contracts and a disposable PostgreSQL instance supplied this decision.
The gateway could be hosted only after the intended region/workspace,
service plan, secret scope, and operational owner are confirmed. No claim is
made that a private service already exists or that Render provides a
built-in workload-signing identity.

## Trust and credential boundaries

The existing authenticated Express session and tenant coordinator remain
the **operator identity owner**. `services/livingWorkspaceGovernedDraftIssuer.js`
and `services/livingWorkspaceHumanReviewChallenge.js` remain the only
candidate server-side claim issuer/control; their signer private key must
stay in a separately protected signing facility, never the browser,
PostgreSQL, gateway, source tree, or logs. The gateway holds public keys,
issuer allowlist, key state and expiry metadata; it has no signing key.
It validates the exact domain-prefixed Base64URL bytes with
`GovernedDraftIssuerEvidenceContract.verifyEnvelope`, using strict
canonical encoding and current independently read actor, tenant, role,
artifact, revision, content and recipient evidence. No HMAC or unsigned
database variable replaces this verification.

The gateway must run as a separately deployed private service with its
own DB credential, configuration and narrowly scoped service identity.
The ordinary app `DATABASE_URL` credential must not contain the gateway
credential, assume its role, write its nonce/key tables, or directly read
or change governed draft tables. The gateway exposes only the eight
governed workflows; no SQL proxy, generic table API, AMO adapter or send
operation. Private-network access alone is insufficient: every call must
carry a valid one-use Ed25519 claim and request binding, and the service
must apply its own caller authentication. A transport or service credential
may restrict callers, but cannot replace the signed operator claim.

The 004N blocker remains material: `db.js` shares one `DATABASE_URL` pool
with the session store and account/tenant operations. Before activation,
prove that ordinary runtime DB credentials alone cannot alter the session,
user or tenant facts on which the issuer or gateway relies. This may require
separate session writer and identity reader roles. A private service name or
different environment variable is not proof of isolation. A compromised
gateway process or gateway DB credential is within the trusted boundary;
separate custody, rotation and incident response are required.

## Atomic operation model and grant matrix

The synthetic feasibility harness uses a separate gateway role and
PostgreSQL transaction. It verifies a public-key claim against current
synthetic identity/draft rows, inserts a unique `(issuer,kid,nonce)`, writes
the bounded operation and audit, and commits. Two concurrent uses of one
claim yield one commit. An injected failure after nonce insertion rolls
back the nonce and domain write, permitting a retry only while the claim
remains valid. Ordinary runtime's catalog rights are all false for draft,
review, key, nonce, schema creation, and owner/gateway membership.

Production design must also lock the key registry and current identity,
tenant, artifact, recipient-evidence and review-event rows as appropriate
inside the same transaction. Revocation must be checked against the
authoritative key state at operation time, with no stale in-process-only
cache. A successful review consumes both the claim nonce and one-use human
event with the receipt and audit. A key rotation permits verify-only use
for the bounded existing TTL; revoked keys deny immediately. Refusal
paths must have defined audit behavior without partial domain mutations.
On an unknown commit outcome, read back by nonce and idempotency key before
any retry. Safe disable rejects new operations but preserves all existing
draft, revision, receipt, nonce and audit records.

| Principal | Governed draft/key/nonce rights |
| --- | --- |
| Migration owner (`NOLOGIN`) | Owns successor schema, immutable triggers, controlled functions and historical draft objects; not a request identity. |
| Key administrator | Registers/rotates/revokes **public** keys only through reviewed maintenance; cannot create a content review. |
| Gateway DB role | Reads only the authoritative identity/tenant/CRM and public-key facts needed for verification; executes bounded governed operations and atomically writes nonce/audit. No schema or key administration, no owner membership, no immutable-history UPDATE/DELETE. Prefer controlled functions to enforce row/CAS/audit invariants, while recognizing those functions trust the independently protected gateway identity for signature verification. |
| Ordinary app runtime DB role | No direct governed draft, revision, review, audit, nonce or public-key DML; no controlled-operation EXECUTE, gateway membership, schema CREATE or trigger control. Existing unrelated app permissions require separate inventory. |

The 004K direct-grant matrix cannot be retained when the gateway service
is mounted. The migration must preserve 004C foreign keys, revision CAS,
immutable triggers, exact-review constraints and `send_authority=false`.
Read/list/readiness/history use one nonce for the complete bounded result,
not one per row. No presentation state can authorize a mutation.

## Isolated test evidence and unverified cases

`test/livingWorkspaceProtectedGatewayFeasibilityPg18.test.js` creates only
synthetic tables and roles in disposable PostgreSQL 18.7. It signs with
ephemeral Ed25519 keys and uses an **inline test harness**, not a deployable
gateway. It checks valid read/review, invalid signature, unknown issuer,
expired/revoked key, unsupported operation, foreign tenant, viewer, missing
human event, stale revision/content/recipient evidence, concurrent replay,
rollback/retry, audit identity, role catalog, immutable trigger presence,
AMO separation and absence of outbound imports. The existing 004N/004O
tests additionally cover challenge CSRF, key rotation and signature
encoding. The test does not use any production or shared database.

The following remain **unverified**: actual Render private-service
deployment and caller identity, production role/secret custody, complete
004C service operations behind a gateway, real CRM evidence/eligibility
inside the gateway transaction, session/account role isolation, hard
key-revocation race, persisted human-event consumption, full immutable
history behavior under the gateway credential, restart/recovery and
backup/restore, full historical migration replay, hosted CI and P0 gates.
The inline harness grants direct synthetic DML to its gateway role; the
future migration should narrow this with controlled operations and test
the exact grants. A gateway credential compromise would still be
consequential and is not disproved by the harness.

## Successor implementation specification (not implemented in 004Q)

1. **Infrastructure/identity:** approve a paid Render private service in
   the same region/workspace as the app and Postgres. Establish a dedicated
   gateway service identity, isolated DB credential and public-key registry
   custody; inventory and split `db.js` session/account privileges so the
   ordinary DB credential cannot forge issuer inputs. Confirm private
   network, service authentication, secret rotation and outage procedures.
2. **Gateway:** add a dedicated private-service package under
   `standalone/living-workspace-authorization-gateway/` with no login or
   tenant coordinator. It imports the 004N verifier and performs fresh
   authoritative reads, claim verification and only the eight bounded
   workflows. It must not import Max dispatch, AMO execution or outbound.
   Review binds 004O's authenticated human event and canonical CRM evidence.
3. **Successor migration:** add
   `migrations/2026-12-15-living-workspace-gateway-authority.sql` plus a
   guarded rollback. Add public-key state, nonce, event/audit correlation
   and controlled operation functions without editing 004C history or
   deleting records. Revoke broad runtime draft grants; grant only gateway
   role access, keep migration/key administrators separate, preserve
   triggers and constraints. This migration is **unapplied** in 004Q.
4. **Service adapter:** update
   `services/livingWorkspaceGovernedDraftService.js` to use the gateway
   through an internal client for all nine methods (eight workflows),
   with no direct SQL fallback. Keep current result semantics, 004G roles,
   tenant/CRM authority, immutable revisions and content-review-only
   receipts. Keep the service unmounted until separately authorized.
5. **Acceptance:** extend 004N/004O and disposable PostgreSQL 18.7 tests
   for every workflow, tenant/role denial, exact revision/evidence binding,
   concurrent replay, rollback, key revocation races, credential separation,
   audit and immutable-history integrity, safe disable and unknown-commit
   recovery. Run tenant/CRM/Max/AMO/outbound and full platform CI on the
   exact release candidate. The 46 AMO and seven SPEC-071 baseline failures
   remain separately tracked. Production migration, merge, deployment and
   activation are P0-gated and require separate approval.

**Verdicts:** repository architecture feasibility **GO** for the selected
gateway design and disposable test only. Repository integration and
production activation **NO-GO** until the unverified boundaries and P0
gates are satisfied. No production resource or live runtime was changed.
