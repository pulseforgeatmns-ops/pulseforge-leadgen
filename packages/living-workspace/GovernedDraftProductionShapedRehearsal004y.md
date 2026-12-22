# 004Y production-shaped isolated rehearsal

**Status:** repository-only, disposable PostgreSQL 18.7. No production
deployment, migration, role, secret, certificate, issuer, or gateway activation.
The rehearsal is an independent test harness; the production issuer and Render
workload identities remain unprovisioned. **Production activation: NO-GO.**

## Reproduce

From this repository with Node dependencies and PostgreSQL 18.7 `initdb`,
`pg_ctl`, and `postgres` available on `PATH`:

```sh
MAX_P005_EXPECT_PG_MAJOR=18 node --test \
  test/livingWorkspaceProductionShapedPg18.test.js
```

The test uses `test/helpers/disposablePostgres.js`. It creates a random
localhost PostgreSQL instance and temporary certificate directory, generates
only synthetic certificates and ephemeral Ed25519 keys, and removes them on
completion. PostgreSQL local trust authentication is confined to that
disposable instance. No production connection string is read or passed to a
child. The orchestrating test process has a synthetic PostgreSQL administrator
for seeding, migrations, and assertions; it is not the application process.

| Local process | Inputs and boundary |
| --- | --- |
| Express application child | Existing authenticated session guard, 004S authority, 004T challenge store, 004U lifecycle observer, and **test-only** 004S router. A test-only request-auth adapter sets the same session identity shape; the established 004S suite separately tests production `requireAuth`. This avoids importing the ordinary `db.js` dotenv loader into the isolated child. Its environment contains only `lw_app_runtime` and `lw_challenge_runtime` URLs, caller certificate paths, and exact simulated gateway URL. It has no gateway SQL URL or signing private key. |
| Issuer signing child | Generates its own ephemeral Ed25519 pair; sends only public key and requested signatures over test IPC. Receives no database URL. The existing 004O issuer in the application child performs session, scope, and human-control checks before calling this signer. This IPC child is **not** a production trusted-issuer service or independently authenticated signing interface. |
| Protected gateway child | Runs the existing standalone entry point with `RENDER_SERVICE_TYPE=pserv`, guarded `0.0.0.0` listener, synthetic server certificate, pinned caller fingerprint, and only `lw_gateway_runtime` URL. Its bootstrap checks the database role before accepting traffic. It has no challenge URL or signing private key. |
| PostgreSQL 18.7 | Separate `lw_app_runtime`, `lw_challenge_runtime`, `lw_gateway_runtime`, `lw_gateway_key_admin`, and `lw_migration_owner` roles. Only the test orchestrator can assume the non-login migration owner. |

The application resolves `gateway-ne5j` to loopback through 004W's explicit
nonproduction test lookup while verifying the certificate for that exact DNS
name. The gateway still requires a CA-verified and fingerprint-pinned caller
certificate. This simulates private transport without provisioning a Render
service or proving real private-network isolation.

## Migration and privilege evidence

The test seeds only the minimum synthetic `clients`, `users`, CRM, mission and
session prerequisites, then applies the existing migrations in order:

1. `2026-12-14-living-workspace-governed-drafts.sql`.
2. Provision distinct disposable roles and transfer the four draft tables to
   `lw_migration_owner`. A premature 004R application is refused.
3. `2026-12-15-living-workspace-gateway-authority.sql` as owner.
4. `2026-12-16-living-workspace-gateway-session-snapshot.sql` as owner.
5. `2026-12-17-living-workspace-review-challenges.sql` as owner.

Reapplying 004T is refused; the populated rollback is guarded. The test checks
protected table ownership, actual `current_user` for app/challenge/gateway
roles, app and challenge denial from protected drafts, and gateway denial from
challenge rows. The prior 004R–004U PostgreSQL suites cover column grants,
schema DDL denial, immutable triggers, exact-review integrity, tenant and CRM
isolation, and transactional nonce/audit behavior in more detail. No migration
file or production history is changed by 004Y.

## Integrated ceremony and recovery evidence

The child application creates a mission-independent draft through the
gateway, appends an immutable revision, and reads derived readiness. Admin and
tenant-bound manager access succeeds; viewer and client access is refused.
Origin mismatch is refused; a fresh explicit challenge is required. A current
challenge survives application restart and confirms once through an IPC-backed
Ed25519 signer, mTLS gateway, current session/CRM checks, gateway nonce, audit,
and exact-revision review insertion. The resulting receipt has
`authorityScope=content_review_only` and `sendAuthority=false`; it does not
satisfy AMO execution approval. Concurrent confirmations produce one review.

Logout and tenant switching consume their outstanding challenges. Role
demotion, account deactivation, and session expiry reject confirmation against
current authoritative records. Removing gateway audit INSERT in the
disposable database makes a draft transaction roll back; restoring the grant
allows a fresh write. Gateway outage refuses reads, then a gateway restart
restores them. An immediate PostgreSQL stop refuses operations; restarting the
same disposable cluster preserves the draft and restores reads. Issuer outage
refuses content review and records `issuer_refused` without a review or claim.
A new ephemeral key is registered under a new `kid`; the old key moves to
`verify_only`, issuance resumes after application restart, and revoking the
new key blocks further gateway operations. Test-only pool error handlers keep
the local processes alive through the database interruption.

The test-only gateway bootstrap refuses a missing or incorrect dedicated
database URL. The application process is never given that URL; the gateway
process is never given a challenge URL; the issuer process receives no SQL
credential. These synthetic process/env boundaries do **not** establish
production Render secret custody or issuer authentication. No conversational
text, provider call, email send, retention scheduler, quarantine, or erasure
operation is part of the rehearsal.

## Release reconciliation and remaining gates

The authoritative release head advanced from
`48cfaf3b0f128dffc57a248c749876da79e0a7e1` to
`39b810330b0d9c9fd754ca250c55acba8d51191f` during this milestone.
The intervening merge changes Max research-objective status and reliability
files, with no Living Workspace gateway, draft, migration, or Command Deck
file overlap. It was **not** merged into this isolated candidate. Release
integration still requires review of Max object/status compatibility.

The rehearsal starts an Express child with the existing session and gateway
components; it does not boot the full `server.js` application or mount a live
draft endpoint. The repository rehearsal is reproducible, but it does not prove a production
issuer service, private-service identity, certificate custody, live database
roles or API binding, backup/restore, full historical migration replay,
retention/lawful-erasure policy, current release regression, or P0 clearance.
The inherited seven SPEC-071 failures remain a release issue; the separately
reported 46 AMO failures are not treated as resolved. Production migration,
merge, deployment, endpoint activation, and outbound remain prohibited.
