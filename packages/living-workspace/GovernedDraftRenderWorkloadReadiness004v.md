# 004V Render workload and credential readiness

**Decision:** repository-only specification; production activation **NO-GO**.
This candidate does not provision Render, read secret values, connect to the
production database, apply a migration, install the optional 004U observer,
or mount a Living Workspace review endpoint. The existing P0 release gate and
interim no-automatic-deletion policy continue to govern.

## Observed deployment inventory

Read-only Render metadata in the Pulseforge workspace shows:

| Resource | Observed state | Limit of evidence |
| --- | --- | --- |
| `pulseforge-api-migration` | One Ohio Docker web instance, `./Dockerfile`, branch `migration/render-current-main`, auto-deploy off, `/healthz`, public URL, TCP 10000 | Its environment has `DATABASE_URL` and `SESSION_SECRET` keys. Values and effective SQL role were not read. No `LW_GATEWAY_*` or issuer/challenge credential keys were listed directly on this service. Linked environment-group values were not inspected. |
| `pulseforge-production-migration` | Ohio managed PostgreSQL, major 18, one primary, no Render connection pool, database user named `pulseforge_production_migration_user` | Role grants, actual application credential, backup/restore readiness, and historical migration state remain unverified. No production SQL was run. |
| Private services and Blueprints | None listed | No deployed gateway or issuer workload, private service hostname, certificate custody, or Blueprint source of truth is established. |
| Other Render services | `anchor-governed-heartbeat` cron, `pgAdmin-dpg-dbtgtloae00c73dd8040-a` web, one static preview | They establish no Living Workspace authority. |

The repository has no `render.yaml` for this gateway. The current API uses
`db.js` and its single `DATABASE_URL`; the repository does not establish a
separate production application SQL identity. `standalone/living-workspace-
authorization-gateway/run.js` is unmounted and requires an external bootstrap.
The only authorized production deploy path remains the SHA-checked
`.github/workflows/render-release-gate.yml`; it must not be bypassed.

Render's current private-network documentation supports same-workspace,
same-region private services and internal DNS hostnames. Its environment
documentation supports service-specific secret files at `/etc/secrets` and
service environment variables. Those platform capabilities support a future
isolation design, but neither proves that this account has provisioned the
required services, credential custody, certificates, grants, or recovery.

## Workload ownership contract

Do not share a credential file, environment group, database URL, or signing
interface across these workloads. Use service-specific secret material under
an approved custody process; never commit it or place it in browser storage,
logs, or the protected database.

| Identity | Future credential owner and permitted operations | Prohibited operations / isolation check |
| --- | --- | --- |
| Existing API runtime, `lw_app_runtime` | API service owns its existing Express session and tenant identity, ordinary application SQL, and an authenticated call to a separately trusted issuer | No signing private key, `lw_gateway_runtime` URL, migration-owner credential, direct protected draft DML, or gateway claims. Its current `DATABASE_URL` role must be inventoried before changing any grant. |
| Challenge store, `lw_challenge_runtime` | Separately scoped application-side credential for 004T `SELECT`, `INSERT`, and `UPDATE(consumed_at,outcome)` on `living_workspace_review_challenges` | No protected draft, key registry, gateway claims/audit, DDL, or signing key. Deployment must keep the credential out of the general API pool and log output. |
| Trusted issuer | Independently authenticated, session-backed issuance service or equivalent protected signing boundary; sole owner of active Ed25519 private material and issuance audit | Ordinary API SQL access and a challenge row alone never confer signing or human approval. A production remote issuer adapter and identity are **not implemented**. |
| Protected gateway, `lw_gateway_runtime` | Private service with dedicated gateway SQL credential, mTLS server identity, pinned authorized caller, public-key verification, locked session/CRM snapshots, atomic nonce, operation, and audit transaction | No signing private key, challenge-store grant, protected schema ownership, direct public endpoint, AMO execution approval, or outbound action. |
| Migration owner, `lw_migration_owner` | Controlled one-time migration credential; owns protected tables, immutable triggers, and narrow SECURITY DEFINER snapshots | Never used by API, issuer, challenge store, or gateway at runtime. |
| Key administrator, `lw_gateway_key_admin` | Separate registry administration credential: register public keys and shorten expiry, move states toward `verify_only` or `revoked`; read key events | No private key, draft DML, gateway claim insertion, or ordinary application use. |

The 004R migration grants gateway `SELECT,INSERT` on draft and revision/review
tables, column-limited draft CAS `UPDATE`, audit/claim inserts, and `EXECUTE`
on the tenant-filtered CRM snapshot. It revokes protected table access from
`PUBLIC` and `lw_app_runtime`. The 004S migration grants gateway only
`EXECUTE` on a migration-owned locked session snapshot. The 004T migration
grants the challenge role only the narrow table privileges above and revokes
challenge access from app and gateway roles. Verify role membership,
`PUBLIC` privileges, object ownership, default privileges, and the *actual*
API connection user in a separately authorized preflight before applying
these changes. The migration owner needs scoped base-table privileges for
the `FOR SHARE` CRM and session snapshots; those must never be copied to the
runtime roles. Existing disposable PostgreSQL 18.7 tests verify the proposed
grants and immutable history, not live grants.

## Signing-key lifecycle

1. Under separate approved custody, generate Ed25519 material outside the
   repository and database. Hold the private key only in the issuer workload's
   secret manager or service-specific secret file; restrict operator access.
2. Publish only the PEM public key and a unique, versioned `kid` to
   `living_workspace_gateway_public_keys` using the key-admin identity. Audit
   registration and custodian identity. Verify the issuer's current key and
   registry identity match before any issuance.
3. Rotate by registering a new active `kid`, distributing its private key to
   the issuer only, switching issuance to it, and moving the old key to
   `verify_only` for its bounded verification window. Existing claims retain
   their original `kid`; replay remains blocked by `(issuer,kid,nonce)`.
4. Revoke by shortening signing validity and moving the registry entry to
   `revoked`; the migration trigger forbids reactivation, key-material edits,
   and expiry extension. Disable issuance separately on suspected compromise.
   Quarantine uncertain gateway results for read-only reconciliation, not
   blind retry. Record key events, issuance correlation, incident and recovery
   receipts without private material.

Production must choose and verify the signer custody mechanism, authenticated
issuer-to-API authority handoff, dual-key rotation procedure, access audit,
and emergency-disable operator. Render secret files can hold files, but their
mere availability does not make the issuer an independently trusted workload.

## Private gateway and mTLS contract

The intended gateway is a private service in the same Ohio Render workspace
and compatible project environment as the API and database, with no public
service URL. A private network address alone is never caller authorization.
Provision a gateway server certificate for its **actual internal DNS name**,
a separate API/issuer caller certificate, a restricted CA/trust anchor, and
pinned caller identity. The API verifies the gateway certificate name and CA;
the gateway requires the caller certificate and pinned fingerprint before
database access. Rotate certificates with bounded dual trust and promptly
remove revoked fingerprints. The mTLS `/health` check proves only transport
identity and process availability; it cannot authorize review. Any outage,
invalid certificate, signer unavailability, or stale session fails closed.

**Code/platform incompatibility:** Render private services use stable internal
DNS names and require listening on an interface reachable outside the
container (normally `0.0.0.0`). The current `createGatewayClient` accepts only
literal private IP hosts; the current `run.js` rejects `0.0.0.0` and accepts
only explicit loopback/private IP binds. It therefore cannot safely use the
documented Render hostname/bind pattern as written. A future separately
reviewed network adapter must accept an allowlisted internal DNS name while
retaining TLS hostname verification and mTLS, and permit a reachable bind
*only* for a verified private-service deployment. Do not substitute a public
URL, pin ephemeral instance IPs, or relax certificate verification. The 004V
synthetic test records this current rejection; it is a deployment blocker.

## Migration and activation dependencies (future work only)

1. Inventory live database ownership, user/tenant/CRM/session prerequisites,
   current grants, historical migrations, backup, and proven restore path.
   Obtain one-time migration and P0 approvals separately.
2. Establish distinct login credentials/roles `lw_app_runtime`,
   `lw_challenge_runtime`, `lw_gateway_runtime`, `lw_gateway_key_admin`, and
   `lw_migration_owner`; move only the four 004C protected table owners to
   the migration owner and give that owner the narrow base CRM/session rights
   required by the later snapshots. Review how the existing API role changes.
3. Apply `2026-12-14-living-workspace-governed-drafts.sql` **after** existing
   `clients` and `users` tables, and before ownership transfer. This creates
   protected drafts, immutable revisions/reviews/audit. The separate 004R
   migration additionally requires `prospects`, `companies`, and
   `acquisition_missions` before it runs.
4. Apply `2026-12-15-living-workspace-gateway-authority.sql` under
   `lw_migration_owner` after transfer and role provisioning. It requires the
   four 004C tables and CRM lock privileges; it creates the public-key
   registry, gateway claims/audit, locked CRM snapshot and runtime grants.
5. Apply `2026-12-16-living-workspace-gateway-session-snapshot.sql` under the
   owner, after 004R. It requires `session` SELECT/UPDATE privilege for its
   locked snapshot and the 004R claims table.
6. Apply `2026-12-17-living-workspace-review-challenges.sql` under the owner,
   after 004C ownership transfer and `lw_challenge_runtime` provisioning.
   It has no SQL dependency on 004S, but the 004U authenticated runtime needs
   both; keep chronological 004S then 004T application for reviewability.
7. Establish key registry administration, issuer private-key custody and
   revocation, gateway/server and caller certificates, isolated gateway DB
   credential, private connectivity, synthetic non-operational checks, and
   audit monitoring. Then bind 004S session authority and optional 004U
   lifecycle observer behind a separately approved default-off switch.
8. Complete full historical replay, disposable and release regression,
   backup/restore validation, policy resolution, P0 clearance, and explicit
   activation authorization before mounting any draft/review route.

No step above was executed by 004V. Rollbacks are guarded and must not discard
history. Disabling a future workload must leave records intact and prevent new
issuance; it must not delete drafts, challenges, receipts, or audit entries.

## Default-off and unresolved gates

No gateway bootstrap module, credentials, production signing key, review
route, or application lifecycle observer is installed by this candidate.
`LW_GATEWAY_ENABLED` is required to be exactly `true`; a missing module, bind,
certificate, dedicated pool, fingerprint, or session authority refuses
startup. The application gateway client is disabled by default and returns
`gateway_disabled`. Do not use `DATABASE_URL` as a protected gateway fallback.
Review receipts authorize content review only (`sendAuthority: false`); Max,
AMO, provider calls, and outbound authority are unchanged.

Before production can be reconsidered: resolve the Render DNS/bind mismatch;
implement and verify an independently authenticated issuer/signing boundary;
provision service-specific workload credentials and mTLS custody; establish
the actual application SQL role and live role isolation; authorize and record
each migration; prove backup/restore and full migration replay; settle
retention and lawful-erasure policy; resolve inherited AMO and SPEC-071
failures; pass independent full release/P0 acceptance; and obtain explicit
activation authorization. Synthetic tests alone clear none of these gates.
