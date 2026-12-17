# 004X protected gateway infrastructure acceptance

**Status:** inactive repository configuration specification. Gateway transport
code is repository-ready for isolated review; production gateway, issuer,
database migration, approval endpoints, and operational activation are **NO-GO**.
No Render resource or production credential is created by this document.

## Verified live inventory and limits

Read-only Render metadata and PostgreSQL catalog inspection found:

| Item | Verified fact | Limit |
| --- | --- | --- |
| API | `pulseforge-api-migration` (`srv-dbtgtp3bc2fs73f5ukr0`) is a one-instance Ohio Docker **web** service on `migration/render-current-main`, `./Dockerfile`, plan `1c-2g`, public URL, auto-deploy off, `/healthz`. Its latest listed live deploy is `48cfaf3b0f128dffc57a248c749876da79e0a7e1`. | The named `DATABASE_URL` and `SESSION_SECRET` environment keys reveal no values or effective application SQL identity. Linked environment groups were not inspected. |
| PostgreSQL | `pulseforge-production-migration` (`dpg-dbtgtloae00c73dd8040-a`) is an available Ohio PostgreSQL 18 primary, 10 GB, plan `1c-2g`, with no Render connection pool. | Backup/restore, role custody, actual application login, and migration ledger remain unverified. No application rows were read. |
| Protected infrastructure | No private service or synced Blueprint is listed. No direct `LW_GATEWAY_*`, issuer, or challenge credential keys are listed on the API service. | Absence of a directly listed key does not prove absence in linked groups or an external secret manager. Private-service account quota is unverified. |
| Live database catalog | No `living_workspace_%` tables or `lw_app_runtime`, `lw_challenge_runtime`, `lw_gateway_runtime`, `lw_migration_owner`, or `lw_gateway_key_admin` roles exist. `clients`, `users`, `prospects`, `companies`, `session`, and `acquisition_missions` are owned by `pulseforge_production_migration_user`; that inspected login has `CREATEROLE`, and SELECT/UPDATE on these base tables. | The API's `DATABASE_URL` may use that login, but its value was not inspected. Current ownership is incompatible with claiming the proposed least-privilege roles are live. |

Render's published [private service](https://render.com/docs/private-services),
[private network](https://render.com/docs/private-network),
[health check](https://render.com/docs/health-checks), and
[environment secret](https://render.com/docs/configure-environment-variables)
references support same-region private services, internal DNS, service-specific
secret files, and default TCP health checks. Private services have no public
Render URL; only web services support an HTTP health-check path. This verifies
platform capability, not provisioned account identity or custody.

## Inactive gateway service configuration

This is an **equivalent specification, not a Render Blueprint**. The repository
has no `render.yaml` or synced Blueprint. Adding one could create resources on
a later sync, so this milestone deliberately provides no executable manifest.
The future separately authorized resource must be configured as follows:

| Render field or injected setting | Required value or rule |
| --- | --- |
| Type and placement | `pserv`, Pulseforge workspace, Ohio region, same permitted project environment as API and database; no public URL or public ingress. Verify actual private service address under **Connect → Internal** before configuring the client. |
| Source and deployment | This repository at an explicitly approved release SHA, root `./Dockerfile` with Docker command override `node standalone/living-workspace-authorization-gateway/run.js`; auto-deploy **off**, previews off. The existing root image contains the gateway code. A build and cold-start test are required before adopting this command. |
| Compute | Initial one instance, `1c-2g` as the inspected API/database convention; reassess with measured gateway load and PostgreSQL connection limits. No persistent disk. |
| Listener | `LW_GATEWAY_ENABLED=true` only at an approved activation, `LW_GATEWAY_PRIVATE_SERVICE=true`, Render-injected `RENDER_SERVICE_TYPE=pserv`, `LW_GATEWAY_BIND_HOST=0.0.0.0`, explicit `LW_GATEWAY_BIND_PORT` equal to the configured private TCP port. Use a permitted port such as `10000` only after Render confirms it for this resource. |
| Bootstrap | `LW_GATEWAY_BOOTSTRAP_MODULE` points to a separately reviewed module available only in the gateway image. It returns TLS server key/cert/CA, pinned caller fingerprints, trusted session authority, a dedicated `lw_gateway_runtime` PostgreSQL pool, and a redacted logger. **No production bootstrap module exists.** |
| Gateway pool | Dedicated credential; bounded `max` initially 4, connection timeout 1–5000 ms. Existing gateway code sets lock timeout 5 s, statement timeout 10 s, transaction timeout 15 s, and session-resolution timeout 3 s. Verify live database connection headroom before provisioning. |
| Network and health | Internal DNS hostname must match `expectedGatewayHost` and server certificate identity in the API client. Render's default **TCP** check establishes only port readiness. The mTLS `/health` path is for an authorized synthetic operator check; it cannot replace the TCP platform check or prove database/issuer readiness. |
| Logging and rollback | Redacted outcome/correlation only; no claim, draft, session, key, recipient, or credential. Stop gateway issuance/client binding first, preserve all SQL history and audit, then roll back the service image/command if approved. Never use a migration rollback to disable traffic. |

The API client remains disabled by default. A later authorization must inject
the exact `https://<internal-host>:<port>/v1/governed-draft-operation`,
`expectedGatewayHost`, CA, client certificate/key, and bounded timeout from
operator-controlled configuration. The 004W client rejects arbitrary public
hosts, redirects, plaintext, and invalid TLS identity. No browser or Max
input may select the destination. An incomplete configuration fails closed;
there is no direct database fallback.

## Identity, secret, and SQL grant contract

Use **separate service-specific secret files or approved external custody**,
not a shared environment group for gateway/issuer private keys or database
credentials. Render secret files are plaintext at runtime under `/etc/secrets`;
their availability does not prove independent custody. Rotation owners below
must be named in an operational runbook before activation.

| Identity | Credential source and permitted authority | Forbidden authority; rotation owner |
| --- | --- | --- |
| Existing API / future `lw_app_runtime` | Existing Express session and tenant authority; ordinary API SQL. Separately scoped app-side client cert and challenge-store access only through their dedicated adapters. | No signing private key, gateway SQL credential, migration login, or protected draft DML. API operator rotates existing session/database credentials; actual API SQL login must be verified first. |
| Trusted issuer | Independently protected Ed25519 private key and authenticated, session-backed issuance interface. It signs the accepted 004N envelope after 004O human control and current 004S authority checks. | No gateway SQL credential or draft execution. A separate security custodian rotates keys. **Current 004S composition injects a signer in process; an independently isolated production issuer and its authenticated adapter are not implemented.** |
| Gateway / `lw_gateway_runtime` | Gateway-only PostgreSQL login; server TLS key/cert; CA; pinned API/issuer caller certificate fingerprints. May read permitted base facts through narrow snapshots, verify public keys, perform authorized draft operations, consume claims, and write audit in one transaction. | No signing private key, challenge-store grant, schema ownership, AMO approval, or outbound. Gateway operator rotates DB and TLS credentials. |
| Challenge store / `lw_challenge_runtime` | Dedicated app-side SQL login with challenge SELECT/INSERT and UPDATE of only `consumed_at,outcome`. | No protected draft, gateway claim/key registry, DDL, or signing key. Application security operator rotates this login independently. |
| Migration owner / `lw_migration_owner` | Separate one-time SQL login/role owning protected tables, immutable triggers, and SECURITY DEFINER CRM/session snapshot functions. | No routine runtime use. Database owner rotates/revokes its credential after controlled migration. |
| Key administrator / `lw_gateway_key_admin` | Separate credential to register public keys, shorten validity, move state toward `verify_only` or `revoked`, and inspect key events. | No private material, draft DML, or gateway claim insertion. Security custodian rotates independently. |

The 004R SQL grants gateway `SELECT,INSERT` on draft/revision/review data,
column-limited draft CAS UPDATE, claim/human-event/audit INSERT, public-key
SELECT, base actor/tenant/mission SELECT, and EXECUTE on migration-owned,
tenant-filtered CRM snapshot. The 004S SQL grants only EXECUTE on the locked
session snapshot. The 004T SQL grants challenge SELECT/INSERT and two-column
UPDATE only to the challenge role. Runtime roles must not own protected
objects or receive migration rights. Verify effective role memberships,
`PUBLIC` and default grants, trigger ownership, and negative access from each
future login before any live migration decision. The current live catalog
does **not** satisfy this matrix.

## Signing and certificate custody lifecycle

1. Generate the Ed25519 key outside the repository, browser, database, and
   ordinary API runtime under separately approved custody. Put the private
   material only in an independently restricted issuer service/secret store;
   audit creation, access, and replacement without logging the key.
2. Register only the public key under a unique versioned `kid` through the
   key-admin identity. Audit publication and verify the issuer's selected key
   matches the registry. The registry's migration trigger prevents public-key
   replacement, expired-validity extension, and reactivation of revoked keys.
3. Rotate by publishing the next public key, installing its private half only
   in the issuer, switching issuance, and retaining the previous key as
   `verify_only` for a bounded in-flight window. Then revoke it. Keep old
   claims bound to their original `kid`; gateway nonce uniqueness still
   prevents reuse. Test a live-like interrupted rotation before activation.
4. On suspected compromise, disable issuance, mark the public key revoked,
   refuse new operations, reconcile uncertain gateway outcomes by signed
   read, replace issuer credentials, and preserve audit/key-event history.
   Never re-enable the compromised `kid`.

Issue the gateway server certificate for its **actual** Render internal DNS
name and the caller certificate for the approved API/issuer workload. The
gateway trusts only the approved CA and pinned caller fingerprints; the client
verifies the gateway CA and DNS identity. Assign distinct server/client keys,
restricted service-specific custody, expiry monitoring, and a dual-trust
rotation window. On revocation or compromise, remove the old pinned caller
fingerprint/CA trust, rotate the certificate and private key, and verify old
clients fail before database work. Missing, expired, wrong-name, untrusted, or
unrecognized certificates fail closed. Private networking is never sufficient
caller authentication. Render does not supply this custom certificate or CA
lifecycle automatically in the inspected configuration.

## Isolated acceptance and limits

The 004V/004W transport and startup suites cover private-service guard,
internal hostname and listener validation, mTLS, invalid caller, wrong server
identity, missing credentials, expired certificates, redirects, timeouts,
bounded messages, default-off behavior, redacted startup refusal, and no
outbound operation. The 004R–004U disposable PostgreSQL 18.7 suites cover
dedicated role denial, gateway identity, Ed25519 issuance and key
rotation/revocation, durable one-use challenges, exact revision, tenant and
recipient evidence, atomic nonce/audit transactions, and immutable history.
The selected Max, Command Deck, tenant, AMO and outbound boundary tests are
also run against this candidate. These are synthetic **repository** checks.

No production secret custody, independently deployed issuer, live certificate
rotation, live database grants, backup restoration, or private-service DNS
resolution is verified by those tests. The seven SPEC-071 failures remain in
the selected AMO/outbound suite. The separately recorded 46 AMO baseline
failures are not claimed resolved. None of this evidence clears a P0 gate.

## Ordered prerequisites and safe disable

1. Reconcile the authoritative release SHA, historical migration replay,
   production backup and restore evidence, role ownership, application SQL
   identity, connection limits, and independent P0 clearance. No production
   database change is authorized by 004X.
2. Provision distinct roles and credentials under controlled authorization;
   apply `2026-12-14-living-workspace-governed-drafts.sql` after `clients` and
   `users`; transfer its four table owners to the migration owner.
3. Apply `2026-12-15-living-workspace-gateway-authority.sql` only after its
   role, owner, CRM, and mission prerequisites; then apply
   `2026-12-16-living-workspace-gateway-session-snapshot.sql` after session
   lock privileges; then `2026-12-17-living-workspace-review-challenges.sql`
   after challenge-role provisioning. These files are **unapplied** today.
4. Independently provision key custody, public-key registry administration,
   gateway private service, caller/server certificates, exclusive SQL login,
   issuer trust adapter, audit monitoring, and synthetic mTLS probes. Keep
   client, issuer, lifecycle observer, and review routes disabled throughout.
5. Complete actual negative role tests, credential rotation and recovery,
   full release regression, retention/lawful-erasure policy, inherited AMO and
   SPEC-071 failures, P0 gates, and explicit activation authorization.

To disable safely after any future activation: stop new issuance and API
gateway calls, close private-service traffic, retain all challenge, revision,
review, nonce and audit history, and verify no alternate direct SQL path.
Never auto-delete, purge, send, or hand off to AMO. The approved 004G roles and
interim no-automatic-deletion policy remain unchanged.
