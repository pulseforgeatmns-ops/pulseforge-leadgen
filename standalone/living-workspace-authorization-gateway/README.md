# 004R protected gateway foundation

This directory is an isolated service entry point. Nothing in the Pulseforge
application imports `run.js` or mounts its HTTPS operation path. The code and
successor migration are unapplied to production.

## Interface and trust

`node standalone/living-workspace-authorization-gateway/run.js` starts only when
`LW_GATEWAY_ENABLED=true`, `LW_GATEWAY_BOOTSTRAP_MODULE` names an independently
provisioned module, and `LW_GATEWAY_BIND_HOST`/`LW_GATEWAY_BIND_PORT` are explicit.
Wildcard bind addresses require the 004W private-service guard below. The bootstrap module must export
`createGatewayDependencies()` returning TLS key/cert/CA, a dedicated gateway
PostgreSQL pool, pinned client certificate SHA-256 fingerprints, a trusted
`sessionAuthority`, and an optional redacted logger. It must set bounded pool
connection timeouts (1–5000 ms; enforced), and obtain secrets outside this repository. No bootstrap
module or credential is supplied by 004R.

004W permits `LW_GATEWAY_BIND_HOST=0.0.0.0` only when Render supplies
`RENDER_SERVICE_TYPE=pserv` and the operator explicitly sets
`LW_GATEWAY_PRIVATE_SERVICE=true`. This permits a Render private service to
receive traffic on its configured port; it does not make a web service private
or authorize a caller. Do not set the private-service flag on any public
service. The gateway client requires an exact configured Render internal DNS
hostname (such as `gateway-ne5j`) and validates its certificate against that
same name. Client and server still require mTLS credentials. Loopback client
destinations are an explicit isolated-test option and are refused with
`NODE_ENV=production`. No production bootstrap or route is supplied by 004W.

The HTTPS listener requires a CA verified client certificate and a matching
fingerprint before gateway code touches PostgreSQL. A certificate or header
alone does not authorize a draft operation. The caller also supplies an exact
004N `envelope` and the operation's allowed arguments in a JSON POST to
`/v1/governed-draft-operation`; the request body is limited to 16 KiB.
`sessionAuthority.resolve({claim,db})` **must** independently recheck the current
authenticated session, actor, tenant, role, impersonation state, request ID,
and active 004O human ceremony for content review. Its returned facts must not
come from request body claims. The gateway compares the facts with the signed
claim and current user/tenant records. This live adapter is an explicit
production integration dependency; the synthetic test adapter is not a live
identity authority. A session store outage must refuse all operations.

The gateway accepts only a fixed set of arguments: append accepts `content`;
the other eight methods take none. Selection, paging, recipient, revision,
mission, and idempotency identity come from signed scope. Default operator
provenance is used. The gateway never exposes AMO approval or outbound methods.

## Transaction and database roles

The gateway pins one PostgreSQL client. It verifies the public key and claim,
requires `current_user=lw_gateway_runtime`,
rechecks current authority and scope, inserts a unique `(issuer,kid,nonce)`,
executes the existing governed draft service, inserts a correlated gateway
audit row, then commits. Any refusal or database failure rolls back the claim
and domain changes. A lost commit response must be resolved by a new signed
read; do not blindly replay a mutation. The 004C revision CAS and immutable
history triggers remain in use. PostgreSQL transaction and statement timeouts
bound database work; session authority resolution is capped at three seconds.

The additive `2026-12-15-living-workspace-gateway-authority.sql` migration is
one-time and **must remain unapplied** until a separate release decision. It
requires the four distinct preprovisioned roles and ownership of the four
004C tables by `lw_migration_owner`. The owner needs grant options on base
tenant/actor/mission reads and `SELECT, UPDATE` on CRM prospects and companies
to provide the narrow, tenant-filtered `FOR SHARE` snapshot. Those elevated
CRM privileges are never granted to either runtime role. Production migration
ownership and grants require a separate controlled review.

| Role | Draft records | Key registry | Claims and gateway audit | CRM |
| --- | --- | --- | --- | --- |
| `lw_migration_owner` | owns schema and immutable triggers | owns | owns | locked snapshot function owner |
| `lw_gateway_runtime` | select, insert, draft CAS update columns | select | insert, select | execute tenant-filtered snapshot only |
| `lw_app_runtime` | none | none | none | unchanged by this migration |
| `lw_gateway_key_admin` | none | select, insert, state/expiry update | key events read | none |

Neither runtime role owns protected tables or can disable triggers. The key
administrator may revoke or shorten a key but may not change its identifier or
public material. Gateway identity is a trusted operational boundary: a stolen
gateway database credential could directly insert governed draft rows within
its granted SQL privileges. Production must isolate and rotate that credential,
restrict service egress and database connectivity, and monitor the correlated
gateway audit. Database grants alone cannot prove that every gateway-role SQL
statement came through the signed verifier.

The guarded rollback refuses to remove any key, nonce, human event, or audit
history. It leaves ordinary runtime direct access revoked and does not restore
older broad grants.

## Remaining release gates

Render private workload identity, CA and certificate lifecycle, issuer key
distribution/revocation, trusted session and 004O ceremony adapter, exclusive
PostgreSQL credential provisioning, observability, and P0 reliability clearance
are unresolved. No deployment or production activation follows from the
disposable PostgreSQL tests.
