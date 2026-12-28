# 004S authenticated gateway integration

**Status:** isolated repository implementation. The route factory and gateway
client are not imported or mounted by `server.js`; no production credentials,
gateway service, or migration is activated.

## Authority binding

`services/livingWorkspaceExpressSessionAuthority.js` binds only a request that
has passed the existing Express session and `requireAuth` stack. It rejects
legacy `id:null` sessions, impersonation, missing selected tenant, inactive or
changed accounts, unbound managers, expired/revoked sessions, and missing or
stale login credential tags. It reloads the existing session store and current
`users`/`clients` rows before every issuer call. It uses the existing tenant
authorization helper and never obtains actor, role or tenant from a request
body. The session correlation hash is domain-separated SHA-256 of the opaque
session ID; the raw ID travels only over the internal mTLS channel and is
never in a signed claim, browser response, or log.

The gateway rechecks the stored session in its pinned transaction through
`living_workspace_gateway_session_snapshot`. That migration-owned function
locks the unexpired session row and returns only authorization fields. The
gateway role receives `EXECUTE`, not direct session-table access. This
serializes a concurrent tenant-selection update against the authorized
operation. The gateway also checks current user, tenant, key, claim, scope,
nonce and draft rows before commit. A post-operation identity change causes
the Express adapter to suppress the response; an uncertain mutation outcome
must be resolved through a fresh signed read.

## Integration components

| Component | Responsibility |
| --- | --- |
| `livingWorkspaceGatewayClient.js` | Default-off HTTPS client, private-address target, injected mTLS certificate/key/CA, 16 KiB request and 1 MiB response bounds, 10-second maximum socket timeout, redacted correlation logging. It never uses the ordinary app DB pool. |
| `livingWorkspaceAuthenticatedGateway.js` | Connects the existing 004O issuer and challenge to fresh session identity and canonical gateway reads. All operations use the existing 004N signed scope. Review scope is derived from signed draft and readiness reads, then rechecked before issuance. |
| `routes/livingWorkspaceGatewayIsolated.js` | Unmounted Express router factory for isolated tests. Its operation path excludes review; review requires a challenge, exact CSRF and same-origin POST, explicit `approve_content_review`, and one-use internal event. No signed claim or mTLS credential appears in browser output. |
| `2026-12-16-living-workspace-gateway-session-snapshot.sql` | Additive, unapplied successor to 004R. Requires a separate migration owner with SELECT/UPDATE on the existing session table to perform a narrow `FOR SHARE` snapshot; neither runtime role owns the function or receives session-table DML through it. |

The integration exercises create, get, list, append, refresh, readiness,
content review, revision history and review history through the protected
gateway. The existing governed draft service retains canonical CRM evidence,
immutable revisions, revision CAS, exact-review receipts and audit. A review
receipt remains `content_review_only` and `sendAuthority:false`; AMO execution
approval and outbound remain separate.

## Verification boundary and remaining dependencies

`test/livingWorkspaceAuthenticatedGatewayPg18.test.js` uses only disposable
PostgreSQL 18.7, a synthetic Express login and existing session-store contract,
ephemeral Ed25519 and mTLS keys, and a loopback gateway. It covers valid
admin/manager use, viewer/client and foreign-tenant refusal, session expiry,
role and tenant changes, CSRF, challenge expiry/replay, stale revision and CRM
evidence, gateway and signer outage, caller certificate pinning, atomic nonce
replay, audit rollback and direct-role denial. The challenge store in that
test is a single-process Map with atomic take; it is not a production store.

Production still requires approved signing workload custody, real mTLS
workload identities and rotation, a durable cross-replica challenge store,
independently reviewed session/account database grants, controlled 004R/004S
migration application, end-to-end release validation and P0 clearance. The
existing general application DB credential may still influence session or
account rows; synthetic tests do not prove its production grant separation.
No route mount, deployment, email send, provider call, AMO handoff, or outbound
authority is included here. **Production activation: NO-GO.**
