# 004U session lifecycle and credential isolation

**Status:** isolated, default-off repository integration. No production bootstrap
installs `app.locals.livingWorkspaceChallengeLifecycle`, mounts the review
router, or applies a protected migration. Production activation remains NO-GO.

## Existing authority and invalidation

The optional observer in `services/livingWorkspaceChallengeLifecycle.js` derives
the challenge session digest from the existing Express session ID and uses the
existing session actor and active tenant. It owns no session or tenant state.
It requires the dedicated 004T challenge store. If no observer is installed,
existing routes retain their behavior and 004S session authority checks still
reject an invalid session at confirmation.

| Existing event | 004U behavior | Confirmation authority |
| --- | --- | --- |
| `/logout` | Consume open challenges for the old session before session destruction. Session destruction proceeds if the observer fails. | Missing session is rejected. |
| Session regeneration by account guard | Consume open challenges before regeneration when configured. | Regenerated/expired/revoked session is rejected. |
| `/api/clients/active`, `/api/v1/tenant/activate` | Consume old-tenant challenges before a different tenant is selected; configured observer failure returns 503. | Current tenant must match the signed challenge. |
| Identity-only tenant selection | Consume old-tenant challenges after its existing atomic selection commit. | If observer fails after commit, changed session tenant still rejects confirmation. |
| User role, client, active-state change; password reset; account deletion | Existing `revokeUserSessions` deletes stored sessions, then consumes all open challenges for the actor through the optional observer. | Deleted session, changed role/client, or inactive account is rejected. |
| Expiration, external revocation, tenant access removal, deactivation outside these routes | No event hook is claimed. | 004S reloads session, user, and tenant records and fails closed. |

Actor invalidation is deliberately broader than one session. It never restores
a consumed challenge. PostgreSQL's atomic `UPDATE ... consumed_at IS NULL`
allows either confirmation or invalidation to consume a challenge, never both.
A confirmation that consumed first still needs current session authority,
exact revision and CRM evidence, issuer signing, and gateway verification.
There is no live HTTP review endpoint or direct database fallback.

## Workload separation

| Identity | Isolated access | Explicit denial and production dependency |
| --- | --- | --- |
| Application session/runtime | Existing session and tenant authority; optional injected challenge observer | No protected draft tables, gateway credential, or signing key. Production challenge credential custody is unverified. |
| `lw_challenge_runtime` | Challenge SELECT/INSERT and consumption outcome UPDATE | No protected drafts, gateway claims, key registry, or schema DDL. Dedicated production credential is unprovisioned. |
| Trusted issuer | Injectable signing interface, active Ed25519 key | No ordinary DB credential can substitute for human control. Production key custody, rotation, and workload identity are unverified. |
| Protected gateway `lw_gateway_runtime` | mTLS caller check, signed claim verification, atomic nonce and draft operation | No protected schema/history ownership or challenge-table grant. Production mTLS and dedicated credential are unprovisioned. |
| `lw_migration_owner` | Protected schema ownership and guarded migrations | Never an ordinary runtime identity. Production migration has not been applied. |

The PostgreSQL 18.7 disposable suite uses synthetic users, role grants, test
certificates, and ephemeral Ed25519 keys. It verifies cross-instance
invalidation and a confirmation/invalidation race, absent or underprivileged
credentials, missing/invalid mTLS configuration, signer outage and key
expiry/revocation/rotation, gateway outage, and exact-revision content-review
receipts with `sendAuthority: false`. Infrastructure custody and actual
production grants require independent verification. The interim no-automatic-
deletion policy and all P0 gates remain in force.
