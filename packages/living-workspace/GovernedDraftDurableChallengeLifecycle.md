# 004T durable human-review challenge lifecycle

**Status:** isolated repository implementation. Neither the challenge store nor
the 004S review router is mounted by `server.js`. The 004T migration is
additive and deliberately unapplied outside disposable PostgreSQL 18.7 tests.

## Durable record and custody

`2026-12-17-living-workspace-review-challenges.sql` creates one tenant-scoped
challenge table with a globally unique random challenge ID, actor and role,
session-binding digest, exact artifact/revision/content and CRM recipient
evidence, hashed CSRF, review request key, creation/expiry/consumption times,
outcome, and an audit correlation ID equal to the challenge ID. That same ID
appears as the signed review claim's `humanEventId` and in the protected
gateway human-event ledger. No raw session ID, CSRF token, signing private key,
gateway credential, or email body is stored in this table. Expired and
consumed rows remain; no purge or retention scheduler is installed.

The preprovisioned `lw_migration_owner` owns the table, its immutability
trigger and the guarded rollback. The separate application-side
`lw_challenge_runtime` role gets table SELECT/INSERT and UPDATE of only
`consumed_at` and `outcome`. `lw_app_runtime` and `lw_gateway_runtime` receive
no challenge-table grant. The challenge role receives no protected draft,
issuer-key, gateway-claim, AMO approval or outbound privilege. The table
trigger rejects changes to every binding field and any DELETE, including an
ordinary owner DELETE. Rollback refuses to remove populated history.

## One-use rule

`services/livingWorkspaceDurableReviewChallengeStore.js` pins a bounded
PostgreSQL connection, checks `current_user=lw_challenge_runtime`, and commits
an atomic `UPDATE ... WHERE consumed_at IS NULL RETURNING` before the 004O
ceremony validates CSRF, origin, current identity, revision and recipient.
Concurrent attempts cannot both take the row. If the process stops after
that commit, `consumed_pending` remains terminal for reuse. Subsequent
outcome changes record control confirmation/refusal, signer refusal, gateway
refusal or uncertain gateway outcome, and committed gateway review. They
never clear `consumed_at`. A gateway timeout is recorded as uncertain; it is
resolved by a fresh signed read, never a blind replay.

`invalidateSession` atomically consumes all still-open challenges for the
exact tenant, actor and session digest with a session, tenant or authority
invalidation outcome. This is an explicit hook for future controlled logout,
tenant switch and account-change integration; no production handler is
modified by 004T. The existing 004S session authority and gateway independently
reject missing, expired, revoked, switched, demoted or inactive sessions even
if this hook has not yet run. A production mount must wire the hook to those
lifecycle paths, including cross-instance operation, and verify actual role
grants before activation.

## Isolated acceptance and limits

The disposable PostgreSQL suite exercises distinct challenge-store pools and
integration instances, concurrent confirmations, process interruption after
consumption, explicit invalidation, logout, session expiry and removal,
tenant switch, role change, deactivation, stale content/recipient evidence,
CSRF/origin refusal, signer and gateway outages, audit correlation and
credential isolation. Review still requires 004O Ed25519 evidence and the
004R gateway's atomic nonce, domain-operation and audit transaction. A
challenge row alone is never content-review or send authority.

The isolated tests use ephemeral credentials and a synthetic login. Production
still requires workload identities, signer custody, dedicated challenge-role
credentials, migration review/application, durable deployment wiring,
full release verification and all P0 gates. **Production activation: NO-GO.**
