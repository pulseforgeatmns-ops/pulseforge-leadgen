# Governed draft trusted authorization boundary (004M)

**Decision: conditional design verified; issuer ownership unresolved; live activation NO-GO.**
This branch adds only this specification and a disposable PostgreSQL 18.7
harness. It adds no production role, migration, route, secret, draft service
call, or authorization provider. The 004L direct-grant model remains
insufficient for live use.

## Current owners and limits

| Concern | Existing owner and evidence | Boundary consequence |
| --- | --- | --- |
| Login/session | `server.js` bcrypt login rotates and saves an `express-session` row via `connect-pg-simple`; the cookie carries a signed, HttpOnly session ID. `utils/sessionLifecycle.js` checks active account, role, credential tag, and expiry. `middleware/auth.js` binds `req.user`. | Only the authenticated server request context can initiate an evidence request. The legacy `id:null` admin fallback is ineligible. A body or Max conversation cannot supply actor identity. |
| Tenant | `routes/api.js` `/api/clients/active` uses `assertAuthorizedClientSwitch`, operator-switchable clients, and `req.session.active_client_id`. `utils/tenantAuthorization.js` reconciles selection. `services/livingWorkspaceGovernedDraftService.js` rechecks live `users` and `clients`. | Issue only for the current, revalidated session tenant. Client-provided tenant IDs are lookup hints, never authority. Tenant switch invalidates claims for the old tenant. |
| Human control | `routes/identityTenantSelection.js` shows a bounded same-origin/CSRF challenge pattern. Other approval routes have their own checks. Draft service requires `context.humanControl===true` and exact `approve_content_review` action. | No mounted draft review endpoint or approved draft-specific CSRF/challenge issuer exists. A Boolean passed to the service is not independently verifiable by PostgreSQL. |
| Draft policy | `services/livingWorkspaceGovernedDraftService.js` implements 004G admin and tenant-bound manager access, viewer/client denial, impersonation denial, CRM evidence re-read, exact review binding, atomic audit. | Eight service methods remain the domain owner. Its `context.source='server_session'` is a caller assertion, not a DB proof. |
| Database | `db.js` exports one shared pool using `DATABASE_URL`. The 004K fixture proves a migration owner and a limited runtime role can be separated, while current service still needs broad direct table grants. | The runtime credential cannot be the sole source of tenant or human-review claims. Session variables and unsigned function arguments are insufficient. |
| Other approvals | `ExecutionApproval.js`, `AmoOperatorApproval.js`, and outbound governance own execution approval. Draft receipts have `send_authority=false`. | No draft receipt can authorize AMO or sending. Audit and immutable history remain in the governed draft domain. |

The existing session stack is the **identity authority**, but the repository
does not establish an **independently controlled evidence issuer**. In
particular, its shared pool also backs the session store and other account
operations. A runtime credential holder's ability to read or change session,
user, and tenant state must be inventoried and restricted before treating a
fresh session lookup as independent. No production signing-key custody,
rotation, verifier-key custody, or live human review ceremony has been
approved. Those facts prevent a production-ready issuer decision here.

## Conditional minimum architecture

1. A server-only issuer, called by the existing authenticated request
   middleware, revalidates the signed session, account, tenant selection,
   004G role, and operation. For review, it verifies an explicit same-origin,
   session-bound, single-use human confirmation tied to the exact rendered
   artifact, revision, content digest, recipient reference, evidence version,
   and evidence digest. The issuer must use key material and identity state
   that the ordinary runtime database credential cannot create or alter.
2. The issuer produces a short-lived signed internal assertion. The browser
   receives no assertion. The service passes it to a controlled database
   operation. Binding data and a request identifier are checked again there.
3. A separately owned PostgreSQL verifier checks signature, issuer and key
   version, expiration, session/actor/tenant status, role, operation, exact
   target binding and one-use nonce. Verification and the authorized data
   operation, audit insert, and nonce consumption occur in one transaction.
   Any failure rolls back all three. No direct-SQL fallback exists.
4. The migration owner owns verifier functions, keys and draft schema. The
   ordinary runtime role has schema `USAGE` and `EXECUTE` only on the
   specifically approved functions. It has no direct draft/history/audit or
   key table access, schema `CREATE`, trigger modification, owner membership,
   or ability to assume a review role. Pin function `search_path`, schema
   qualify references, and revoke `PUBLIC` execution.

The disposable harness proves the cryptographic/function/grant shape is
possible. It uses a synthetic key and synthetic session table inaccessible to
the runtime role. It is **not** a production migration, service adapter, or
proof that existing session storage currently has that separation.

## Internal evidence contract

One assertion per operation and target, with strict versioned encoding:

| Field | Required meaning |
| --- | --- |
| `v`, `iss`, `kid` | Contract version, approved issuer, verifier key version. Unknown values fail. |
| `sid`, `requestId` | Server session and request correlation; neither may be supplied as a browser authorization credential. Never log raw session ID or assertion. |
| `actor`, `role`, `tenant` | Fresh authenticated account row, approved 004G role, active authorized tenant. Manager must be bound to that tenant. |
| `op` | Exactly one of `listDrafts`, `getDraft`, `getReadiness`, `createDraft`, `appendRevision`, `refreshRecipientEvidence`, `listRevisions`, `listContentReviews`, `submitContentReview`. List scopes bind tenant and bounded pagination; a single-object operation binds artifact ID. |
| `artifact`, `revision`, `contentDigest` | Exact target and expected current revision/content where applicable. Create binds the proposed artifact and idempotency key. History binds the artifact. |
| `recipientRef`, `evidenceVersion`, `evidenceDigest` | Current canonical CRM recipient/evidence snapshot for refresh and review. Missing recipient remains an explicit blocker for review. |
| `human` and `humanEventId` | Only for content review: authenticated explicit confirmation with same-origin/CSRF proof, one-use event, rendered-content binding. A conversation or generic Boolean cannot mint this. |
| `iat`, `exp`, `nonce` | Short validity window, one-use identity. Expired, repeated, revoked, or future-dated evidence fails closed. |

Sign a canonical byte representation, not arbitrary client JSON. The
production choice of signature algorithm, key versioning, rotation window,
and key custody is still open. Evidence is internal and must be redacted from
logs. Invalidation occurs on logout/session rotation, user deactivation or
role change, tenant switch/deactivation, revision/content change, recipient
evidence change, key revocation, expiration, or nonce use. The verifier must
check the current row under lock for revision/recipient binding; a signed
snapshot alone is insufficient. Successful and refused operations need
correlated audit receipts, with the verified actor and tenant, without
exposing the token. Refusal audit must not accidentally commit a consumed
nonce while the attempted mutation rolls back.

## Database boundary and compatibility

The controlled database operations must cover all nine existing service
methods (readiness shares read primitives), including CRM evidence reads.
That is a successor migration and service adapter, not a change to the
historical 004C migration. PostgreSQL foreign keys, unique keys, digest
format checks, `send_authority=false`, and immutable triggers independently
enforce data integrity; they cannot attest actor, tenant selection, CSRF, or
human intent. A production implementation must also preserve revision CAS,
idempotency, recipient eligibility, tenant-scoped CRM visibility, audit
atomicity, and existing bounded errors. No new CRM or execution path is
needed.

The harness verifies synthetic read/create/revise/refresh/history/review
authorization gates, one-use claims, role/tenant restrictions, grant
separation, review binding, immutable trigger presence, audit actor
consistency, and AMO authority separation. `revise` and `refresh` in the
harness **only verify admission**; they do not implement draft mutations.
It does not test real session middleware, a draft HTTP review ceremony,
production credentials, historical migration replay, or the full 004C
service behind controlled functions. Those are implementation dependencies,
not passed acceptance gates.

## Required implementation sequence before activation

1. Approve issuer ownership and credential custody. Ensure the runtime DB
   role cannot mint evidence, change signing/verifier keys, or alter the
   session/account/tenant facts on which issuance relies. Prove this against
   the actual deployment role inventory. Define rotation, revocation,
   incident recovery and audit retention.
2. Build a server-only issuer adapter from existing session, tenant, 004G
   and draft-specific human confirmation contracts. Add explicit request
   binding and CSRF tests. Keep the service unmounted during this work.
3. Add a successor migration with protected verifier/nonce tables,
   controlled operations and least-privilege grants. Remove direct table
   access, pin search paths, and verify default deny in disposable PG18.
4. Adapt `services/livingWorkspaceGovernedDraftService.js` to require
   evidence for every method, with no direct-SQL fallback. Preserve 004C
   contracts and CRM source authority. Test concurrency, stale revisions,
   recipient changes, replay, rollback and audit identity end to end.
5. Re-run Living Workspace, tenant, CSRF, CRM, Max, AMO, outbound and P0
   suites on the exact release candidate. Production migration, endpoint
   mount and activation require separate approval and all P0 gates.

**Verdicts:** 004M design/harness is repository GO as an isolated
specification. Production integration and activation are NO-GO until the
issuer and dependent role/session boundaries are proven and the successor
implementation passes its release gates. Interim retention still forbids
automatic expiry/deletion; 004I erasure remains non-executing.
