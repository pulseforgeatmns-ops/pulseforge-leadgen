# Governed draft trusted issuer ownership and credential isolation (004N)

**Status:** implementation-ready contract and conditional architecture;
production issuer ownership is **blocked** pending credential and verifier
decisions. This branch contains only this decision, a pure public-key evidence
contract, and synthetic tests. It creates no key, role, migration, endpoint,
service mount, approval, or outbound authority.

## Verified starting point and existing authority

004M: `67fff828af230bbc959d7604e0621b8b7e17f685`.
Release: `5af8ae8588dca35215c02a6efb41b8311b77de39`.
Both remote references matched these revisions before branching.

The existing **Express authenticated request boundary** is the only suitable
operator-identity source: `server.js` verifies login and rotates the
`express-session` ID; `utils/sessionLifecycle.js` revalidates account status,
role and credential tag; `middleware/auth.js` binds `req.user`;
`routes/api.js` and `utils/tenantAuthorization.js` own selected-tenant
authorization. `services/identityTenantSelection.js` shows a transactional,
one-use, same-origin/CSRF challenge pattern, but is specifically for tenant
selection, not draft review. `services/livingWorkspaceGovernedDraftService.js`
rechecks `users`, `clients`, CRM evidence and revision binding, but accepts a
caller-provided `context` and uses the shared `db.js` pool. It is not an
independent issuer. The legacy admin session with `user.id=null`, remembered
impersonation, or a client-provided actor/tenant must never issue evidence.

The 004G policy remains admin for an authorized active tenant and manager
bound to that active tenant; viewer, client, other roles, inactive accounts,
unbound managers and impersonation are denied. Content review requires a
dedicated human action. Interim retention remains no automatic expiry,
deletion, purge, or erasure. CRM owns recipient evidence; AMO and outbound
retain independent execution authority.

## Ownership decision and exact blocker

**Conditional owner:** an internal adapter at the existing Express session
boundary, after account and tenant revalidation, would request a signature
for one governed draft operation. It would not create another login, session
store, tenant coordinator or identity database. The adapter must not be
callable from Max text, the browser, a generic service context, a cron worker,
or the ordinary database connection.

The repository has **no present signing authority with these guarantees**.
`db.js` uses one `DATABASE_URL` pool, including the `connect-pg-simple`
session store and account/tenant operations. The actual deployed database
grants and any independent identity reader or workload signing identity have
not been established here. A runtime credential that can alter the session,
user, or tenant facts checked by an issuer could indirectly influence what
it signs. Also, PostgreSQL 18.7 plus the repository's `pgcrypto` usage does
not establish a reviewed Ed25519 public-key verifier inside the database.
The 004M HMAC harness holds a shared secret in the database and therefore
**does not satisfy 004N's asymmetric key-custody requirement**.

The preferred **conditional** design is Ed25519 signatures by a restricted
server workload signing identity and verification with a public key. This
choice avoids placing the signing secret in PostgreSQL. It remains blocked
until operators select an available signing facility and an independently
reviewed database verifier or protected gateway, prove role isolation, and
approve the trust assumptions below. Naming the existing Express server as
the owner does not close that gap.

## Credential custody and failure model

| Component | Required custody and privilege |
| --- | --- |
| Issuer adapter | Existing authenticated server request stack only. It may call a dedicated signer through workload identity. It never receives an exportable production private key or accepts client fields as identity proof. The signer policy permits only this workload and this evidence domain. |
| Signing facility | An approved non-exportable Ed25519 key, versioned by `kid`; audit each signing request by request ID and workload. No browser, ordinary DB role, Max worker, cron worker, or general provider credential can call it. No production facility is verified yet. |
| Verifier | Database-owned public-key registry or an independently protected gateway. Only public keys and lifecycle metadata are stored there. No signing secret or ordinary DB credential is sufficient to produce a valid claim. The PostgreSQL verification implementation is unselected and must be reviewed before any successor migration. |
| Migration owner | Owns governed draft schema, verifier functions and nonce ledger; distinct from application and session roles. No runtime membership or `SET ROLE` path. |
| Draft runtime role | No direct draft, revision, review, audit, key-registry or nonce-table DML; no schema `CREATE` or trigger changes. Only approved controlled operations, and only after proof verification. Existing broad 004K grants must be removed in a successor migration before activation. |
| Session/account authority | Must remain current and independently credible to issuer. A dedicated session writer/identity reader boundary or equivalent verified role separation is needed if the general `DATABASE_URL` role can rewrite the same facts used to authorize issuance. The exact grant changes require an actual deployment-role inventory. |

Trust assumptions: the Express request stack and signer workload identity
are uncompromised; the browser has only its signed, HttpOnly session cookie;
the signing facility prevents export and unauthorized invocation; the public
key registry and verifier code are migration-owner controlled; the session,
account and tenant facts used for issuance cannot be forged by the **draft
runtime credential alone**. A full application-process compromise, signer
workload compromise, or migration-owner compromise is outside that limited
credential-separation claim and requires incident response. These assumptions
are not yet established for production.

**Rotation:** publish a new public key/version in `verify_only` or staged
state; activate the new signing version; accept already issued old claims for
at most their 30-second TTL while old key is `verify_only`; then revoke it.
Verifier key validity must cover the claim's entire issuance-to-expiry
interval; `signingNotAfter` prevents a retired key from validating claims
issued after its cutover. Unknown, disabled, or expired `kid` fails closed. **Compromise:**
revoke the affected key immediately, disable draft operations, reject every
outstanding claim under that version, rotate workload authorization and key,
preserve audit/nonce records, assess session/account integrity, and resume
only after privilege and tenant checks pass. A compromised DB credential
requires separate rotation and grant review. No token or raw session ID is
logged. Safe disable leaves drafts and immutable history intact.

## Exact internal evidence contract

`GovernedDraftIssuerEvidenceContract.js` defines a pure, inactive public-key
verification format. The envelope has exactly `payload` and `signature`,
both unpadded Base64URL. Payload is UTF-8 canonical JSON using the existing
recursive lexicographic-key ordering in `GovernedDraftContract.canonicalJson`;
arrays retain order. Verification rejects noncanonical bytes, extra fields,
malformed encoding and signatures. Sign the UTF-8 bytes of
`pulseforge.living_workspace.governed_draft.authorization.v1\n` followed by
the **Base64URL payload string** using Ed25519. Cross-language test vectors
and duplicate-key/Unicode/number normalization checks are mandatory before
a PostgreSQL implementation. This format is not a browser credential.

The claim has exactly: `v=1`; `issuer=pulseforge-session-authority`; `kid`;
`sessionHash` (opaque 64-hex server session correlation, never raw SID);
`requestId`; `actorId`; `tenantId`; `role`; `operation`; `scope`;
`humanEventId` (null except review); millisecond `issuedAt`, `expiresAt`
(maximum 30 seconds); and one-use `nonce`. The key registry has `active`,
`verify_only` and `revoked` states plus `notBefore`, `signingNotAfter`, and
`notAfter` limits. Only `active` signs;
`verify_only` may verify old claims. The verifier compares all claims with
**independently sourced current** session, actor, tenant, role, operation and
target facts. A caller-provided `expected` object is merely the pure test
seam, never itself authority in production.

The `scope` object always has exactly these fields, with null for
inapplicable values: `artifactId`, `missionRef`, `revisionId`, `contentDigest`,
`recipientRef`, `recipientEvidenceVersion`, `recipientEvidenceDigest`,
`pageLimit`, `pageBefore`, `idempotencyKey`.

| Operation | Required target and binding before issuance |
| --- | --- |
| `listDrafts` | Tenant, bounded limit/cursor and request identity. No artifact. |
| `getDraft`, `getReadiness` | Tenant and artifact; readiness derives from fresh canonical evidence. |
| `createDraft` | Tenant, proposed stable artifact ID, actor, optional mission reference and idempotency key; the service still validates any mission reference. |
| `appendRevision` | Artifact, expected current revision (nullable on first append), new content digest, recipient reference/evidence if present, idempotency key. |
| `refreshRecipientEvidence` | Artifact, expected current revision, canonical recipient reference and evidence snapshot, idempotency key. |
| `listRevisions`, `listContentReviews` | Artifact and bounded history cursor/limit. |
| `submitContentReview` | Artifact, exact current revision/content digest, canonical CRM recipient identity, evidence version/digest, review idempotency key and dedicated human event ID. |

The pure validator checks version, issuer, role, operation, encoding,
signature, key state/time, scope, human event presence, current-fact binding,
expiry and replay membership. The future database operation must consume
`nonce` atomically with the actual read/write, exact row locking and audit.
An in-memory set is only a synthetic test substitute. The current pure
contract is **not** an issuer or an operation authorization endpoint.

## Dedicated human-review ceremony

1. An authenticated operator opens the selected draft through the existing
   Command Deck or a future bounded review surface. The server provides the
   exact artifact/revision/content digest and canonical CRM recipient/evidence
   snapshot; no fixture or Max conversation is approval evidence.
2. The server records a short-lived, single-use **review challenge** bound
   to session generation, actor, selected tenant, artifact, revision,
   content digest, recipient reference, evidence version/digest, origin,
   and a random control nonce. The challenge record contains no signing
   secret. This is a new draft-specific control, modeled on the existing
   tenant-selection one-use challenge; it does not reuse that challenge.
3. A dedicated review control requires an explicit operator click/submit,
   exact same-origin `Origin` and `Host`, approved content type, CSRF token
   bound to that challenge/session, and a visible confirmation of current
   content and recipient. No generic `humanControl=true` body flag or
   conversational text satisfies this step.
4. On submit, reload session and current account/tenant role, reject
   impersonation, lock/recheck draft revision and fresh CRM evidence, then
   consume the challenge once. If anything changed, refuse and require a new
   review. Only then may the issuer request a signature for
   `submitContentReview`; the database consumes that claim once and writes
   exact review receipt and audit in one transaction. Unknown recipient,
   stale evidence, expired challenge, or signing/verifier outage fails closed.
5. The receipt remains `content_review_only` with `send_authority=false`.
   AMO `ExecutionApproval.js`, `AmoOperatorApproval.js`, and outbound controls
   never consume this claim or receipt as sending authority.

No live review route or challenge is implemented in 004N. The existing
session tenant-selection route is proof of a pattern, not proof of this
ceremony.

## Successor migration and service adapter specification

The successor to `migrations/2026-12-14-living-workspace-governed-drafts.sql`
must not rewrite historical migrations. It must create a migration-owned
public-key registry and one-use nonce/audit correlation records, install an
approved public-key verifier or protected gateway, pin function search paths,
revoke `PUBLIC` execution, and revoke ordinary direct draft/review/history
table privileges. No controlled function may trust `SET app.tenant_id`,
unsigned actor arguments, or a role the runtime credential can assume.
Verification, current-row checks, nonce consumption, domain write and audit
must commit or roll back together. Reads need a defined consumption strategy
that cannot partially use a token across multiple rows. Immutable triggers,
foreign keys, CAS, idempotency, CRM eligibility and `send_authority=false`
remain intact. Unknown/foreign artifacts return the existing bounded
`unavailable` shape; malformed/stale proof denies deterministically.

`services/livingWorkspaceGovernedDraftService.js` must require a verified
claim for all nine methods, remove direct-SQL fallback, keep the same 004G
policy and result semantics, and use the existing canonical CRM reader. A
future server-only issuer adapter would depend on `server.js` session and
`utils/sessionLifecycle.js`, `middleware/auth.js`,
`utils/tenantAuthorization.js`, `routes/api.js` tenant selection and a new
dedicated review control. No Max `/open` or `/ask` runtime binding is needed.
`db.js` and session-store role use must be inventoried before credential
changes; no live credentials or roles are changed here.

## Dependency-ordered implementation phases

| Phase | Exact components | Acceptance and dependency | P0 boundary |
| --- | --- | --- | --- |
| A. Custody and identity | `server.js`, `db.js`, `utils/sessionLifecycle.js`, `middleware/auth.js`, `utils/tenantAuthorization.js`, session store and deployment role inventory | Select signer/workload identity, prove DB credential cannot forge issuer facts, document rotation/revocation, default-off. No signing until independently reviewed. | Repository design possible now; actual credentials and role grants need release approval. |
| B. Human control | New bounded draft review handler under `routes/`, existing session/CSRF patterns, Command Deck presentation only | Same-origin/CSRF, one-use challenge, exact displayed revision/recipient, role/tenant recheck; replay/conversation denied. No live mount until gated. | P0-gated activation. |
| C. Database boundary | Successor migration under `migrations/`, `test/livingWorkspaceGovernedDraftPg18Privileges.test.js`, new disposable PG verifier tests | Public-key verification or approved gateway, owner/runtime separation, atomic nonce and audit, direct grants removed, safe rollback/disable. | P0-gated production migration and role change. |
| D. Service adapter | `services/livingWorkspaceGovernedDraftService.js`, 004C/004D tests | All nine methods require evidence, preserve CRM, revision CAS, readiness, 004G roles, immutable history; no direct fallback. | Repository implementation may be isolated; service mount P0-gated. |
| E. Release verification | Living Workspace, tenant/CSRF, CRM, AMO, outbound and PostgreSQL 18.7 suites | Exact candidate regression comparison, reviewer identity/audit, missing/expired/replay/compromise, concurrent review, no provider action. | Full P0 clearance, separate merge/deploy/activation decisions. |

**Open decisions:** signer service and workload identity; public-key
verification facility in PostgreSQL 18.7 or protected gateway; actual
session/account/tenant grant split; database role inventory and credential
rotation; cross-language canonicalization vectors; review challenge storage
and operator UX; audit retention and incident procedure. Until these are
approved and independently verified, repository design is GO, but
production integration and activation are **NO-GO**.
