# Governed draft isolated issuer verification (004O)

**Status:** repository-only cryptographic and challenge implementation.
No issuer, review endpoint, governed draft service, signer, or database
function is mounted in the application runtime. Production activation remains
NO-GO. The 004G admin/tenant-bound-manager policy, interim no-automatic-
deletion policy, CRM evidence ownership, and AMO/outbound separation remain.

## Verified revisions

004N source `6d2ef5bdff88dd1bff01c8cd29ebdfb0b9ddd440` and release
`5af8ae8588dca35215c02a6efb41b8311b77de39` matched their remote
branch HEADs before implementation. This isolated branch descends from 004N.

## Components and boundaries

| Component | Implemented behavior | Required production dependency |
| --- | --- | --- |
| `services/livingWorkspaceGovernedDraftIssuer.js` | Accepts only an opaque server session handle, operation, exact scope, and an internal review event. Loads fresh identity and scope from injected authorities; checks 004G role and tenant binding; generates a 15-second Ed25519 claim with random request ID and nonce. Signs through `currentKey`/`sign` only. Caller actor/tenant/role fields are rejected. | A real adapter to the existing Express session and tenant authority; an independently protected signing workload; canonical scope reads. None is installed here. |
| `services/livingWorkspaceHumanReviewChallenge.js` | Issues a five-minute one-use challenge bound to session hash, actor, tenant, role, artifact, revision, content digest, recipient identity/evidence, and generated review request key. Confirmation requires dedicated action, canonical origin/host, POST JSON, exact CSRF, fresh identity and scope. A consumed internal event can authorize one issuer call. | Durable/atomic challenge store and a bounded, authenticated review route and control. The injected test store is memory-only. |
| `GovernedDraftIssuerEvidenceContract.js` | Existing 004N canonical Ed25519 public-key verifier checks issuer, signature, key version/state, current facts, scope and expiry. | An approved PostgreSQL verifier or protected gateway and atomic DB nonce consumption. `verifyEnvelope` alone never authorizes a write. |

The issuer and challenge rely on `loadIdentity` and `resolveScope` /
`resolveReviewScope` being independently trusted implementations. Their
synthetic test adapters prove the module contracts, not that the present
shared `DATABASE_URL` and session/account role grants meet this assumption.
Neither module contains a private key or imports a provider, AMO execution,
or outbound runtime. The signer interface exposes only a key ID, public
metadata, and a sign operation; ephemeral test private keys remain in the
test closure. An unavailable signer denies issuance. `humanEvent` objects
are internal and never intended for a browser response.

The 004N evidence bytes remain unchanged: Base64URL of canonical JSON,
signed with Ed25519 over the domain-prefixed Base64URL payload. The issuer
validates the same operation scope and key validity window before signing.
The verifier registry supports active, verify-only, and revoked versions.
Old evidence ceases to verify when its key is revoked. The challenge and
issuer do not independently create execution approval or send authority.

## Disposable PostgreSQL compatibility and limits

`test/livingWorkspaceIssuerPg18Compatibility.test.js` uses only a new,
disposable PostgreSQL 18.7 instance and synthetic identities/keys. It
round-trips the signed payload and public key without storing a private key,
checks the Node verifier against the returned public key, confirms nonce
uniqueness, and checks that a synthetic runtime role has no public-key
UPDATE, nonce INSERT, or schema CREATE privilege. The existing 004M PG18
test separately exercises its conditional HMAC/controlled-function harness.

**Neither test establishes a production PostgreSQL Ed25519 verifier.** The
004O PostgreSQL test verifies signature in Node, and its nonce insertion is
by the disposable owner, outside an authorized draft operation. The 004M
HMAC test places a shared secret in its database harness and does not meet
004N/004O public-key custody requirements. No migration, runtime grant,
transactional database replay guard, or service adapter was implemented in
004O. Independent signing-workload identity and custody are likewise
unverified.

## Required next dependencies, in order

1. **Identity and signer custody:** verify actual session/account/tenant
   privileges; bind the existing authenticated Express request authority to
   a restricted signing workload identity, isolated from ordinary DB
   credentials. Define key ownership, rotation, revocation and incident
   recovery. Reject the legacy `id:null` admin and impersonation.
2. **Human control:** attach the isolated challenge to a future dedicated
   authenticated review surface with the existing same-origin/CSRF
   conventions. Use a durable, atomic `take` that cannot replay across
   replicas. Recheck current CRM evidence before issue and before review.
3. **Successor migration:** select and review an Ed25519 public-key verifier
   in PostgreSQL 18.7 or a protected gateway. Protect public-key registry,
   nonce/audit records and controlled operations; revoke direct draft table
   grants. Verify nonce consumption, exact current-row binding and mutation
   commit or rollback together. Keep migration owner separate from runtime.
4. **Service adapter:** require verified evidence for all governed draft
   service operations, with no direct-SQL fallback. Preserve revision CAS,
   immutable history, recipient eligibility, 004G roles and bounded errors.
5. **Release verification:** rerun tenant/CSRF, CRM, governed draft,
   PostgreSQL, Max, AMO, outbound and full P0 gates on the exact candidate.
   Production migration, endpoint mount, merge and deployment require
   separate approval and independent verification.

Repository completion here means the isolated issuer, verifier contract,
human challenge and synthetic compatibility tests pass. It does not confer
production readiness, permission to send, or P0 clearance.
