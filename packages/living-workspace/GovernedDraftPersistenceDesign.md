# LIVING-WORKSPACE-INTEGRATION-004B — durable governed draft design

**Status:** design only, isolated repository branch. No schema, service, endpoint,
approval, or send path is installed by this document. Base contract:
`GovernedDraftContract.js` at `cf9606368291635aa2731a875f04f9a055b615dc`.

## Decision and existing boundaries

The **Living Workspace governed draft domain** owns freeform and pre-mission
email artifacts, their append-only revisions, and content-review receipts.
Implement its future server facade as `services/livingWorkspaceGovernedDraftService.js`
with an injected `db` transaction client, following service patterns such as
`services/aoFollowupService.js`. Put only authenticated HTTP translation in a
future `routes/livingWorkspaceGovernedDrafts.js`; mount it through the existing
route/auth stack. No Command Deck, Max, or browser storage owns these rows.

`packages/living-workspace/GovernedDraftContract.js` remains the shape,
canonical digest, revision, receipt, and readiness validator. CRM `prospects`
and `utils/governedContactEligibility.js` / `utils/canonicalEmailEligibility.js`
own recipient evidence. `packages/max/workspace/MissionBoundCrmResolver.js`
illustrates tenant-scoped, read-only CRM inspection, but its mission-key lookup
must not be reused to guess a freeform recipient: use an explicit CRM prospect
ID. `services/acquisitionMission.js`, Paige/Emmett contributions,
`packages/acquisition-mission/ExecutionApproval.js`,
`packages/max/workspace/AmoOperatorApproval.js`, and
`packages/acquisition-mission/OutboundExecution.js` retain all mission and send
authority. `public/command-deck/command-deck.js` is a presentation consumer.

Evidence for schema choices: migration `2026-09-29-ao-followup-001.sql` uses
tenant/account keys and `clients`/`users` references; migration
`2026-09-10-ak-prospect-operationalization.sql` establishes
`prospects(client_id,id)` uniqueness. `acquisition_missions.tenant_id` is TEXT,
while `prospects.client_id` and `clients.id` are integer. The accepted 004A
contract exposes IDs as strings. The service must stringify authenticated
integer user/tenant IDs on return and validate an optional canonical mission
reference against a same-tenant AMO row; it cannot assume a foreign key to
`acquisition_missions` would enforce tenant scope. `MissionBoundCrmResolver`
does not produce a standalone production Contact Intelligence record.

## Proposed additive PostgreSQL model

These definitions specify a **future reviewed migration**, not a file to run.
The names reserve one domain. All IDs are server-generated or derived by the
004A contract; clients cannot allocate them. `tenant_id` is the authenticated
client ID, serialized to `tenantId` as a decimal string. `origin_actor_id`,
`author_actor_id`, and `reviewer_actor_id` are authenticated `users.id` values,
serialized to the contract's string actor IDs. This is a production mapping of
004A's opaque actor fields, not a contract change.

| Table | Columns and types | Keys, constraints, indexes |
| --- | --- | --- |
| `living_workspace_email_drafts` | `tenant_id INTEGER NOT NULL`, `id TEXT NOT NULL`, `origin_actor_id INTEGER NOT NULL`, `mission_ref TEXT NULL`, `recipient_ref UUID NULL`, `current_revision_id CHAR(64) NULL`, `created_at TIMESTAMPTZ NOT NULL`, `updated_at TIMESTAMPTZ NOT NULL`, `provenance JSONB NOT NULL`, `create_request_key TEXT NOT NULL`, `create_request_digest CHAR(64) NOT NULL` | PK `(tenant_id,id)`; FKs tenant→`clients(id)`, actor→`users(id)`; UNIQUE `(tenant_id,origin_actor_id,create_request_key)`; CHECK timestamp order and ID/digest lengths; FK `(tenant_id,id,current_revision_id)`→revision `(tenant_id,artifact_id,id)` DEFERRABLE (null pointer allowed); index `(tenant_id,updated_at DESC,id)` and `(tenant_id,origin_actor_id,updated_at DESC)`. |
| `living_workspace_email_revisions` | `tenant_id INTEGER NOT NULL`, `artifact_id TEXT NOT NULL`, `id CHAR(64) NOT NULL`, `revision_number INTEGER NOT NULL`, `previous_revision_id CHAR(64) NULL`, `content JSONB NOT NULL`, `content_digest CHAR(64) NOT NULL`, `recipient_evidence JSONB NOT NULL`, `author_actor_id INTEGER NOT NULL`, `created_at TIMESTAMPTZ NOT NULL`, `provenance JSONB NOT NULL`, `mutation_key TEXT NOT NULL`, `mutation_digest CHAR(64) NOT NULL` | PK `(tenant_id,artifact_id,id)`; FK `(tenant_id,artifact_id)`→draft RESTRICT; FK author→`users(id)`; UNIQUE `(tenant_id,artifact_id,revision_number)` and `(tenant_id,artifact_id,mutation_key)`; self FK `(tenant_id,artifact_id,previous_revision_id)`→revision; CHECK number ≥1 and `(number=1)=(previous_revision_id IS NULL)`; JSONB object checks; index `(tenant_id,artifact_id,revision_number DESC)`. |
| `living_workspace_email_content_reviews` | `tenant_id INTEGER NOT NULL`, `artifact_id TEXT NOT NULL`, `id CHAR(64) NOT NULL`, `revision_id CHAR(64) NOT NULL`, `content_digest CHAR(64) NOT NULL`, `recipient_ref UUID NOT NULL`, `recipient_evidence_version TEXT NOT NULL`, `recipient_evidence_digest CHAR(64) NOT NULL`, `reviewer_actor_id INTEGER NOT NULL`, `reviewer_role TEXT NOT NULL`, `decision TEXT NOT NULL DEFAULT 'approved'`, `reviewed_at TIMESTAMPTZ NOT NULL`, `authority_scope TEXT NOT NULL DEFAULT 'content_review_only'`, `send_authority BOOLEAN NOT NULL DEFAULT false`, `review_request_key TEXT NOT NULL` | PK `(tenant_id,artifact_id,id)`; FK `(tenant_id,artifact_id,revision_id)`→revision; FK reviewer→`users(id)`; UNIQUE `(tenant_id,artifact_id,revision_id)` and `(tenant_id,artifact_id,review_request_key)`; CHECK decision=`approved`, role∈{admin,manager}, scope=`content_review_only`, send_authority=false, digest lengths; index `(tenant_id,artifact_id,reviewed_at DESC)`. |
| `living_workspace_email_audit` | `id UUID PRIMARY KEY DEFAULT gen_random_uuid()`, `tenant_id INTEGER NOT NULL`, `artifact_id TEXT NOT NULL`, `revision_id CHAR(64) NULL`, `content_digest CHAR(64) NULL`, `recipient_ref UUID NULL`, `recipient_evidence_version TEXT NULL`, `recipient_evidence_digest CHAR(64) NULL`, `actor_id INTEGER NOT NULL`, `event TEXT NOT NULL`, `decision TEXT NULL`, `receipt_id CHAR(64) NULL`, `request_key TEXT NULL`, `reason_code TEXT NULL`, `at TIMESTAMPTZ NOT NULL DEFAULT now()` | FK `(tenant_id,artifact_id)`→draft; FK actor→`users(id)`; CHECK event in creation/revision/evidence_refresh/review_approved/review_refused; index `(tenant_id,artifact_id,at DESC,id)` and `(tenant_id,event,at DESC)`. No subject, body, address, or free-text error in audit. |

Create the artifact and revision tables first, then add the deferred current-pointer
FK after both exist. Use `ON DELETE RESTRICT`, never cascade history. Revisions,
receipts, and audit rows reject UPDATE and DELETE through a small `BEFORE` trigger
and revoke those privileges from the application role. The application role has
no DELETE on drafts. Artifact UPDATE is limited by the service to
`current_revision_id`, `recipient_ref`, and `updated_at`; the origin and tenant
never change. Exact 004A shape/digest validation occurs in the service before
insert and after hydration; SQL CHECKs are defense in depth, not a replacement.

`mission_ref` is deliberately not an AMO FK: the AMO table has a globally
keyed text ID and text tenant, and an unscoped FK would permit a foreign-tenant
reference. Resolve same-tenant AMO identity read-only at assignment time and
again before presentation; missing/deleted mission becomes an unavailable
relationship, not a reason to delete the draft. `recipient_ref` and historical
revision evidence are deliberately not CRM FKs: a CRM row may later be removed
or corrected, while immutable review history must remain explainable. The
service verifies `(prospects.client_id,prospects.id)` under the same transaction
before any verified evidence or review. A missing row blocks readiness.

No browser data, `ao_followup_drafts`, AMO contributions, or approval rows are
backfilled. The new tables do not duplicate CRM identity or delivery state.

## Transaction, idempotency, and recovery protocol

Use one injected PostgreSQL client per operation, `BEGIN ISOLATION LEVEL READ
COMMITTED`, bounded statement/lock timeouts, and parameterized SQL. Acquire an
artifact row `FOR UPDATE` before any draft mutation. Where a CRM recipient is
needed, read the exact `(client_id,id)` prospect plus same-tenant company row
with `FOR SHARE` on the same client **after** locking the draft. All draft
writers take locks in that order. No provider, Max, AMO, or outbound function is
called inside the transaction. Commit the artifact/revision/receipt and its
successful audit event atomically; any validation or SQL failure rolls back.

**Create:** authenticate tenant/actor; allocate artifact ID and server timestamp;
validate 004A artifact; insert with null current pointer and request key/digest;
audit, commit. The first revision is a separate operation, so an empty draft is
valid. Same actor/tenant/key and identical request digest returns the existing
artifact; a changed payload with the key returns `idempotency_conflict`.

**Append:** lock artifact; require `expectedRevisionId` equals the stored
pointer (including explicit null for revision 1). Check `(tenant,artifact,
mutationKey)` before generating a timestamp: an identical retry returns its
already committed revision, while a changed request returns conflict. Load the
prior revision and validate its hash. Resolve current CRM evidence or an
explicit missing/unverified snapshot, call `appendDraftRevision`, insert its
immutable row, then update artifact pointer with `WHERE current_revision_id IS
NOT DISTINCT FROM $expected`; require exactly one updated row. Insert audit and
commit. Unique `(tenant,artifact,revision_number)` and `(tenant,artifact,
mutation_key)` close races even if a lock path is accidentally bypassed.
`409 stale_revision` reveals only the current revision ID to an authorized
caller; no partial revision or pointer update persists.

**Evidence refresh:** same append transaction and expected-pointer check.
Read current CRM evidence; if the evidence digest is unchanged, return
`unchanged` without a revision or audit of a false change. Otherwise append a
new revision with identical content, changed evidence, `max_assisted` only if
an existing authorized Max service explicitly initiated it (ordinary UI
refresh uses `operator_authored`). Old receipts remain historical and cease
to apply. CRM unavailable returns `503 crm_evidence_unavailable`; never convert
an outage into a verified or eligible snapshot.

**Review:** this is a distinct authenticated **human control**, never a Max
question. Lock artifact; require exact current revision ID, content digest,
recipient ID, and evidence version/digest submitted from the displayed review.
Load and validate current revision. Read and lock current CRM evidence; derive
readiness with 004A; require `ready_for_content_review`; construct the receipt
with `createContentReviewReceipt` using server-created reviewer scope and time;
insert receipt and audit, then commit. Unique `(tenant,artifact,revision_id)`
refuses a second approval even with a new key; retry returns `409
duplicate_review` with existing receipt ID only to an authorized reader.
Changed evidence or pointer returns `409 stale_review` with no receipt.
`review_request_key` detects same-key changed requests; it never turns a
duplicate review into a second success. There is no send, mission transition,
or AMO approval write in this transaction.

Any post-commit response loss is recovered by idempotency-key lookup; do not
replay writes blindly. A refused review may be logged in a separate bounded
audit transaction **only after** artifact tenancy and actor authority are
established, without changing artifact/revision/receipt rows. Do not audit an
unknown foreign artifact into a tenant's draft ledger. Uncertain commit
outcomes require read-back by key before retry. SQLSTATE uniqueness conflicts
map to the same stable domain errors, not raw database diagnostics.

## Actor authorization and CRM evidence

The future route must use existing authentication/session middleware and
`assertAuthorizedClientSwitch` plus the active tenant coordinator. Use
`req.authenticatedUser` or its existing trusted session fallback, reject
inactive users and active impersonation, and revalidate the active tenant from
`clients` exactly as `resolveProjectionTenant` does. Never use a request body
actor, role, tenant override, review `authorized` flag, or CRM `source` label
as authority. Route-level CSRF protection is required for every write.

Proposed minimum role matrix: admin/manager may list, read, create, append,
refresh, and review in an authorized tenant; viewer may read/list authorized
drafts only; client has no draft access. This does not grant a new permission
to existing production endpoints. A future owner must review the matrix
against product access policy before activation. Originating actor is recorded
but is not a tenant switch grant. A draft lookup always filters by both tenant
and artifact ID. `401 unauthenticated`, `403 forbidden`, and `404 unavailable`
are bounded; cross-tenant and unknown IDs share the same `404` response after
authentication. No record mutation follows denial.

Recipient selection accepts only an explicit canonical CRM prospect UUID;
never a name, company key, email string, browser fixture, inferred address, or
provider lookup. Query `prospects` by `client_id` and ID, join `companies` by
the same tenant, exclude synthetic contacts, and inspect `email`,
`email_verified`, `email_status`, `do_not_contact`,
`enrichment_provenance`, `acquisition_metadata`, company domain, and existing
review-required flags. Call the existing `governedContactReason` and canonical
email ineligibility checks with the tenant policy. `verified` requires the
existing verified status; `eligible` additionally requires no governed/DNC
reason. This is **content-review readiness**, never deliverability or send
authorization. The service does not write CRM or call enrichment providers.

`evidenceVersion` is a full SHA-256 of domain-labeled canonical JSON over the
normalized CRM evidence inputs, same-tenant company binding, and effective
eligibility policy identifier/results. It is not a client token or a timestamp
alone. Persist the 004A evidence snapshot in the revision; use its version and
digest in the review receipt. The 004A module currently keeps its recipient
digest helper private; the future service must compute the documented
`living_workspace_recipient_evidence.v1` hash exactly or expose that helper
without changing its semantics. Recompute under the review transaction. A changed
email, verification, DNC, provenance, contact classification, company binding,
review flag, or policy result changes the version and blocks prior review.
If CRM is absent, preserve `missing` or `unverified` only when that is the
observed canonical state; if the CRM query fails, return unavailable and do
not assert absence. On read, unavailable current evidence yields
`missing_information` with an explicit source-unavailable blocker.

## Internal service and future API contract

The service accepts a trusted `{tenantId, actorId, role, sessionGeneration}`
constructed by auth middleware, never by JSON input. All writes require a
client idempotency key (bounded opaque string), CSRF, a verified active tenant,
and a role from the matrix above. HTTP names below are **proposed paths**, not
registered endpoints. Responses return contract objects and bounded status,
never raw SQL or CRM rows. No operation may send or call an external provider.

| Operation; proposed method/path | Input beyond trusted context | Read/write, response, failure, audit |
| --- | --- | --- |
| `createDraft`; `POST /api/v1/living-workspace/email-drafts` | `missionRef?`, provenance kind/sourceRef, `idempotencyKey`; no client artifact ID or actor | W artifact + audit; 201 artifact, replay 200 same artifact. 400 malformed, 401/403/404 scope, 409 key conflict, 503 storage. |
| `getDraft`; `GET /.../:id` | Artifact ID | R tenant-filtered artifact, current revision, readiness and source availability; 200 or 401/403/404/503. No audit required. |
| `listDrafts`; `GET /...` | Bounded cursor/limit, optional canonical mission/recipient filter; never email free-text search | R tenant-filtered IDs and summaries only; 200 or 400/401/403/503. No audit. |
| `appendRevision`; `POST /.../:id/revisions` | `expectedRevisionId` (null for first), `content`, explicit `recipientRef?`, provenance, `idempotencyKey` | W revision, pointer, audit; 201 revision/current artifact; replay 200. 400 malformed, 403/404 scope, 409 stale/key conflict, 503 CRM/storage. |
| `refreshRecipientEvidence`; `POST /.../:id/recipient-evidence/refresh` | `expectedRevisionId`, `idempotencyKey`; no supplied evidence or address | R CRM, W revision/pointer/audit only if evidence changed; 200 unchanged or 201 new revision; 403/404/409/503. |
| `getReadiness`; `GET /.../:id/readiness` | Artifact ID | R current revision, live CRM evidence, matching receipt; 200 `{state,blockers,revisionId,evidenceVersion}` or 401/403/404/503. Never persist readiness. |
| `submitContentReview`; `POST /.../:id/content-reviews` | Exact `expectedRevisionId`, `expectedContentDigest`, `expectedRecipientRef`, `expectedEvidenceVersion`, `expectedEvidenceDigest`, `decision: approved`, `idempotencyKey`; action comes only from human review control | W receipt + audit, 201 receipt; 400 malformed, 401/403/404 authority, 409 stale/duplicate/key conflict, 503 CRM/storage. No conversational route. |
| `listRevisions`; `GET /.../:id/revisions` | Bounded cursor/limit | R append-only history scoped to tenant/artifact; 200 or 401/403/404/503. No audit. |
| `listContentReviews`; `GET /.../:id/content-reviews` | Bounded cursor/limit | R receipts scoped to tenant/artifact; 200 or 401/403/404/503. No audit. |

Use existing route grouping under `routes/`, injected `db` facade style, and
`db.js` only at the future service edge. Read endpoints must have no startup
DDL. Do not add a second tenant coordinator or browser authority store.

## Audit, retention, and execution proof

Successful create, append, evidence refresh, and review write typed audit rows
in the same transaction. The review audit includes tenant, actor, artifact,
revision, content digest, recipient reference, evidence version/digest,
decision, receipt ID, and timestamp. Refusal events include a bounded reason
after authorization; they must never contain body text or a recipient address.
The accepted 004A receipt contract supports an `approved` decision only;
refusal is an audit event and does not create a review receipt.
The audit table complements `agent_log` and AMO's separate mission execution
audit; neither is used as a draft approval store.

There is no automatic retention expiry or cascade deletion. History remains
available for review while the domain is enabled. The repository has multiple
domain-specific retention conventions, so a later privacy/retention decision
must set a legally appropriate purge or redaction policy before production
activation. Routine deletion is unavailable; a separately approved privacy
procedure would need to preserve non-PII audit identity or document lawful
removal. Disabling the feature leaves rows inert and readable by operators.

Receipt kind `living_workspace_content_review.v1` lacks AMO's operator
contribution type, `decisionKind: execution_approval`, READY stage, prepared
artifact revision, Paige/Emmett contribution IDs, and prepared-content digest.
`ExecutionApproval.findValidExecutionApproval` and
`OutboundExecution.buildExecutionBundle` therefore reject it. Never adapt it
into an AMO contribution. Future handoff requires a separately authorized
mission, Paige/Emmett preparation, exact READY review, AMO human approval,
current CRM/DNC checks, idempotency, governed outbound hold, and kill switch.

## Migration, rollback, and safe disable plan

Prepare a reviewed additive `migrations/<dated>-living-workspace-governed-drafts.sql`
and companion `.rollback.sql` **in the implementation milestone**, using the
repository's `BEGIN; ... COMMIT;` and advisory migration lock convention.
Preflight must inspect live `clients`, `users`, `prospects`, AMO table shape,
extensions for `gen_random_uuid`, required uniqueness, migration order, and
application role privileges. Create four empty tables and indexes; install
append-only triggers and pointer FK after both base tables exist. Do not alter
CRM, AMO, outbound, or existing approval tables. Do not seed browser fixtures,
convert prototype `localStorage`, migrate AO follow-up drafts, or convert AMO
execution approvals. Verify constraints, role grants, and a complete rollback
transaction in an isolated PostgreSQL clone before release review.

Deployment remains separately gated and default-off. On failure, disable the
unmounted route/feature flag; leave rows and audit intact. Rollback DDL may
drop these four tables in reverse FK order **only when all are empty and no
receipts exist**; otherwise use a forward fix after backup and review. A
transaction timeout or crash rolls back uncommitted draft/receipt/audit work.
Read-back by idempotency key resolves uncertain commits without duplicate
creation. No migration or rollback is executed by this design milestone.

## Acceptance matrix and ordered implementation

| Required proof | Isolated test and expected result | PostgreSQL? |
| --- | --- | --- |
| Tenant/role, human identity, cross-tenant mission/CRM | Auth route and service tests reject inactive, impersonated, viewer writes, client reads, foreign tenant and foreign references; no row changes or leaked titles | Yes for FK/transaction proof; pure auth unit tests first |
| Pre-mission and missing/unverified recipients | Create without mission/contact; derive explicit missing blocker and refuse review | Yes for durable history; 004A pure tests already pass |
| Canonical CRM, DNC, outage | Tenant-scoped CRM reads, governed eligibility, provenance, DNC/review flag; failed query gives unavailable, no provider calls | Yes |
| Content and digest | Round-trip exact operator text, ordered blocks, deterministic full digests through JSONB key reordering and restart | Yes; pure digest unit first |
| Concurrent revision updates | Two clients race on same expected pointer; one commits, other 409; sequence and pointer coherent | Yes, two connections |
| Duplicate/replayed revision and review | Matching create/revision key returns prior; changed key payload conflicts; duplicate review is 409; lost response read-back works | Yes |
| Evidence drift and stale review | CRM email, DNC, provenance, company, or policy change alters version; old review inapplicable; concurrent CRM update vs review serializes on row lock | Yes |
| Audit and rollback | Success writes receipt and audit atomically; failed SQL/timeout leaves neither; refusal audit has no PII | Yes |
| Immutable rows and cross-tenant SQL access | UPDATE/DELETE revision/receipt/audit denied; all queries tenant-filter; FK/pointer checks fail closed | Yes |
| No conversational/provider/AMO authority | Max text cannot call review service; no external lookup; receipt cannot satisfy `findValidExecutionApproval` or `buildExecutionBundle`; no route imports into AMO | No for pure/route contract; rerun AMO/outbound regression suites |
| Existing presentation and reliability | Projection, one-canvas browser, tenant, CRM, Max navigation, AMO, outbound tests retain prior baseline counts; P0 gates unchanged | Mixed, use existing lanes |

1. **Repository-only contract review:** keep 004A unchanged; agree on the
   auth matrix, CRM evidence fields/version, bounded errors, retention decision,
   and exact migration. A design PR is independently reviewable before P0.
2. **Isolated persistence implementation:** future migration/rollback,
   `services/livingWorkspaceGovernedDraftService.js`, a read-only CRM evidence
   adapter under `services/`, and PostgreSQL concurrency/audit tests. No routes
   need activation. This is repository work but migration application is gated.
3. **Isolated HTTP and presentation work:** future
   `routes/livingWorkspaceGovernedDrafts.js`, route tests, and read-only Command
   Deck projection/presentation. Keep the feature flag off; no Max or AMO
   execution wiring. Existing auth and tenant coordinator remain sole owners.
4. **P0-gated release:** separately verify all established reliability gates,
   migration preflight/rollback, human review authorization, CRM/DNC and
   evidence drift, audit, outbound hold/kill switch, and baseline regressions.
   Only then consider migration application, release merge, deployment, or
   route activation. A later AMO handoff, if requested, is a separate milestone.

**Readiness verdict:** the owner and design are specified, but no durable
service or production capability exists. This document grants no production
readiness, P0 clearance, approval authority, or sending authority.
