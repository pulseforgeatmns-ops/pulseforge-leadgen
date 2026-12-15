# Governed draft runtime database authority decision (004L)

**Status: blocked for live service activation.** This is an isolated
reconciliation and trust-boundary specification. No authority migration,
runtime mount, HTTP endpoint, production grant, or execution path is enabled.
The 004G admin/tenant-bound manager policy and no-automatic-deletion rule
remain in force. Content review remains separate from AMO execution approval.

## Verified revisions and reconciliation

004K source: `3bcbe752df7f77b5946c646ffb8bbc772d6d87ca`.
Release HEAD: `5af8ae8588dca35215c02a6efb41b8311b77de39`.
004L's isolated branch begins at the release HEAD and merges 004K without a
content conflict. Relative to 004J's release parent `15cc347d`, the newer
release adds 40 Scout, outbound-suppression, CI, and migration files. There is
no changed-path overlap with 004K or the Living Workspace candidate.

The release changes add Scout candidate maturity and governed execution
receipt migrations, pre-contact quarantine and suppression checks, and
optional injected database parameters for the email-verification and Scout
schema helpers. They do not change the canonical governed draft contract,
tenant coordinator, Command Deck route, Max navigation adapter, AMO execution
approval, or the governed draft service's CRM reader. The latter still reads
tenant-scoped `prospects` and `companies` with DNC and eligibility checks.
The independent outbound hold is stronger; draft content remains unconnected
to it. File-level reconciliation and focused tests do not prove a full
historical migration replay or production interaction with the new Scout
tables.

## Current trust boundary

`services/livingWorkspaceGovernedDraftService.js` obtains an actor and active
tenant from `context.source=server_session`, checks the current `users` and
`clients` rows, and scopes ordinary SQL by tenant. `submitContentReview` also
requires `humanControl=true`, an exact revision/content/recipient/evidence
binding, and writes its receipt and audit inside a transaction. Those checks
work when callers use the service through trusted server code. They are not
database authorization for a holder of ordinary runtime DB credentials.

The 004K disposable role test establishes a separate migration owner and a
runtime role with no schema `CREATE`, no migration-owner membership, and no
historical `UPDATE` or `DELETE`. The current service nevertheless requires
table-wide `SELECT` on drafts/revisions/reviews/audit and `INSERT` on reviews
and audit. PostgreSQL grants apply to the role, not the authenticated web
operator. Possession of the runtime credential alone can therefore satisfy
those grant checks independently of the service's tenant and human-event
guards. The 004C receipt constraints bind digests and `sendAuthority=false`;
they do not establish that a human action occurred. No live draft service is
mounted, so this is a release blocker rather than an activated route.

| Operation | Existing service control | Database-only control with 004K grants |
| --- | --- | --- |
| Same-tenant read/write | Session tenant and fresh actor/tenant rows | No independent tenant identity |
| Cross-tenant read | Tenant predicate and bounded `unavailable` | Broad table `SELECT`; not denied by grants |
| Revision/receipt/audit UPDATE or DELETE | Not exposed | Denied to separated runtime role; triggers remain enabled |
| Review INSERT | Exact current review, authenticated human event, atomic audit | Runtime has `INSERT`; human event is not independently proven |
| Draft pointer/recipient UPDATE | Revision CAS inside service transaction | Column grant alone does not prove CAS or recipient source |
| Trigger or schema modification | No service operation | Denied to separated runtime role, allowed to migration owner |
| AMO send authority | No draft-to-AMO adapter | Receipt constraint fixes `send_authority=false` |

## Rejected enforcement shortcuts

1. **RLS using `current_setting('app.tenant_id')`:** the same runtime role can
   set that variable. It is useful as a defense against mistakes but cannot
   authenticate the operator against a stolen runtime credential.
2. **Security-definer function accepting tenant, actor or human-event flags:**
   the runtime role can supply those arguments. Row/digest validation inside
   the function would improve consistency, but cannot prove the claims.
3. **Granting a review role to the runtime role:** `SET ROLE` would allow the
   ordinary credential to acquire review authority.
4. **Treating application session IDs or conversational approval as proof:**
   no existing database-owned, one-use authorization issuer for draft review
   has been identified. A caller-supplied identifier alone is insufficient.

## Minimum future boundary before activation

An independently controlled issuer must bind the authenticated actor, active
tenant, specific operation, artifact/revision/content and recipient evidence,
the human control event for review, expiry, and replay identity. Ordinary
runtime DB credentials must be unable to mint or alter that proof. The
database must validate it before access or review insertion, with no fallback
to runtime-set session variables or unsigned parameters. The issuer owner,
credential custody, rotation, failure mode, revocation, and audit retention
are unresolved decisions. Until they are approved, selecting RLS, controlled
functions, or a mixed approach would be premature.

The future reviewed change should use a **successor** to
`migrations/2026-12-14-living-workspace-governed-drafts.sql`, never edit applied
history. It must separate non-DDL runtime and schema owner credentials,
remove direct broad access as appropriate, default deny when proof is absent
or stale, and preserve immutable triggers and ordinary service semantics.
`services/livingWorkspaceGovernedDraftService.js` must consume the approved
boundary for all eight operations and remove any direct-SQL fallback.
`utils/tenantAuthorization.js` and existing session middleware remain the
operator identity source; they must bind only verified issuer claims.
`test/livingWorkspaceGovernedDraftPg18Privileges.test.js`, the 004C/004D
PostgreSQL tests, and tenant/CRM/AMO/outbound suites must verify positive
operations, wrong tenant, missing/forged/stale actor, no direct review INSERT,
concurrent review/revision, audit completeness, safe disable, and recovery.
No new CRM, Max, AMO, or outbound authority is required.

## Verification and release state

On the reconciled branch, the focused PostgreSQL 18 Living Workspace/browser,
tenant, CRM, Max navigation, AMO approval, and outbound-governance run passed
132/132. The 004K privilege/recovery test passed 5/5 within it. Global smoke,
application CI and tenant suites passed 10/10, 72/72 and 35/35. Release-added
Scout candidate tests passed 26 with five skipped and no failures. AMO remains
498 passed/46 failed on both the reconciled branch and current release, with
identical failing names. SPEC-071 remains 5 passed/7 failed on both. The PG18
harness passed 22/22 when run alone on the reconciled branch; the release
baseline retained its three cleanup failures (19/22). A simultaneous harness
run produced one candidate lock-file interference failure, which did not
reproduce in isolation and is not evidence of a new regression.
The reconciled candidate's Max suite passed 3,246 with zero failures and one
todo; the anchor outbound lane passed 879/879 on disposable PostgreSQL 18.

The hosted full-platform workflow does not run on this isolated branch.
Current release integration, production role separation, full historical
migration replay, issuer ownership, and all P0 release gates remain open.
Repository reconciliation is reviewable; **database authorization and
production activation remain NO-GO**.
