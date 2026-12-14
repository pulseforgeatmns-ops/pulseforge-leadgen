# Governed draft retention and lawful erasure design (004H)

**Status:** implementation specification only, based on 004G
`2ae63c824095a71a1dc7d77c0460d5edff4de4ba`. No erasure path, schema
change, purge, tenant-closure handler, or production activation is authorized
by this document. The approved interim policy remains **no automatic expiry or
deletion**. Admin and tenant-bound manager draft access, explicit human content
review, and viewer/client denial remain as enforced by 004G.

## 1. Current ownership and data locations

Canonical CRM owns `prospects`, `companies`, contact eligibility, and current
recipient evidence. This domain owns only its snapshots and decisions; a draft
erasure must never mutate CRM. AMO owns prepared mission outreach and execution
approval. A draft review receipt has `authorityScope: content_review_only` and
`sendAuthority: false` and cannot become an AMO contribution.

| Location | Stored information that may identify a person or expose sensitive content | Current controls |
| --- | --- | --- |
| `living_workspace_email_drafts` | Tenant and origin-actor IDs, optional mission and recipient UUIDs, provenance/source reference, request key/digest, current revision pointer | Tenant PK; actor/tenant FKs; no routine delete; `updated_at` is not an abandonment decision |
| `living_workspace_email_revisions` | Entire operator-authored subject, greeting, ordered body, signature; recipient snapshot including address and verification/eligibility; author ID, provenance, request key; historical digests | Tenant/artifact FK, immutable UPDATE/DELETE trigger, predecessor chain, CAS at draft pointer |
| `living_workspace_email_content_reviews` | Reviewer ID/role, recipient UUID, evidence version/digest, exact content/revision digests, decision time and request key | Tenant/revision FK, immutable trigger, one approved review per revision, no send authority |
| `living_workspace_email_audit` | Actor ID, recipient UUID, revision/content/evidence digests, request key, reason, receipt ID and time; no body or address by design | Tenant/artifact FK, immutable trigger; refusal events also persist |
| Browser and Max/Command Deck | No authoritative governed-draft store or live service consumer in 004G | Existing presentation/Max boundaries must stay separate |

Treat free text, addresses, actor and recipient IDs, source references, request
keys, and digests as potentially personal or linkable. A hash is not proof of
anonymity. `contentDigest`, revision ID, and receipt ID bind the **original**
reviewed material; changing the material does not change their historical
meaning. Review CRM and any authorized export/backup copies separately.

`GovernedDraftContract.validRevision` recomputes the content digest and
revision identity. `deriveDraftReadiness` and `receiptApplies` rely on a valid
current revision and evidence. Replacing stored text or evidence in place
without a privacy state would make existing reads fail validation. It must
never be presented as an ordinary immutable revision.

## 2. Retention and disposition matrix

Durations are **unresolved** for every row. No source in the inspected
repository establishes a domain-wide lawful period. The 90-day Max shadow
metadata rule does not apply to operator-authored email. Until a final policy
is approved, retain all rows and run no purge. A verified legal hold freezes
disposition regardless of age; if hold status is unavailable, fail closed.

| Category / owner | Trigger for a future policy | Personal data and evidence to preserve | Eligible disposition after legal review | Recovery boundary |
| --- | --- | --- | --- | --- |
| Active draft / Living Workspace | Explicit closure, not creation or inactivity alone | Actor, tenant, mission/recipient refs, provenance, current pointer | No routine erasure while active; an authorized subject request first quarantines it | Reopen only after explicit reauthorization and integrity check |
| Abandoned draft / Living Workspace | Explicit abandonment decision, not inferred idle time | Same metadata and any linked history | Redact or erase only after obligations, hold, and duration are decided | Retain the case decision and prevent accidental reactivation |
| Superseded revision / Living Workspace | Supersession timestamp | Original digest/identity and review context if lawfully required; full content may contain PII | Authorized redaction or full artifact erasure; never silently rewrite digest | Redacted chain is historical only, never a predecessor for new ordinary writes |
| Current revision / Living Workspace | Explicit draft closure or approved subject request | Exact current content and evidence while review remains applicable | Quarantine first; redaction makes readiness unavailable and revokes review applicability | New drafting, if allowed, starts a new artifact after review |
| Review receipt / Living Workspace | Human decision timestamp | Minimum lawful decision identity, exact historical binding and outcome | Retain only to the approved extent; scrub linkable recipient/reviewer fields or erase when law permits | A retained receipt is historical, never applicable to a quarantined/redacted artifact |
| Audit / Living Workspace | Event timestamp | Minimum lawful action, decision and disposition proof | Preserve non-PII identity where authorized; redact linkable fields or erase only under an approved exception | Separate privacy-outcome evidence must survive any artifact deletion if lawful |
| Recipient snapshot / Living Workspace | Revision timestamp | Address, CRM UUID, evidence source/version and eligibility outcome | Redact with its revision or erase with the artifact; never alter canonical CRM from here | Reuse requires a fresh CRM read and a new artifact/revision |
| Tenant-closure record / existing tenant owner | Verified closure decision | Tenant identity, actor and closure authority; legal holds/export status | Governed by the tenant owner, not a draft-domain cascade | Reactivation cannot restore disposed draft content or approvals |

The final policy must specify durations, trigger definitions, lawful basis,
hold owner, backup/export treatment, and whether a minimal pseudonymous
erasure receipt may remain after a full subject erasure. No deletion schedule
can be derived from this matrix alone.

## 3. Decision and execution protocol for a future implementation

Use the existing authenticated session tenant and fresh `users`/`clients`
checks. An admin or tenant-bound manager may **submit a case for review** only
if a separate operator policy grants that privacy authority; 004G draft-write
permission does not itself confer erasure authority. A designated human
privacy decision-maker must verify the requester, subject/tenant scope,
applicable legal basis, retention obligations, and hold status. A free-form
Max or Command Deck statement is never such a decision. Deny unknown or
cross-tenant references with the same bounded response and no mutation.

1. Resolve the exact tenant, artifact IDs, linked revisions, receipts, audit,
   and optional CRM prospect UUID. Inventory backups/exports and external
   copies. Do not scan another tenant or infer a recipient from an address.
2. Check the authoritative legal-hold source and required retention. If the
   source or legal decision is unavailable, leave records intact and mark the
   case blocked. A hold suspends both redaction and full erasure.
3. Record a reviewed, idempotent decision for **content redaction** or **full
   draft-domain erasure**, with exact target set, legal basis, reviewer,
   authorization time, and a bounded reason. Do not log body or address.
4. Quarantine each target before disposition: normal service reads/writes,
   readiness and review must fail closed or return a bounded unavailable
   state. Use the same tenant/artifact row lock and compare-and-swap boundary
   as revision append; a concurrent append/review must lose or complete
   before revalidation, never proceed across quarantine.
5. In the disposition transaction, recheck tenant, hold, exact target and
   authorization versions under locks. Write the privacy outcome in the same
   transaction as the authorized mutation. A crash before commit changes
   neither; a crash after commit is resolved by the idempotency key and
   outcome receipt. A pending decision without outcome is recoverable only
   after fresh hold/authority checks.
6. Verify the resulting state with tenant-scoped reads, trigger status,
   integrity checks, and a negative readiness/review test. An independent
   reviewer reconciles the outcome and backup/export obligations. Safe
   disable leaves the domain unmounted and all untouched rows intact.

Do not use ordinary `appendRevision`, `refreshRecipientEvidence`, or
`submitContentReview` to erase. Do not disable triggers or set a session flag
from the application role. PostgreSQL table owners can disable triggers, and
004C creates its tables under the applying role. If that role also serves the
runtime, the triggers are not a privilege boundary against its credentials.
That is an operational limitation, not an approved erasure path. Before
activation, a reviewed ownership/privilege separation must ensure the runtime
role cannot issue DDL or invoke the exceptional
maintenance operation. A separate, tightly granted maintenance principal or
procedure may perform only an exact, preauthorized tenant/artifact operation.
Its SQL, lock footprint, backup behavior, and audit must be reviewed and
tested independently. Any trigger exception must be unreachable from normal
service connections. Never rely on a caller-settable PostgreSQL setting as
sole proof of authority.

### Content redaction

Future additive schema must mark the artifact and affected revisions with a
privacy disposition independent of operational lifecycle. The maintenance
operation may replace content and/or recipient snapshot with an explicit
redacted representation under the exceptional privilege. Keep the original
revision ID and digest **only as labeled historical commitments**, not as a
hash of the redacted fields. Do not recompute or issue a new review receipt.
The normal `validRevision` path must not parse a redacted row as an active
revision; a separate tombstone reader returns only bounded non-sensitive
metadata. Normal create/append/review/readiness must reject the disposed
artifact. If lawful retention permits a receipt, it remains historical but
`receiptApplies` must return false because the artifact is quarantined or
redacted. If recipient or reviewer identity must be erased, the maintenance
operation must also scrub or remove those fields in receipts and audit under
an approved rule; current NOT NULL/FK and immutable constraints cannot do so.

### Full draft-domain erasure

Only where the reviewed legal decision permits destruction of all linked
draft evidence, remove the complete tenant/artifact graph under one
transaction: clear the current-revision pointer, then remove audit, reviews,
revisions, and finally the draft row in FK-safe order. The draft remains
quarantined throughout. A separately retained privacy outcome, when lawful,
must commit atomically with this deletion. The operation is scoped to one
exact tenant/artifact set and must recheck holds before mutation. The 004C
schema does not support this through normal SQL. A minimal, separately
governed privacy-decision/outcome record must survive
outside the artifact FK graph **only if its residual fields have a lawful
retention basis**. Otherwise the legal decision must specify the alternate
proof and its own erasure treatment. Do not retain supposedly anonymous
digests or actor IDs by assumption. Full erasure cannot coexist with a hold
or a mandatory obligation to retain exact content; report that conflict for
human resolution rather than partially deleting records. Full erasure of a
draft does not erase canonical CRM or AMO records.

## 4. Integrity, tenant closure, and recovery

Privacy disposition is a terminal barrier for the affected artifact. It
cannot make a prior review current again, and restoring a database backup
must reapply the latest privacy outcomes before serving draft reads. A
restored raw row whose privacy decision is newer is quarantined. Keep an
idempotent outcome index outside the deleted artifact graph, with enough
lawfully retained information to reconcile restore and retries; encrypt or
minimize fields according to the approved policy. Backups and exports need
their own expiry, access and re-erasure procedure. No archived copy may be
silently promoted to current content.

Tenant closure first revokes session access and makes the existing tenant
inactive/non-switchable, then freezes draft writes. The tenant owner decides
closure, authorized export, legal-hold status, retention and final
disposition; the draft domain supplies an inventory and executes only a
separately authorized case. No tenant-delete handler was found in the
inspected repository, so there is no automatic cascade to reuse. Reopening a
tenant restores access only to retained, non-disposed artifacts after fresh
authorization; it never recreates erased content or approvals. Client/actor
FK restrictions currently also prevent deleting referenced users/clients;
closure planning must account for those dependencies.

## 5. Minimum future changes and gates

| Boundary | Required future change | Gate |
| --- | --- | --- |
| `services/livingWorkspaceGovernedDraftService.js` | Deny disposed artifacts before any read, append, readiness, evidence refresh or review; expose a bounded tombstone read only to an authorized privacy workflow | 004G role/tenant contract and no AMO/send regression |
| `migrations/2026-12-14-living-workspace-governed-drafts.sql` successor, not an edit to applied history | Add privacy state/version, a minimal independent privacy decision/outcome journal, and reviewed exceptional disposition constraints; preserve ordinary append-only triggers | Legal basis, field minimization, one-time migration and PostgreSQL 18 rehearsal |
| Maintenance procedure and DB roles | Separate non-DDL runtime role from schema owner; exact-case privilege, atomic mutation and journal, idempotency/recovery, no generic trigger bypass | Security review, backup/restore proof, lock rehearsal, independent audit |
| Existing session/tenant authority | Bind privacy case to authenticated operator, active tenant, subject and hold source; tenant closure uses existing `clients.active`/`operator_switchable` authority | Named privacy decision-maker and tenant owner approval |
| Policy configuration | Explicit versions for periods, triggers, holds, legal basis, backup/export disposition; default remains no purge | Operator/legal approval; no arbitrary duration |
| Contract and presentation | Separate redacted tombstone from a valid revision; never advertise historical receipt as current; no new send/AMO authority | Contract and browser/Max review before any activation |

These are future changes, not part of 004H. Do not add a second CRM, tenant
coordinator, privacy engine, approval authority, or outbound path.

## 6. Acceptance tests for the future implementation

All tests use synthetic tenants and no providers. **PG** means an isolated
disposable PostgreSQL database with the then-current migration chain.

| # | Test and required result | PG |
| --- | --- | --- |
| 1 | Authorized, exact-case human decision can disposition only selected records | Yes |
| 2 | Unauthenticated, inactive, wrong-role, impersonated or forged actor is denied with zero writes | Yes |
| 3 | Foreign tenant artifact, recipient, review or audit is unavailable; no cross-tenant row changes | Yes |
| 4 | Active or unknown legal hold blocks mutation and records bounded refusal | Yes |
| 5 | Eligible content redaction replaces only approved PII and returns a tombstone | Yes |
| 6 | Eligible full erasure removes exactly the artifact graph and honors residual-evidence policy | Yes |
| 7 | Ordinary UPDATE/DELETE, direct app-role DDL and unapproved procedure calls remain blocked | Yes |
| 8 | Historical digest/ID stays labeled original and is never recomputed for redacted bytes | Yes |
| 9 | Any prior review becomes inapplicable; readiness cannot become approved or sendable | Yes |
| 10 | Decision, refusal and outcome evidence survive or are lawfully disposed as specified | Yes |
| 11 | Crash before commit, after commit, and retry recover by case key without double mutation | Yes |
| 12 | Concurrent append, review, CRM-evidence refresh and erasure serialize or refuse stale scope | Yes |
| 13 | Tenant closure revokes read/write immediately; reopen cannot restore disposed content | Yes |
| 14 | Recipient address/snapshot, receipt and audit references follow the approved erasure scope; CRM is unchanged | Yes |
| 15 | Draft receipt and privacy outcome cannot satisfy `ExecutionApproval` or AMO READY | No |
| 16 | No outbound bundle or send authority is created | No |
| 17 | No network/provider call occurs in service or maintenance path | No |
| 18 | Default-off, safe disable, guarded empty rollback and populated forward recovery preserve history | Yes |

Also test backup restore against a newer erasure outcome and redaction
visibility at the existing Command Deck/Max boundaries before release.
Historical migration and application-role grants need PostgreSQL 18 proof;
unit mocks alone cannot certify trigger or concurrency behavior.

## 7. Decisions still required before implementation or activation

1. Legal owner and jurisdiction-specific basis for each category's retention
   trigger and duration, including abandoned drafts and superseded content.
2. Who may request, decide, and execute redaction or full erasure; independent
   review and separation of duties; treatment of requests concerning an
   operator/reviewer versus a recipient.
3. Authoritative legal-hold source, failure behavior, release of hold, and
   evidence retained during and after a hold.
4. Exact minimum audit/receipt fields lawfully retained, whether digests and
   pseudonymous IDs remain personal, and the residual privacy-case record.
5. Content redaction versus full erasure criteria, effects on cross-domain
   AMO/CRM data, tenant closure, exports and backup copies.
6. Maximum recovery windows and backup re-erasure protocol; approved
   privileged maintenance role and availability/lock budget.
7. Separate production schema migration, runtime integration, P0 reliability
   clearance and explicit release authorization.

No final duration or lawful-erasure permission is inferred here. Production
integration and activation remain **NO-GO**.
