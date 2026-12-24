# Retention and erasure planning contract (004I)

This is a pure, non-executing contract. It does not submit a privacy case,
authorize disposition, quarantine a record, change a draft, or confer send
authority. The approved interim policy has no automatic expiry or deletion and
permits no disposition. Production integration remains **NO-GO**.

## Retention policy

`RETENTION_POLICY.categories` covers active and abandoned drafts, superseded
and current revisions, review receipts, audit records, recipient-evidence
snapshots, and tenant-closure records. Every duration is `null` with
`durationStatus: unresolved` and `policyState: blocked_pending_final_policy`.
`currentlyPermittedDispositions` is empty for all categories. Candidate
dispositions are future design possibilities only. The tenant lifecycle owner,
not the draft domain, owns tenant closure. Triggers, evidence, legal-hold and
recovery requirements come from the 004H design; no clock or schedule is run.

## Request and evaluator inputs

`createErasureRequest({ principal, intent, requestedAt })` accepts a
server-session principal with an active admin or tenant-bound manager identity.
The intent names one artifact or a recipient subject, an exact bounded list of
artifact IDs and expected revision IDs, optional recipient reference, a
redaction or erasure request, legal basis and governing-authorization
**references**, correlation ID and idempotency key. It rejects client-supplied
tenant or actor fields. A valid result is frozen and has `authority: none` and
`executable: false`. The references are assertions to verify later, not legal
approval. Draft write permission alone does not grant privacy case submission
or erasure authority.

`evaluateErasureEligibility({ request, evidence })` returns one of `eligible`,
`blocked`, `requires_legal_review`, or `requires_additional_evidence`. All
results have `authority: none`, `executable: false`, and
`mutationPermitted: false`. `eligible` means only that a **hypothetical future**
trusted evidence bundle is consistent enough for a quarantine plan. The
quarantine value is `required_unapplied`; no quarantine action exists.

The evaluator checks the request digest, tenant and actor, exact record and
recipient scope, expected current revisions, historical revision digests and
review receipt IDs, hold, concurrency, legal decision, final policy,
retention, backup, and audit evidence. Interim or missing policy evidence
returns `interim_policy_blocks_disposition`. An approved final policy must
have a different version, bind the same tenant and request digest, and permit
the requested disposition. Retention release must bind that version.

The `source: trusted_server_evidence` field is an input contract, **not**
authentication. A future service must obtain the evidence from authoritative
tenant, legal, retention, audit, backup, and draft owners and prevent callers
from supplying or changing it. The evaluator cannot prove a database lock,
complete subject inventory, legal authority, or hold status by itself. A live
implementation must recheck them under its approved execution boundary.

## Historical integrity

An eligible planning result copies original revision IDs, original content
digests, and review receipt IDs without recomputing them or mutating input.
It declares reviews inapplicable, readiness unavailable, new approval false,
and send authority false after any future disposition. It calls for separate
privacy outcome evidence and does not turn a historical receipt into a current
one. Actual tombstone representation, immutable-trigger handling, audit
continuity, backup restore, and lawful residual evidence remain future
design and production gates described in 004H.

## Open production decisions

Legal and operator owners must approve category durations and triggers,
privacy requester/reviewer/executor roles, legal-hold authority, minimum
lawful receipt and audit fields, recipient and operator erasure scope,
backup/export recovery, and any final policy and exceptional maintenance
boundary. Nothing in this contract changes 004C storage, 004G service
authorization, AMO, CRM, Max, Command Deck, or outbound execution.
