# Living Workspace governed draft contract v1

This package defines shapes and pure validation. It owns no database, browser
storage, endpoint, approval service, recipient lookup, AMO contribution, or send.
Its `authenticated_human_control` and `canonical_crm_read` labels are assertions
that a future trusted server caller must establish; a client-supplied label is
never evidence of authentication or CRM verification.

## Artifact

`kind: living_workspace_email_draft.v1`; `id` is an opaque stable identifier
allocated by the future owner. `tenantId` and `originActorId` are required.
`missionRef` is null or a tenant-scoped canonical `executable_mission` ID.
`recipientRef` is null or a canonical CRM prospect ID. `currentRevisionId`
is null until the first revision. `createdAt` and `updatedAt` are canonical
ISO-8601 UTC timestamps. `provenance` is `{kind, sourceRef}`, where kind is
`operator_authored`, `max_assisted`, or `legacy_import` and sourceRef is an
opaque ID or null. Artifact metadata may point to a later revision; it is not
an approval record.

## Revision

`kind: living_workspace_email_revision.v1`; `id` is the deterministic revision
identity. It contains `artifactId`, `tenantId`, positive `number`,
`previousRevisionId` (null only for number 1), `contentDigest`, the complete
structured `content`, `recipientEvidence`, `authorActorId`, `createdAt`, and
`provenance`. `appendDraftRevision` returns a new artifact and deeply frozen
revision; it never changes the input. A durable owner must append rather than
overwrite and enforce the expected current revision atomically.

`content` is `{subject, greeting, bodyBlocks, signature}`. Subject and greeting
are strings; bodyBlocks is an ordered array of unique `{id, text}` string pairs;
signature is `{closing, senderName}`. Empty fields are valid while drafting;
readiness requires a nonempty subject, greeting, body block, and sender name.
The contract preserves operator text exactly. It does not generate, rewrite,
normalize, or infer message content.

`recipientEvidence` is `{tenantId, crmProspectId, address, verification,
eligibility, eligibilityReason, evidenceVersion, source}`. Verification is
`missing`, `unverified`, or `verified`; eligibility is `unknown`, `blocked`, or
`eligible`. Source must be `canonical_crm_read`. Missing evidence has null
recipient, address, and version. Verified evidence requires all three.
Eligibility is a snapshot, not send authorization. A future CRM owner must
derive it from current canonical CRM data and governed contact policy.

## Digest and identity

Canonical JSON sorts object keys recursively in JavaScript key order and keeps
array order. All input shapes are validated before hashing. SHA-256 consumes
UTF-8 canonical JSON and returns 64 lowercase hexadecimal characters.

- Content digest hashes `{domain: "living_workspace_email_content.v1", content}`.
- Revision ID hashes the revision's tenant, artifact ID, number, predecessor,
  content digest, full recipient evidence, author, timestamp, and provenance
  with domain `living_workspace_email_revision.v1`.
- Recipient evidence digest hashes the complete evidence snapshot with domain
  `living_workspace_recipient_evidence.v1`.
- Review receipt ID hashes the exact review binding and reviewer with domain
  `living_workspace_content_review.v1`.

The content digest is distinct from AMO's prepared-content digest; neither
digest nor revision ID can serve as an AMO prepared artifact revision.

## Content-review receipt and readiness

`kind: living_workspace_content_review.v1`; a receipt contains `id`,
`tenantId`, `artifactId`, `revisionId`, `contentDigest`, `recipientRef`,
`recipientEvidenceVersion`, `recipientEvidenceDigest`, `reviewerActorId`,
`reviewerRole`, `decision: approved`, `reviewedAt`,
`authorityScope: content_review_only`, and `sendAuthority: false`.

Creation requires an explicitly authorized admin or manager from an
authenticated human control, an exact current revision, current verified and
eligible CRM evidence, an explicit `approve_content_review` action, and no
existing approval for that revision. A conversational phrase or Max output is
not an approval input. The future service must authenticate the actor, check
role and tenant access, supply trusted evidence, and enforce uniqueness in its
own durable transaction. The pure validator cannot provide those guarantees.

Readiness is derived: `missing_information`, `ready_for_content_review`, or
`content_review_approved`. Unknown or ineligible recipients, incomplete copy,
stale revision pointers, and changed CRM evidence remain blockers. A prior
receipt remains historical but does not apply to changed content or evidence.

## Authority boundary

This receipt reviews draft content only. `ExecutionApproval.js`,
`AmoOperatorApproval.js`, and `OutboundExecution.js` continue to own AMO READY
approval and outbound execution. No automatic conversion or send is defined.
Durable owner selection, persistence, audit records, live endpoint authorization,
and any AMO handoff require a later separately gated milestone.
