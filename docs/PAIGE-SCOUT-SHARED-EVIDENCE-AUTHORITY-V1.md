# Shared evidence authority v1 — integration specification

Status: offline contract and tests only. No production admission is wired.

`packages/knowledge/evidence/authorityContract.js` owns the versioned contract.
An authority record binds `evidenceId`, `tenantId`, resolved `candidateId`, an
exact claim statement and SHA-256, a durable source system/record/snapshot ID
and content SHA-256, the verifier and its method version, verification time,
revocation state, and an expiry. Event claims also bind an event ID, status and
status verification time. The consumer must resolve the latest authoritative
event state; a previously active snapshot cannot override a cancellation.
It must also resolve current verification authority so a stored verdict cannot
override a later revocation. The source digest must come from an authorized
snapshot resolver, not the claim itself.
Source changes require re-verification, not a metadata refresh. Facts and
derived conclusions must remain distinct.

## Ownership boundaries

- **Scout write:** Source acquisition and factual verification stay in Scout's
  existing investigation and qualification path. Only after its separate
  admission gates pass may an authorized adapter emit a versioned authority
  record through `KnowledgeEventBus` / `KnowledgeIngestor` / `KnowledgeService`
  (or the existing outbox and `GraphSyncEngine`). Do not write directly to
  `knowledge_evidence`. Persist the frozen source snapshot by durable reference
  and bind the verifier result to its hash. The present shadow Evidence Reader
  is not an authorized writer.
- **Knowledge ownership:** The shared package owns schema validation and
  tenant, candidate, claim, source, verification, expiry and event binding.
  Storage must preserve the version and immutable source reference. An update
  to source content creates a new verification, never silent replacement.
- **Paige read:** Resolve authority by the authorized tenant and candidate,
  compare the exact claim hash and source snapshot hash, and obtain the latest
  event status from its authoritative source. Missing or conflicting authority
  blocks the fact. Paige's editorial selection remains a separate decision:
  verified facts can still be irrelevant, insensitive, or unsuitable for copy.

Current `services/paigeEvidenceAuthority.js` reads `knowledge_evidence`
directly and requires Paige-specific metadata. A later, separately reviewed
adapter can translate shared v1 records into its existing governed context;
do not relax the current gate or enable a fallback during transition.

## Historical Anchor lineage inventory

`scripts/paigeEvidenceLineageInventory.js` is a bounded, read-only inspection
of tenant 10's expected 25 rows. It reports IDs and presence flags only; it
does not print statements, communication bodies, URLs, or credentials. Its
`recoverable` category means a candidate binding and original-source locator
are retained, so *re-verification may be possible*; it does not confer trust.
`fresh-research-required` means the candidate is known but no original-source
locator is present in that evidence row. `unresolved` means even the candidate
binding is absent. Related records may change a preliminary classification,
and every recovered source must be verified again. No historical row is
modified or promoted by the inventory.

The live read-only inventory completed: **25 of 25 are unresolved** under the
explicit candidate-binding criteria; none is recoverable or classified as
fresh-research-required by this inventory. Twenty-three evidence IDs embed CRM
prospect identifiers, but an identifier inside an evidence ID is not an
explicit, authoritative candidate binding. Two rows retain source locators.
None retains a source snapshot, verifier identity, or verification timestamp.
These rows remain historical CRM identity observations, not verified
intelligence. Do not delete, backfill, or automatically verify them. No further
historical investigation is planned absent an operational dependency.

## Admission dependency

Scout's 41-page live Evidence Reader evaluation and later held-out genuine
source acceptance are outstanding. The landlord/tenant and other plausible
party misattribution class needs a demonstrated closing control. Shadow results
have `admissionEligible:false`; qualification still re-parses excerpts using
the deterministic reader. Those gates, production budget authorization, and
the qualification re-check change need separate review before any Reader
result can be emitted as authority. The contract can also describe other
independently verified sources, but none is automatically promoted.
