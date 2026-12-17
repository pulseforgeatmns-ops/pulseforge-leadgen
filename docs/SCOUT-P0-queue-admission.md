# Scout queue evidence and downstream admission

## Scope and trust

Ordinary Tenant 10 replenishment writes discovery provenance and may retain business observations, without downstream approval. The facility-buyer completion path adds website statements. Neither process verifies its own output. No note, contact, queue receipt, research grant or preliminary pass authorizes spending. The [Paige evidence contract](PAIGE-P0-005-GOVERNANCE.md) applies before governed qualification.

The restricted importer only accepts pre-existing first-party statements from an ordinary queue row. It uses the existing candidate decisions and knowledge tables. Research retention, a facility decision marker, conflicting identities and historical decisions block this path. No override converts a research row into an ordinary opportunity. New ordinary rows may use the same review after they have sufficient retained source evidence. The five-day recovery has its own immutable activation controls.

Jacob is the sole approval authority. The application replays the original source captures and checks the exact statement selection. Scout cannot grant admission. Only Jacob's authenticated Tenant 10 admin session with a one-use password confirmation can authorize a candidate. Schedule approval remains separate.

## Source replay and operator admission

1. Keep recovery off on the protected production release. Resolve the private subject with `node scripts/scoutQueueAdmission.cjs --subject <16-hex-row-key>`. Check the returned queue hash, tenant, mission and policy binding. Keep identifiers and captures private.
2. Retain the exact original HTTPS page as decoded UTF-8 HTML with its real source-record ID and capture time. Check organization, premises and attribution in context. Never infer purchasing authority from facility size, marketing, navigation or incidental mentions.
3. Supply exactly `review`, `captures` (HTML strings in page order), `expiresAt` and `operation` set to `scout_queue_contact_verify_promote_internal_v1`. The review contains exactly `tenantId` (string 10), `candidateId`, `queueHash`, `verifiedAt` and `pages`. Each page contains exactly `sourceSystem` (company_website), `sourceRecordId`, `sourceUrl`, `capturedAt`, `snapshotSha256` and `statements` (ordered SHA-256 hex digests of exact trimmed text). Use UTC timestamps ending in Z. A missing historical URL on a first-party quote requires exact extraction from that organization’s original page. Event claims remain excluded.
4. Preview with `node scripts/scoutQueueAdmission.cjs --plan < packet.json` or the inventory admission section of `/admin/scout-research-approval`. Preview is read-only. Compare the extracted statements, original captures, candidate, binding, digest, operation, release and expiry. Resolve any discrepancy before approval.
5. Jacob uses the existing sole allowlisted Tenant 10 administrator session and confirms that exact preview with his password. The server rechecks the plan under lock and appends knowledge records, the governed decision and a separate approval receipt in one transaction. A failed qualification rolls back the writes. Reconcile an uncertain commit from durable history without replay.

The admission in `acquisition_candidate_decisions.record.policyVersions.scoutQueueAdmission` binds the candidate, row, mission, program, policy, targeting, service area, release, operation, evidence digest, operator, timestamp and expiry. The separate `scout_admission_approved` event records that approval. The scheduler rechecks current records, the operator and receipt before reservation, transport and promotion, and again before handoff. A superseding hold, conflicting decision, revoked operator, changed source or expired approval stops execution. Preserve every previous decision, evidence record and claim.

## Separately reviewed remediation proposal for December 16

The production operator readback found 292 evidence-short rows and five preliminary passes with no candidate-bound knowledge records and no downstream authorization. All 19 retained statement hashes were reproducible from 11 original public pages, including one recovered first-party quote URL. No observation had a source ID. Hash matches alone evidence text equivalence only. No verification time, verified source record, live import approval or live admission was created.

| Private row key | Retained statements reproduced | Required disposition |
|---|---:|---|
| 54c984ddc08490e9 | 6 of 6 | Ordinary warehouse. Recover the missing company-profile quote reference. Review warehouse operations and location in context. Hold until verified and admitted by Jacob. |
| b1a63beec020c8d4 | 3 of 3 | Ordinary row classified as restaurant. Venue hire and accessibility do not establish restaurant fit. Resolve the original facility classification against the approved mission before admission. |
| 5b2b575b37cf8838 | 2 of 2 | School, research retention only. Expansion language does not verify purchasing authority. Preserve the hold. |
| 6de2b678d60cf594 | 4 of 4 | Manufacturer, research retention only. Resolve the premises and authority. Manufacturing procurement does not verify cleaning procurement. Preserve the hold. |
| 8ef6df027bfe047c | 4 of 4 | School, research retention only. Exclude the unrelated developmental statement. Facility descriptions do not verify procurement. Preserve the hold. |

The original three research-only rows remain ineligible. Preserve their decisions and all original evidence. Before approval, select one to five independently eligible ordinary rows from existing Tenant 10 inventory. Any additional ordinary row must satisfy this same procedure. No additional discovery, weaker qualification or fabricated evidence. Freeze membership and order on approval. Empty observation days never justify substitutions or approved-scope exhaustion. Retain evidence and recovery controls through rollback.
