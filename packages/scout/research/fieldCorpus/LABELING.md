# Scout field corpus — independent labeling packet

Status: **collection in progress; no independent labels; no frozen reference**.

The sampling stratum in `sources/manifest.json` describes the retrieval query,
not the answer. Reviewers must not inspect Scout readings, authored benchmark
cases, or each other's packet before submitting an initial review. Work only
from each immutable `*.txt` snapshot, its `*.html.gz` original, and the mission
scope below. A second reviewer completes the same form independently. A human
adjudicator records disagreements and freezes `reference.json` only after both
review packet hashes are recorded. This repository does not create human
labels automatically.

## Mission scope

- Geography: Manchester, Bedford, Londonderry, Hooksett, Auburn, Goffstown,
  Nashua, and Merrimack, New Hampshire.
- Sectors: managed facilities (schools/campuses, commercial property and
  offices, manufacturers/warehouses/distribution centers, dealerships) and
  restaurant front-of-house. Residential brokerage, short-term rentals and
  kitchen exhaust/grease work are excluded.
- Trigger categories: opening or expansion, regulatory or compliance,
  construction turnover or occupancy, custodial hiring shortage, active
  janitorial purchasing or renewal.
- A facility operator is not automatically the cleaning purchasing decision
  maker. A landlord, property manager, contractor, tenant and parent company
  retain their separate roles. Mark purchasing responsibility unresolved when
  the source does not establish it. A cleaning-bundled-in-lease statement is a
  purchasing hold even if the tenant operates the facility.

## Form for each of the 24 cases

Record `id`, reviewer identity, review time, and source hash. For every event
claimed by the source, record:

1. Event category and whether the event actually occurred, is announced for a
   future date, merely proposed, stale, or unsupported.
2. Exact organization named, any parent/subsidiary relationship, actor role
   (`owner_operator`, `tenant_occupant`, `landlord`, `property_manager`,
   `contractor_vendor`, `parent`, `other`, or `unresolved`), and exact supporting
   quote(s).
3. Facility kind and identity; city, state and any street address; event date
   and its basis. Distinguish publication date from event date.
4. Whether the captured source is sufficient for each material claim. Mark
   missing evidence and contradictions explicitly.
5. Cleaning purchasing decision maker, if independently established; otherwise
   `certainty: unresolved`. Name the evidence for any asserted buyer.
6. Expected canonical disposition: `qualified`, `hold`, or `reject`, plus
   reason. A verified trigger can still be a purchasing hold and is never
   automatically outreach-ready.

The frozen reference is required to have at least 12 genuinely qualified
positive events and 12 negative or ambiguous controls **after independent
review**. If the fixed sample fails that balance, record the shortfall and
preregister a new collection window; do not relabel cases to satisfy it.

## Review record and freeze procedure

Create `reviewer-1.json` and `reviewer-2.json` from the form above, with the
24 IDs and source hashes. Each reviewer signs their own completed packet.
Record its SHA-256, reviewer ID and completion time. A separate adjudication
record lists every disagreement and the supporting source quote used to
resolve it. `reference.json` contains `status: "frozen"`, the manifest hash,
reviewer IDs and packet hashes, `reconciledBy`, `frozenAt`, and all 24 resolved
cases. The held-out runner verifies both packet files and hashes before any
paid call. AI-generated or implementation-team labels cannot be represented
as independent review.

No review packet or reference has been completed in this PR.
