# Atlas Stage F measurement review

The isolated Stage E mission handle presents dated Atlas verification and Rex
outcomes inside the existing Max mission workspace. Its only measurement
operation is read-back. No live source, analytics credential, migration,
registration, navigation entry, production mount or new permission is included.

## Server inputs and trust

Max selects exact references for the session actor under the existing mission,
evidence and measurement read permissions. The browser supplies no arguments
to the load operation. The optional server dependency `resolveMeasurement`
receives the actor ID and exact output identity. For an authorized output the
offline catalog returns the same actor ID, artifact ref, original Max delegation,
original supplied snapshot, an opaque source ID and any permitted public URLs,
attribution methods and indexing authority. The catalog must be server-owned
and scoped to that actor and record. It cannot be populated from browser data.

The reader checks the immutable artifact via Stage B and its narrow Stage C
inspection, then validates the Max delegation fingerprint, objective,
version, source constraint, snapshot digest and evidence against the accepted
measurement functions. It verifies the underlying Max claim and subject.
The source ID, snapshot digest, evidence IDs and timestamps identify supporting
records without sending raw source locators, free-text evidence, reporter
identity, private query strings or nested dependency graphs to the browser.
Only approved public URLs are eligible for display. Missing or mismatched
authority fails closed. Without the resolver, the original narrow Stage E
summary remains available for legacy unstamped metric records only.

## Reading the panel

- Atlas presents separate accessibility, crawlability, indexability, indexing
  and link checks. Inferred evidence cannot establish confirmed placement.
  Link attributes describe a dated observation. They confer no traffic credit.
- Rex observations must bind to the selected verification version and target.
  Measured conversions require a supported, authorized attribution method.
  Commercial values also require observed confirmation evidence. Absent fields
  remain unavailable. Measured zero is retained as a numeric observation.
- Latest means latest among selected records. A historical row remains visible.
  Click and session differences require matching definitions and scope under
  the existing comparability contract, disjoint equal-duration periods and
  measured values. Same-date conflicts suppress comparisons. The panel makes
  no causal inference or commercial forecast.

## Verification

Run `node --test --test-concurrency=2 test/atlas*.test.js` with PostgreSQL
binaries on PATH and CHROMIUM_PATH set. The Stage F acceptance module uses the
existing collaboration suite's disposable database and SELECT-only reader.
Fixtures persist results through the offline measurement adapter. Chromium
attaches the Stage E component to the existing mission host with request
interception. The test compares persisted IDs and digests before and after
inspection, checks the rendered evidence and confirms zero external requests.
