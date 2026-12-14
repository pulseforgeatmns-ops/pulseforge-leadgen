# Scout commercial source provenance (SCOUT-P0-033)

This branch adds an offline source registry for the fixed Tenant 10 cohort. It does not issue collection authority or make network requests. The accepted commercial qualification rubric is unchanged.

## Admission rules

- A facility source needs the exact candidate name and street, city, and state in source-linked evidence on that site. Two excerpts from the same site may jointly establish name and premises. A declared domain or similar name is only a proposal.
- A parent or district source needs reciprocal evidence on its own site and a relationship link from an already verified facility source. The link names the candidate premises and organization.
- A procurement, vendor, or contract source needs premises-linked evidence on that source and a procurement link from an already verified source for the same organization. This establishes a source relationship, not purchasing authority or a cleaning opportunity.
- Each record retains candidate ID, source type and URL, organization identity, premises ID, relationship, evidence references and timestamps, verification status, and unresolved or conflicting reasons.
- Shared hosts require a verified facility-specific path. Authorization never expands to the host root or sibling sites. Encoded path escapes and shared-host query changes are rejected.
- A future pass using shared-host or cross-domain sources must supply the complete 25-row source plan and bind its SHA-256 in fresh, scoped authority. Without that binding, the collector retains its existing same-host behavior, which cannot validate those source types. Every planned root, discovered link, and redirect is checked against its verified source boundary before the existing public DNS, pinned IP, TLS, timeout, response-size, and request-accounting controls run.

## Offline cohort result

The pinned snapshot and SCOUT-P0-031D/032A receipts produce 25 plan rows. Same-site name and premises evidence corroborates facility source relationships for candidates 90, 93, and 110. The other 22 facility source identities remain unresolved. No parent, district, or procurement source relationship is verified by these receipts. Candidate 94 has no verified facility-specific path on its shared host; candidate 114 also uses shared hosting without sufficient premises proof. The plan records observed URLs separately from verified source relationships and preserves source failures and candidate-specific research questions.

## Segment planning

Verified district and parent sources receive priority for centrally managed facilities and schools when buyer or cleaning scope is missing. Independent facilities start with premises-specific location and operator sources. Restaurants retain front-of-house scope restrictions. The planner uses only verified roots; it does not invent portal URLs or retry generic classification pages as proof of purchasing.

## PDF blocker

The current transport returns UTF-8 text, while the runner has no bounded isolated PDF text worker. Although `pdfjs-dist` is already installed, parsing untrusted PDFs in the collector process would lack an independent time and memory boundary. The existing 512 KB response limit remains unchanged. PDF roots are not admitted, discovered PDF links stay excluded, and a PDF response is recorded as `unsupported_pdf_document`. A future PDF implementation needs a separate resource-limited process with no embedded execution or external fetches, page references, bounded output, and malformed-document tests before it can be authorized.

## Limits

Source verification is a provenance gate, not commercial qualification. A source-linked organization relationship does not establish who purchases cleaning. The full source plan and its supporting excerpts must be reviewed before any later authority binds it. Direct confirmation may be necessary when public material does not identify the buyer or service scope; this branch performs no contact or outreach.

## Restricted source-verification mode (SCOUT-P0-033A)

`isolated_source_verification` has its own authority. It requires Tenant 10, the exact 25 IDs, mission and snapshot hashes, a digest of the reviewed baseline source plan, an authorization reference beginning `SCOUT-P0-033A:`, issuance and expiry within 24 hours, explicit candidate seed URLs, and the unchanged 8-request, 4-page, 200-request, 512 KB and $0 limits. Discovery, enrichment, persistence, preparation, outbound, commercial collection and qualification permissions must all be false. It cannot use a research grant as authority.

The offline plan proposes inspection seeds only from candidate website information already in the snapshot. Seeds on shared hosts require a specific site path already present in the snapshot or retained pages. In the current cohort, 23 candidates have bounded seed proposals; candidates 94 and 114 lack a suitable shared-host path. These are unverified inspection seeds, not official source approvals.

The isolated runner inspects a seed only under that authority, records requests before transport, and admits no commercial evidence or decisions. It first seeks candidate name and exact premises proof. Only after a facility source verifies may an explicit upstream link seed a parent, district, or facility procurement source. A verified parent/district source can also link to its procurement source. The existing provenance resolver still requires reciprocal source evidence before any relationship becomes `verified`. HTTP success alone never promotes a source. All unverified and conflicting records remain in the output plan with reasons. The output plan digest is separate from source-verification authority; any later commercial collection authority must bind the reviewed output digest.

The trial harness is `scripts/scoutCommercialSourceVerificationTrial.js`. It checks the authority, snapshot, plan and clean revision, creates one local consumption marker, and atomically persists an initial receipt before a request. This implementation does not issue an authority or run a live pass. PDF handling remains disabled and explicit.
