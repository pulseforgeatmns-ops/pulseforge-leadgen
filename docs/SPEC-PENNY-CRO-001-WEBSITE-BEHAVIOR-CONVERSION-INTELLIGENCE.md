# SPEC-PENNY-CRO-001: Website Behavior & Conversion Intelligence

Status: future specification. The operator approved the proposed **48-hour Microsoft Clarity collection cadence** with overlapping retrieval windows of at most the provider-supported **three days**. No collection, credential enrollment, retention store, schedule, replay access, browser automation or production change is authorized by this document. PENNY-GADS-009 remains the current development priority.

## 1. Purpose and boundary

Penny should investigate where website behavior may obstruct a paid visitor from becoming a qualified lead, then give Max evidence-backed, recommendation-only findings. Reuse Penny's canonical diagnostic architecture and GADS-009 evidence contract, hypothesis discipline and packet delivery. The analytical path remains read-only and stateless; collection history and checkpoints belong to a separately approved tenant-scoped ingestion layer, and finding continuity belongs to Max as specified by GADS-009. Do not add a parallel agent, diagnostic engine or workspace. The eventual integration must use Penny's canonical execution and acquisition-workspace entrypoints, with weekly summaries delivered through Max.

Existing PF-CLARITY-001 reads expressly authorized Clarity **email digests** for a separate Max review flow. It is neither evidence that direct Clarity API access or authenticated replays are available nor authorization to reuse its Gmail grant. Reuse compatible tenant isolation, provenance and privacy controls where appropriate; do not duplicate its history or count a digest and its underlying API aggregate as two independent observations. Clarity email alerts may open an investigation, but do not establish a diagnosis or replace API and first-party evidence.

This capability makes **recommendations only**. It never edits a website, changes forms or tracking, publishes content, deploys code, changes advertising, or approves its own recommendation. Any future website modification requires a separate operator-approved change path.

## 2. Source and authority discovery before implementation

Before choosing collectors or a schema, verify against the then-current Microsoft Clarity documentation and an authorized project:

- Exact API resources, field meanings, aggregation grain, pagination, rate limits, retention, and the three-day maximum applicable to each intended endpoint. If an endpoint has a narrower limit, use it and report the limit; never widen a query beyond the provider's contract.
- Whether dead clicks, rage clicks, form friction, JavaScript errors, and relevant segmentation are exposed as aggregates, event records, replay metadata, or only in the UI; record unsupported fields explicitly.
- Whether authenticated session replay can be accessed programmatically, under what grant and terms, and whether masking reliably covers inputs, personal data, tokens, URLs and DOM changes. A replay capability is **unverified** until demonstrated with an authorized, privacy-reviewed test. If not supportable, use aggregates and operator-reviewed links only; do not automate a signed-in browser to bypass an API gap.
- Project-to-tenant ownership and credential scope. A tenant can read only its explicitly linked Clarity project. A Gmail digest grant, a generic browser session, or another tenant's project is not a substitute for project-specific authorization.

Provider access, any expanded credential scope, session replay processing, retention policy, schema and deployment require separate approval at implementation time.

## 3. Collection cadence, windows and deduplication

The proposed collection tick is every **48 hours**. Each successful run requests the latest complete provider-supported window of **up to three days**, anchored to a recorded cutoff in the project's reporting time zone. Consecutive nominal windows overlap by about 24 hours. Record the requested interval and the provider's actual covered interval separately; do not infer that the provider returned all requested data. Partial days, delayed availability, clock skew and time-zone changes are explicit coverage limits.

Use one collection lock and a durable checkpoint per tenant, project, resource and grain. Store the last fully committed interval/cursor, last attempt and success times, provider request identity where available, source version and a bounded retry state. Advance the checkpoint only after the complete window is committed. An interrupted page or partial resource run must not mark the window complete. A later tick rechecks the overlap and any outstanding gap before advancing.

Deduplicate stable event or session identifiers **where the provider supplies them** using a tenant/project/resource/id key plus source version. For aggregate snapshots, persist a unique tenant/project/resource/segment/window/grain identity and replace or version an overlapping snapshot according to provider semantics. **Never sum overlapping aggregate snapshots as independent observations.** Reconstruct non-overlapping periods from disjoint provider bins when available. If only overlapping rolling aggregates exist, report the overlap and avoid additive totals or period-over-period claims that require disjoint observations. Email digests, alerts and API snapshots covering the same underlying interval are cross-references, not extra volume.

## 4. History, gaps and recovery

Retain only the minimum tenant-scoped aggregate and approved event metadata needed for trends, diagnosis and audit, under an approved retention period. Every stored observation carries tenant ID, verified project ID, resource, grain, segment, source, source version, requested and actual interval, collection time, provider time zone, availability and provenance. Keep raw replay content out of the general diagnostic store. Tenant deletion and access controls follow the application's approved data policy; this spec creates no tables.

Maintain explicit coverage records for failed, partial, forbidden, unsupported, stale or missing intervals. A gap is not zero activity and cannot prove a finding resolved. On transient failure, retry the **same bounded interval** with backoff and idempotent writes; resume a valid page cursor or restart that interval safely if the cursor expires. Catch up oldest recoverable gaps first, within provider retention and rate limits. If an interval has aged beyond provider retention, mark it `irrecoverable_gap` with cause and dates; do not silently move the checkpoint past it or fabricate history. Authentication and permission failures pause collection and require operator review, never a broader fallback credential.

Reconciliation checks compare stored interval coverage with the intended cadence, detect duplicate snapshots and incomplete pages, and report the oldest open gap and recoverability deadline. A 48-hour tick does not itself establish 48-hour freshness: use the actual provider data timestamp and source-specific freshness bound.

## 5. Evidence contract and investigation

Each source and field reports the GADS-009 states `available`, `unavailable`, `forbidden`, `unsupported` or `stale`, with observed time, age, reporting interval, project identity and provenance. Distinguish provider-observed facts, first-party observed outcomes, derived rates, operator assertions and hypotheses. Missing or masked data is unknown, never a healthy state or zero. Findings cite evidence IDs and declare statistical confidence, operational significance, economic impact and evidence sufficiency separately. Sparse samples remain inconclusive where appropriate; correlation never establishes causation.

Prioritize investigation in this order when evidence supports it:

1. **Hard failure or direct conversion obstruction:** confirmed JavaScript errors on a lead path, broken form submission or validation, and first-party intake failures. Identify affected page/step, time window, device/browser and known outcome; distinguish a witnessed failure from an error count alone.
2. **Form friction:** field-level abandonment or repeated correction only where consented, masked and provider-supported. Compare affected steps and segments without exposing entered values.
3. **Dead clicks and rage clicks:** rank by affected sessions, lead-path proximity, recurrence, paid-landing relevance and corroborating errors. These signals open hypotheses about interaction or expectation mismatch; they do not prove a broken control by themselves.
4. **Other behavioral anomalies:** investigate when tied to a material conversion change or an operator alert, not simply because a recording exists.

Investigation is **event-driven**: a material change, hard failure, coverage-aware threshold, authenticated Clarity alert, Max request or linked paid/first-party discrepancy selects a bounded cohort. Do not indiscriminately review every recording. Selection and any sampled replay must be auditable, tenant-scoped and limited to the evidence needed for the question. An email alert is a supplementary trigger with sender/project authenticity, interval and provenance checks; unsupported or unverified alerts stay `unavailable` and cannot assert impact.

## 6. Replay feasibility and privacy gate

Produce a feasibility assessment before any replay implementation: provider-supported access method, grant, project binding, masking guarantees, data categories visible in recordings and URLs, consent/legal basis, retention, role-based access, audit, redaction failure handling, and how a reviewer reaches the precise segment. Use synthetic and authorized masked test sessions to demonstrate that passwords, form values, personal identifiers, tokens and sensitive URLs are absent. If masking fails or is unverifiable, disable replay analysis and report aggregate-only evidence. Do not store raw replay video, DOM or unmasked visitor identifiers in Penny's diagnostic history; do not export recordings to Max packets or model prompts without a separately approved privacy design.

## 7. Paid acquisition, business outcomes and Max delivery

Correlate Clarity evidence with GADS-009 paid acquisition, GADS-008 attribution and GADS-005 first-party outcomes only where tenant, project/site, landing path, campaign claim, reporting zone and compatible intervals are established. Preserve the GADS-008 capture and campaign-level acceptance distinction. Match observed cohorts and disclose missing joins, attribution uncertainty, lag, small samples and source disagreement. Google-reported conversions, Clarity behavior and first-party qualified leads remain different measures; never merge them into an invented funnel or claim that a behavior caused a lost lead without direct evidence.

Max receives a **weekly conversion-friction summary** through the existing Penny-to-Max diagnostic packet path: material new, continuing or unresolved friction; affected journey and cohort; linked paid and first-party outcomes when supported; availability and coverage gaps; competing hypotheses; confidence and impact range or `not quantifiable`; recommended operator action; and observations that would validate or contradict it. Max owns finding history and first-observed dates. If its history or a source interval is missing, continuity is `unknown`, not `new` or `resolved`. The summary stays recommendation-only and can link an authorized review surface; it does not create a second workspace.

## 8. Future acceptance and sequencing

GADS-009 remains the development priority. CRO-001 implementation starts only after a separate scope and privacy review. Proposed acceptance evidence for that later work:

- Synthetic overlap, duplicate, partial-page, retry, retention-expiry, project-switch and cross-tenant tests prove no double counting, missed gap or cross-tenant read.
- A controlled failed run is recovered within provider retention; an expired gap is reported as irrecoverable. Checkpoints advance only after complete, idempotent commit.
- Source and field availability, freshness, provenance and masking failures use GADS-009 semantics; unavailable evidence never produces a healthy or resolved verdict.
- Authenticated replay feasibility is documented with an authorized masked session, or replay is explicitly excluded with an aggregate-only fallback.
- A real authorized collection and a weekly Max summary are checked against the Clarity UI and compatible first-party/paid evidence through Penny's canonical entrypoint. No autonomous website change or recording sweep occurs.

This specification records design intent only. It supplies no live evidence, provider-access approval, implementation authorization or GADS-009 priority change.
