# Historical #1295 baseline. The two-human-review requirement was withdrawn in SPEC-SCOUT-P0-FIELD-SCORING-002; see scout-field-scoring-002-readiness.md for current gates.

# SPEC-SCOUT-P0-FIELD-VALIDATION-001 readiness

Baseline: #1293 merge `25b84660e7eb0013c088f2baeeb8ef1efe3d3609`.

The genuine-source corpus contains **24 publicly retrieved publisher pages**:
12 event-seeking and 12 control-seeking sampling slots. These strata are not
reference labels. The final manifest SHA-256 is
`463bb0ea06054906229f2ffd38aa8e7397d14f268b000a8f254a1e5fd7b4fe0f`.
Collection ran from `2026-12-09T01:22:21Z` through `2026-12-09T01:30:21Z`.
The collector uses preregistered Google News title queries and the first
accessible publisher page by rank within each slot. The manifest records
rejected ranks and every before-model title replacement, including removal of
an out-of-territory Salem opening. It preserves both URLs, retrieval time,
HTTP status, publication metadata, extraction version, text and raw hashes,
and compressed HTML snapshots. Extraction revision v2 retained paragraph
boundaries using the same raw snapshots; it made no new source request.
No Scout output was consulted during selection.
The source dates span 2025–2026 within the allowed 2023–collection-day window.

The case-by-case blank packet is
`packages/scout/research/fieldCorpus/label-packet.template.json`. Two reviewers
outside implementation and model evaluation must label it independently,
reconcile disagreements, and freeze the reference. Until then, the actual
positive/control balance, field recall and buyer accuracy are **unmeasured**.
Several event-seeking pages may be stale or outside the narrow facility-buyer
sector on human review; their sampling designation cannot satisfy the
12-positive requirement. The authored
41-page benchmark is a separate historical result and is never scored as a
held-out field result.

The held-out runner loads exactly 24 verified snapshots, prices the compact
transport before dispatch, requires the frozen reference and both original
review packet hashes, caps total reserved spend at $2.75 and calls at 24,
uses `maxRetries: 0`, and refuses to resume an existing artifact after an
interruption. It has no production grant, scheduler, database or outbound
path. Its score retains recall 80%, improvement 10 points, attribution 95%,
correct buyer 80%, zero false admissions, zero critical ownership errors,
and degraded rate at most 10%.
The field score counts strictly evidence-verified observations, matching the
authored Evidence Reader benchmark. The artifact separately records those
that pass canonical qualification as `canonicalQualified`; a verified
observation alone is not a prospect admission or delivery authorization.

The exact no-network price preflight for `claude-sonnet-5-5` on these 24
extracted snapshots reserves **$1.832212 worst case** (largest single page
reservation $0.111488), below the proposed **$2.75 hard ceiling**. The
per-page plan and manifest hash are saved in
`packages/scout/research/fieldCorpus/preflight.claude-sonnet-5-5.json`.
The $0.917788 headroom is not independent spending authority. No model call
has been made for this corpus.

No-call cost reproduction:

```sh
node scripts/scoutFieldEvaluation.js --plan --model-id claude-sonnet-5-5
```

After the human reference and separate paid evaluation are explicitly
approved, the guarded command is:

```sh
test -n "${SCOUT_EVAL_ANTHROPIC_API_KEY:-}" &&
node scripts/scoutFieldEvaluation.js \
  --live --model-id claude-sonnet-5-5 --reference "$FROZEN_REFERENCE" \
  --approved-reference-sha256 "$APPROVED_REFERENCE_SHA256" \
  --max-usd 2.75 --max-calls 24 --confirm-paid --preflight --out "$NEW_ARTIFACT"
```

Set `FROZEN_REFERENCE`, `APPROVED_REFERENCE_SHA256`, and `NEW_ARTIFACT` from
the approved review record. The output path must be new. An interrupted run cannot be resumed or
redispatched under the same artifact.

The canonical research-only allocation transaction now checks CRM companies and prospects,
the enrichment queue, retained research candidates and other allocation
records for the same tenant before a held observation is recorded. Matches
are rejected with durable channel provenance. Separate city-scoped facilities
of the same operator remain distinct held observations. A same-city facility
without independent street identity remains one unresolved identity. All
research-only observations keep purchasing responsibility unconfirmed and
cannot promote or deliver automatically.
Each channel scan is bounded to 5,000 tenant rows; overflow yields an explicit
blocked disposition instead of treating the unseen tail as new. A scaled,
indexed identity lookup is a future promotion prerequisite for larger tenants.

## Remaining blockers

1. Obtain two independent human reviews and adjudication. Verify at least 12
   genuinely positive trigger events and 12 negative/ambiguous controls,
   including whether the custodial staffing evidence supports an actual
   shortage. If not, preregister a replacement collection window before any
   model evaluation. No frozen reference
   or paid evaluation is authorized by this PR.
2. Review the actual 24-page cost preflight. Approve a separate $2.75/24-call
   evaluation only after the source manifest and frozen reference are signed.
3. Purchasing authority for any held opportunity still requires independent
   confirmation. Same-city multiple facilities need a verified street-level
   identity before they can be separated. Cross-channel checks must be
   re-evaluated at any future promotion boundary; production grants and
   activation remain absent.
