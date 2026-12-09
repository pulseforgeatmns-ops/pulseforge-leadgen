# SPEC-SCOUT-P0-FIELD-SCORING-002 readiness

Baseline: #1295 merge `71c5b179c4d2af16519ac5043439c95249054932`.
The 24 genuine source snapshots, original/final URLs, retrieval metadata,
content hashes, and manifest are unchanged. Manifest SHA-256:
`463bb0ea06054906229f2ffd38aa8e7397d14f268b000a8f254a1e5fd7b4fe0f`.
The original 12 event-seeking and 12 control-seeking slots are sampling
strata, not truth labels. No held-out performance result exists yet.

## Separate cost preflights (no provider calls)

| Task | Model | Calls | Worst-case reservation | Hard ceiling | Max single request |
| --- | --- | ---: | ---: | ---: | ---: |
| Independent AI-assisted labeling | `claude-haiku-4-5` | 24 | **$0.915810** | **$1.25** proposed | $0.054912 |
| Scout held-out evaluation | `claude-sonnet-5-5` | 24 | **$1.832212** | **$2.75** unchanged | $0.111488 |

The labeling estimate is saved in
`packages/scout/research/fieldCorpus/preflight.claude-haiku-4-5.json`;
the existing Scout estimate remains in
`preflight.claude-sonnet-5-5.json`. Reproduce with
`node scripts/scoutFieldLabeling.js --plan` and
`node scripts/scoutFieldEvaluation.js --plan --model-id claude-sonnet-5-5`.
These are reservations, not expected settled charges. No paid labeling or
Scout evaluation has run. Approve each budget separately before dispatch.

## Reference and metric definitions

The independent Haiku prompt receives only a source snapshot, URL/hash and
mission rules. It receives no Scout predictions, authored benchmark results,
or expected answers. Every proposal preserves raw response, model, prompt,
source hash, confidence, usage and cost. Deterministic checks locate exact
quotes and verify cited organization, facility, geography, event date, roles,
relationship and buyer evidence. Contradictions trigger an explicit issue.
`adjudication.template.json` requires a documented decision for each page;
ambiguous cases stay held. Freeze rechecks all 24 pages, records proposal and
adjudication hashes, emits `AI-adjudicated` provenance and a reference SHA-256.
The Scout runner refuses any other reference and requires its approved hash.

The scorer now has three layers:

- **Event intelligence:** supported events count as positives even when
  purchasing responsibility is unresolved. Detection matches category within
  the page; organization, date and city accuracy are separate. Precision is
  detected supported events divided by all detected events. Recall is
  detected supported events divided by supported reference events. The
  deterministic baseline still requires an exact event key, so improvement is
  conservative and may need a like-for-like baseline refinement after labels.
- **Commercial responsibility:** actor role accuracy and correctly identified
  confirmed buyer are separate. Unresolved buyer cases do not become negative
  events. An explicit unsupported buyer claim and an admitted wrong party are recorded
  separately. The current compact reading does not assert cleaning purchasing
  responsibility, so its `buyerClaimsEvaluated` is zero; a matching actor on a
  confirmed-buyer case measures buyer identity attribution, not purchase
  authority. If the frozen corpus has no confirmed buyer cases, the 80% buyer
  gate is not evaluable and cannot pass.
- **Canonical qualification:** qualified, held, rejected, duplicate and source
  insufficiency are distinct. A verified observation remains a hold without
  independent purchasing confirmation. `admitted` requires an actual canonical
  allocation receipt; the offline runner produces none. Thus the zero false
  admission result is a scope observation, not proof of production readiness.
  Duplicate cannot be measured from source text alone and remains covered by
  the existing disposable-PostgreSQL cross-channel tests.

The existing thresholds remain recall >=80%, improvement >=10 points,
attribution >=95%, confirmed-buyer rate >=80%, zero false admissions, zero
critical ownership errors, degraded <=10%. Date/geography/precision/role and
canonical disposition are reported as additional diagnostics. The scorer's
`productionAcceptance` is always false: this evaluation is diagnostic field
intelligence, separate from canonical Max admission acceptance. The authored
benchmark remains historical and is not mixed into field metrics.

## Remaining blockers and next decision

1. Separately approve the proposed **$1.25/24-call labeling budget** after
   reviewing the pinned prompt and reservation. Paid calls are not authorized
   by this PR.
2. Run labeling, resolve every discrepancy from source evidence, freeze and
   record the AI-adjudicated reference hash. If fewer than 12 supported event
   pages or 12 negative/ambiguous controls remain, document the shortfall and
   plan a separately collected supplemental corpus. The Scout runner refuses
   that unbalanced reference. The original 24 stay fixed.
3. Review and separately approve the unchanged **$2.75/24-call Scout budget**
   before the held-out run. Evaluate field results against the frozen hash.
4. Production admission still needs independent cleaning purchasing evidence,
   same-city multi-facility identity, and a canonical allocation receipt.
   Production model grants, recurring research and outbound remain disabled.
