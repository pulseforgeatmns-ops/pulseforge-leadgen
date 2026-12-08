# Evidence Reader request compatibility probe

The first live evaluation at commit `4d87d095` stopped after one HTTP 400. A
later single-request probe retained Anthropic's `invalid_request_error`:
"The compiled grammar is too large, which would cause performance issues.
Simplify your tool schemas or reduce the number of strict tools." It attempted
one request, reserving $0.062804 with zero budget overruns. Model preflight had
confirmed model visibility, but did not validate the Messages request.

The request uses `@anthropic-ai/sdk` 0.90.0 `messages.create` with
`claude-sonnet-5-5`, `max_tokens: 3000`, a cached text system block, one user
message containing the bounded page, and `output_config` containing `effort:
low` and `format: {type: json_schema, schema}`. The original schema had deeply
nested event records, repeated quote arrays and two nullable unions. Although
it passed explicit limits, the provider rejected its compiled grammar size.

The evaluation now sends a shallow wire schema with two object levels, no
unions, no optional fields, and no repeated nested records. Its event fields
retain actor identity and role, event statement, facility, location, date and
confidence. A JSON string carries all quotes, facts, conclusions, uncertainty,
contradictions and follow-up. Another JSON string carries the publication date
and quotes. Local normalization reconstructs the unchanged canonical reading;
the strict validator and EvidenceVerifier still reject missing, malformed,
fabricated and misattributed evidence. The production provider is untouched.
Acceptance thresholds are unchanged. The revised live probe confirmed provider
grammar acceptance: one response from `claude-sonnet-5-5`, no provider error,
$0.01874 settled, and no budget overrun. The response degraded with
`reading_contract:reading_bad_enum`. That artifact did not retain the rejected
field, so its exact enum value cannot be recovered. The compact wire
description omitted the permitted `uncertainties.kind`, `missingEvidence`, and
`followUp.action` values inside `evidenceJson`; all are now listed directly
from the canonical contract. The evaluation artifact also records a bounded
validation diagnostic with field, received value, and permitted values when
strict enum validation rejects a response.

The new `--probe` path sends the same first corpus request, at most once, with
SDK retries disabled. It requires the dedicated evaluation credential and
`--confirm-paid`, refuses a ceiling above $0.07, and reserves the entire
$0.061784 revised worst-case request before dispatch. Failed and uncertain
attempts keep their full reservation. It reports status, bounded provider and
validation diagnostics, and spend state. It does not grant full evaluation
acceptance. Another paid probe requires separate approval:

```sh
SCOUT_EVAL_ANTHROPIC_API_KEY=<dedicated evaluation key> \
node scripts/scoutEvidenceReaderEval.js --probe \
  --model-id claude-sonnet-5-5 --max-usd 0.07 --max-calls 1 \
  --confirm-paid --preflight --out artifacts/scout-evidence-reader-eval
```

The revised 41-page worst-case reservation is $2.5236, within the existing
$2.60 evaluation ceiling. The full evaluation must wait for review of this
probe and separate authorization.
