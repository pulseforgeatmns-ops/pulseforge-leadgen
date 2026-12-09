# Paige Stage 1 interruption: read-only diagnosis and recovery boundary

## Known execution evidence

The operator-reported run captured slot 1 (`P2-01-R`, `gemini-3.1-flash-lite`): 300 input tokens, 116 output tokens, $0.000249 and 863 ms. Slot 2 (`P2-01-R`, `gemini-3.8-flash`) has pending reservation `1a339b32-a2dc-4952-a570-650cf51c58fa`. Two requests were reserved. The reported aggregate $0.0108465 is the first settled cost plus the second **reservation**, not evidence of a second provider charge. No 45-draft report exists.

The old runner's final catch printed `e.code || e.message`. Node's `TimeoutError` from `AbortSignal.timeout(60000)` has numeric code `23`; this is a strong explanation of the printed `23`, but the original output did not preserve the error name, stage, HTTP status or provider request ID. It cannot prove the exact failure cause. It is not an HTTP status: the old HTTP branch emitted `provider_http_<status>`. A timeout does not establish whether Google received, executed, or billed the request. Model-list availability does not establish generation success.

The original ledger records aggregate reserved/settled totals and pending IDs, not a per-request history, request-submission time, response status, provider request ID, or settled-request IDs. The capture has the first draft and usage; the second draft has no capture. The exact status and provider charge for slot 2 remain **unknown** until independent provider usage evidence or a sanitized transport trace establishes them. Aggregate billing data may be delayed or too coarse to establish a particular request's outcome.

## Read-only inspection

Run only in a shell with the original files mounted. The command below reads files and prints hashes and metadata, never drafts, raw provider responses, or credentials. The exit code is nonzero for inconsistencies. The new script is not available in the deployed service until separately approved and deployed.

```sh
cd /app && node benchmarks/paige/stage1-recovery.js --inspect
```

Before that deployment, this command reads only the two existing files and prints no bodies:

```sh
cd /app && node <<'NODE'
'use strict';
const fs = require('node:fs');
const crypto = require('node:crypto');
const dir = 'benchmarks/paige/runs/';
const sha = b => crypto.createHash('sha256').update(b).digest('hex');
try {
  const ledgerBytes = fs.readFileSync(dir + 'stage1-budget.json');
  const captureBytes = fs.readFileSync(dir + 'stage1-native-captures.jsonl');
  const ledger = JSON.parse(ledgerBytes);
  const lines = captureBytes.toString('utf8').split('\n');
  if (lines.at(-1) !== '') throw Error('incomplete_capture_line');
  lines.pop();
  const captures = lines.map((line, index) => {
    const row = JSON.parse(line);
    return {slot:index + 1, fixtureId:row.fixtureId, modelRequested:row.modelRequested,
      modelReturned:row.modelReturned, provider:row.provider,
      fixtureSha256:row.fixtureSha256, promptSha256:row.promptSha256,
      textSha256:sha(row.text || ''), usage:row.usage, usd:row.usd};
  });
  const report = {status:'read_only_snapshot', ledgerSha256:sha(ledgerBytes),
    captureSha256:sha(captureBytes), capturedCount:captures.length,
    captures, pending:ledger.pending, ledger:ledger.ledger,
    providerOutcome:'unknown', providerBilling:'unknown'};
  if (ledger.ledger.requests !== captures.length + ledger.pending.length) {
    report.status = 'incomplete'; report.issue = 'request_count_mismatch';
  }
  process.stdout.write(JSON.stringify(report, null, 2) + '\n');
  if (report.status === 'incomplete') process.exitCode = 2;
} catch (error) {
  process.stderr.write(JSON.stringify({status:'inspection_failed',code:error.message}) + '\n');
  process.exitCode = 2;
}
NODE
```

Treat the printed capture and ledger hashes as immutable baseline identifiers. Request an account-specific Google usage/billing review for the narrow time window and model, plus any available sanitized provider request ID and platform network timing. Do not interpret the absence of a billing line as proof that the request was not executed.

The patched inspector distinguishes a pending reservation (`providerOutcome: unknown`) from a response that the ledger indicates was settled but whose slot has no durable capture (`status: settled_capture_missing`, `providerOutcome: response_accounted_no_capture`). It derives the latter only when the single missing slot's token and cost deltas match the frozen model rate and caps. It reports no draft for that slot, returns a nonzero exit code, and still marks independent provider billing as unknown. Inconsistent ledger deltas remain `incomplete`.

## Continuation decision

The patch supplies a pure planner, not an execution switch. It refuses ambiguous artifacts and requires an explicit reconciliation outcome, evidence reference and approver. `unknown` keeps slot 2 unresolved and its full reservation charged. At most 43 further requests could be authorized under the original 45-request ceiling, yielding at most 44 captured drafts. No replay is allowed. A complete 45-draft set is impossible under that outcome without a separate request-limit authorization or recovery of the original provider output.

If independent evidence proves **the second request was never submitted**, an approved future continuation patch may create an append-only reconciliation journal and a new derived ledger, retaining the original files and their hashes. Only then can a new attempt for slot 2 be evaluated against the 45-request ceiling. A provider rejection, timeout, or missing billing entry alone is not proof of non-submission.

If the response succeeded but capture failed, recover the original output from an independently retained source if available. Do not regenerate it silently. If a provider response was billed but not captured, preserve the cost and missing slot in the audit.

Any continuation requires separate authorization for the deployment, ledger reconciliation, and each new paid request plan. The current approval covers only this read-only inspection and offline tests. Never clear the original pending ID, overwrite existing captures, auto-retry, or reset the ledger.
