# ENG-LOOP-001: governed engineering loop

This is a standalone operator-side tool. It does not run from the production app, a cron job, or a release workflow. It never merges or deploys. The existing P0 freeze, PR checks, branch protection, review requirements, and Render release gate remain authoritative.

## Admission and rollout

Each future task needs a separate approved implementation specification. Put the exact specification, acceptance criteria, base revision, allowed file list, and deterministic verification commands in a JSON task manifest. The manifest contract is `ENG-LOOP-001/v1`. The target is fixed to `pulseforgeatmns-ops/pulseforge-leadgen` and `migration/render-current-main`. The operator signs the canonical task manifest with an Ed25519 private key kept outside the engineering loop environment. The runner receives only the public key. It rejects incomplete, altered, unsigned, or out of scope tasks and records rejections. It rechecks the live branch head against the signed revision before making a worktree.

Start with `shadow`: it validates admission, approval signature, and the live base revision. It makes no branch, model request, PR, merge, or deployment. Then use `run` on the same manifest. State lives outside the repository in `ENG_LOOP_STATE_DIR`; keep it on durable private storage and back it up. Do not put it in Git. Only one runner may own the state directory at a time. An interrupted run with an uncertain model charge or dirty worktree blocks until an operator reconciles it.

Example manifest shape:

```json
{
  "contract": "ENG-LOOP-001/v1",
  "id": "approved-task-id",
  "repository": "pulseforgeatmns-ops/pulseforge-leadgen",
  "baseBranch": "migration/render-current-main",
  "baseRevision": "40-character-commit-sha",
  "specification": "The complete approved implementation specification",
  "acceptanceCriteria": ["Specific observable condition"],
  "allowedFiles": ["path/to/authorized-file.js"],
  "checks": [["node", "--test", "test/specific.test.js"]],
  "approval": {
    "actor": "operator identity",
    "approvedAt": "2026-12-13T00:00:00Z",
    "signature": "base64 Ed25519 signature over the canonical manifest without signature"
  }
}
```

To create the signing payload, load the manifest without `approval.signature` and print `canonical(task)` from `scripts/engineering-loop/core.js` as UTF-8 bytes. Sign those exact bytes using the operator's Ed25519 private key. Store the public key in a PEM file and set `ENG_LOOP_APPROVAL_PUBLIC_KEY_FILE` to its path. The private key must never enter the runner, Docker container, repository, or model prompt.

```sh
ENG_LOOP_STATE_DIR=/private/durable/eng-loop \
ENG_LOOP_APPROVAL_PUBLIC_KEY_FILE=/private/operator-public.pem \
node scripts/engineering-loop/run.js shadow /private/task.json

ENG_LOOP_STATE_DIR=/private/durable/eng-loop \
ENG_LOOP_APPROVAL_PUBLIC_KEY_FILE=/private/operator-public.pem \
ENG_LOOP_ANTHROPIC_API_KEY=... \
NODE_USE_ENV_PROXY=1 \
node scripts/engineering-loop/run.js run /private/task.json
```

`run` requires Git, Docker, GitHub CLI access sufficient to create a branch and PR, and access to the Anthropic Messages API. The key stays on the host. The builder only returns a unified patch; it receives no command execution capability. Dependencies are installed in the isolated worktree with `npm ci --ignore-scripts` and a temporary cache, using an environment without API keys. Verification commands run in a nonroot, read-only, network-disabled Docker container with no credentials or production mounts. A check that cannot start fails verification. Only exact allowed paths can be patched. The loop permits one first implementation and at most two correction attempts.

## Cost and evidence

The budget ledger reserves a conservative upper bound before every model call, with UTC daily and Monday-to-Monday weekly ceilings of $5 and $25. The default lower-cost model is Claude Haiku 4.5. The reservation uses 1 input character per token plus the full 4,096 output token cap at deliberately high accounting rates of $10 and $50 per million tokens. It records returned token usage and estimated cost, but keeps the full reservation against the ceilings. Missing or uncertain usage blocks further calls until reconciled. Provider invoices remain the final billing record.

The task journal preserves the complete signed manifest and its digest, admission, branch, base and implementation commits, attempt count, failures, check output, model usage references, independent review result, recovery decisions, and PR URL. The PR body includes changed files, base revision, commit and check results. The loop only opens a PR after deterministic checks and independent model review pass. GitHub CI and required reviews then run under existing repository governance. A failed or blocked task has no PR creation path. No automatic next-task discovery is included; only explicitly submitted, signed manifests can start work.

## Recovery states and procedure

| Status | Meaning | Continuation |
| --- | --- | --- |
| `completed` | PR opened; terminal success | None |
| `rejected` | Admission rejected and recorded in `rejections.jsonl` | New signed task required |
| `failed` | Correction limit reached; terminal failure | None |
| `blocked` | Evidence or worktree is uncertain | Signed operator reconciliation required |
| `budget_exhausted` | Current UTC day or week lacks capacity | `run` rechecks the durable ledger; it resumes only when both ceilings permit |

For a blocked task, inspect the saved manifest and task journal under `ENG_LOOP_STATE_DIR/tasks`, the budget ledger, and any saved model response under `ENG_LOOP_STATE_DIR/responses`. Compare the uncertain request with the provider's usage or billing receipt. The operator must restore a dirty or unexpected worktree to its *recorded* clean commit before reconciliation; the runner never resets it. Confirm the live authorized base branch still points to the signed revision. If the response or charge cannot be established, keep the task blocked.

Create a separate Ed25519-signed reconciliation decision. Sign the canonical JSON without `signature` using the same operator key process as a task manifest. Example for an uncertain reservation with no saved response:

```json
{
  "action": "resume",
  "taskId": "approved-task-id",
  "taskDigest": "digest from the original task journal",
  "actor": "operator identity",
  "decidedAt": "current UTC timestamp after the block",
  "resolution": "authorize_new_request",
  "reservationId": "pending reservation ID",
  "chargeEvidence": { "receipt": "provider receipt reference", "chargedUsd": 0.12 },
  "signature": "base64 Ed25519 signature"
}
```

Use `resolution: "use_saved_response"` when the provider response artifact exists. Include `reservationId` and `chargeEvidence` if its ledger reservation is still pending; omit them if the ledger already settled the response. Use `resolution: "resume_checkpoint"` for a clean worktree block with no in-flight model call. A new model request after uncertain spend requires the explicit `authorize_new_request` decision and consumes an implementation attempt. It cannot exceed the two-correction limit. Charges remain in their original UTC periods, and reconciliation never refunds their reserved amount. Reusing a decision or altering the signed task is rejected.

For a blocked journal created before this recovery procedure, the signed decision may include `resumeStatus: "building"` or `"verifying"` when the journal lacks that field. `"verified"` is accepted only when the journal already contains an independent `verification_passed` event for the recorded commit. The original signed manifest is preserved from the supplied task only when its digest matches the journal. Missing reservation or response evidence still blocks continuation.

```sh
ENG_LOOP_STATE_DIR=/private/durable/eng-loop \
ENG_LOOP_APPROVAL_PUBLIC_KEY_FILE=/private/operator-public.pem \
node scripts/engineering-loop/run.js reconcile /private/task.json /private/decision.json

# After reconciliation succeeds, resume the same signed task.
ENG_LOOP_STATE_DIR=/private/durable/eng-loop \
ENG_LOOP_APPROVAL_PUBLIC_KEY_FILE=/private/operator-public.pem \
ENG_LOOP_ANTHROPIC_API_KEY=... NODE_USE_ENV_PROXY=1 \
node scripts/engineering-loop/run.js run /private/task.json
```

`reconcile` does not call a model, push, create a PR, merge, or deploy. It validates the signature, unchanged task digest, clean worktree HEAD, branch, ancestor relationship, and current base revision before changing task status. A provider response is saved before the ledger is settled, so an interrupted journal update can use the saved response without another model call. A saved builder response remains bound to its original prompt; a saved verifier response remains bound to the commit it reviewed. A reconciliation interrupted after the ledger update can be retried with the exact same signed decision without duplicating or refunding the charge. If a completed response was not saved, continuation is refused.

`run` rechecks available $5/day and $25/week capacity after a budget pause. A new UTC day alone does not override the weekly limit. No attempt or model request occurs while capacity is insufficient. A clean worktree whose HEAD matches the journal resumes; a committed patch not yet journaled moves to verification without reapplying it. A dirty worktree, unexpected commit, unresolved model reservation, changed base revision, or conflicting active task blocks execution. Never remove a live `.lock` directory.

## Validation record

`node --test test/engineeringLoop.test.js` covers signed admission, forged and forbidden manifests, uncertain charge reconciliation, response reuse, dirty and changed worktree rejection, daily and weekly budget rollover, the correction limit, idempotent recovery, shadow validation, an isolated branch, independent verification, and resume. The test uses synthetic approved tasks and mock model responses; it does not consume API spend or open a PR. CI evidence for this implementation is the PR's checks after it is opened.
