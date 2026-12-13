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

The task journal records admission, branch, base and implementation commits, attempt count, failures, check output, model usage references, independent review result, and PR URL. The PR body includes changed files, base revision, commit and check results. The loop only opens a PR after deterministic checks and independent model review pass. GitHub CI and required reviews then run under existing repository governance. A failed or blocked task has no PR creation path. No automatic next-task discovery is included; only explicitly submitted, signed manifests can start work.

Recovery states are distinct. `completed`, `rejected`, and `failed` are terminal. `blocked` requires explicit operator reconciliation. `budget_exhausted` pauses until a new UTC budget period has enough capacity under both the $5 daily and $25 Monday-to-Monday weekly ceilings. Neither paused state is a success. Recovery never adds attempts or refunds reservations merely because a period changes.

Every admitted task retains its original canonical signed manifest and digest in the private state journal. A model call has a durable in-flight marker before the request and a durable response checkpoint before its output is applied. A response checkpoint is reused after interruption; an uncertain call is never automatically repeated. A committed patch not yet journaled moves to verification without reapplying it. Every resumed run rechecks the signed task, base revision, clean worktree and expected HEAD.

For `blocked`, inspect provider billing evidence, the ledger, journal, base revision and worktree. Resolve a dirty worktree or unexpected commit separately; reconciliation will reject either until the clean HEAD equals the recorded checkpoint. Prepare a private JSON decision with `operator`, `evidenceRef`, `modelResponseDisposition: "unavailable"` and one `reservations` entry per pending reservation. Use `"discarded"` only to explicitly discard a checkpointed response whose prompt binding no longer matches. Each reservation entry needs its existing `id`, `chargeOutcome` (`charged` or `not_charged`) and `evidenceRef`; charged entries also need `inputTokens` and `outputTokens`. Reconciliation retains the reservation and its conservative charge against the original UTC periods. It records the operator decision and timestamp, then discards the unavailable or mismatched response and uses a remaining correction attempt. Insufficient evidence leaves the task blocked.

```sh
ENG_LOOP_STATE_DIR=/private/durable/eng-loop \
ENG_LOOP_APPROVAL_PUBLIC_KEY_FILE=/private/operator-public.pem \
node scripts/engineering-loop/run.js reconcile /private/task.json /private/reconciliation.json
```

The reconciliation command does not create a PR, merge, deploy, change the signed task, alter the allowed files or acceptance criteria, or change P0 gates. A second reconciliation command cannot repeat a completed decision. Never remove a live `.lock` directory.

## Validation record

`node --test test/engineeringLoop.test.js` covers signed admission, forged and forbidden manifests, budget stops and rollover, shadow validation, an isolated branch, corrections, independent verification, operator reconciliation, uncertain charges, dirty worktrees, changed bases and idempotent resume. The test uses synthetic approved tasks and mock model responses; it consumes no live model spend and opens no PR. CI evidence is the PR's checks.
