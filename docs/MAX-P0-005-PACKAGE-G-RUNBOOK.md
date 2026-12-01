# MAX-P0-005 Package G — operator status, objective operations, runbook and activation checklist

Status: merges **default-off**. Package G adds read-only status and operator operations over the existing fenced store. It enables no worker,
flag, provider, migration or external effect, and it authorizes none (spec section 7 exclusions stand).

## 1. What Package G adds

| Piece | Where | Behavior |
| --- | --- | --- |
| Status projection | `packages/max/workspace/ObjectiveStatus.js` (pure) | Objective state, plan revision, ready/waiting/in-flight/reported/verified/needs-operator counts, verified vs unverified predicates, budget and deadline remaining, exact intervention reasons. |
| Status reader | `services/maxReliability/objectiveStatusReader.js` | Tenant-scoped, SELECT-only, flag-independent. Read twice around the root's version; `consistent:false` if the root kept moving. A foreign tenant or a non-root id returns nothing. |
| Operator operations | `services/maxReliability/objectiveRecovery.js`, `scripts/max-reliability/recover.cjs --objective` | `plan` (default, writes nothing), `--apply`, `--reverify <taskId>`, `--resolve-intervention <halt\|resume\|escalate>`. Each mutation calls one existing fenced store operation and needs `--confirm-tenant` equal to `--tenant` plus `--operator`. |
| Behavioral evidence | `test/maxP005PackageGStatus.test.js`, `test/maxP005PackageGObjectivePostgres.test.js` | In `npm run test:max:reliability-core`. |

No table, migration, flag or capability is added.

## 2. Reading the status

* **Achieved** means: root `completed` **and** every effective step `completed` (independently verified). Anything else prints "not achieved" or
  "NOT confirmed". A root that reads `completed` over unverified steps is reported as an inconsistency, never as success.
* **Verified predicates** come only from the verifier step's own applied verdict, and only while that step is `completed`.
* **Intervention** lists every step or root that needs an operator with its reason code (`budget_exhausted`, `lease_expired`,
  `verification_deadline_exceeded`, `governance_denied`, `operator_escalated`, `objective_halted`, `objective_deadline_passed`, …).
* **Budget** is exact decimal arithmetic over micro-units; `overrun:true` means settled spend exceeded the cap (remaining is shown as 0).
* The CLI exits `3` when an intervention is required, `0` otherwise.

## 3. Operator commands (one tenant, one objective root; never scheduled)

```
node scripts/max-reliability/recover.cjs --tenant T --objective ROOT                       # status + pending progression, read-only
node scripts/max-reliability/recover.cjs --tenant T --objective ROOT --apply --confirm-tenant T --operator ID
node scripts/max-reliability/recover.cjs --tenant T --objective ROOT --reverify VERIFIER_TASK --confirm-tenant T --operator ID [--key K]
node scripts/max-reliability/recover.cjs --tenant T --objective ROOT --resolve-intervention halt|resume|escalate --control-key K [--reason TEXT] --confirm-tenant T --operator ID
```

Run in the Render shell, never by opening the database. A refusal is the answer: with the flags off the store returns
`objective_progression_disabled`; with no trusted authorizer it returns `objective_admission_unauthorized` (production default-deny); a
verdict is never applied from the CLI (`--reverify` only re-reports a stale verifier, the driver's registered verdict source decides).
`--control-key` makes a repeated command an idempotent replay. Halt stops new claims, dispatch and retry and never cancels running work;
escalate ends the objective as `escalated: operator_escalated`, children first. Per-task recovery stays `--tasks`, `--revalidate-task`, `--cancel-task`.

## 4. Activation checklist (every box needs its own explicit approval; none is granted by merging Package G)

- [ ] P0-003 and P0-004 migrations verified by the read-only `schemaReport.cjs` (`node scripts/max-reliability/schemaReport.cjs`).
- [ ] P0-005 migrations applied in order and the report's `packageB`/`packageC`/`packageD` blocks show no `problems`:
      `2026-11-27-…-package-a-contract-roots`, `2026-11-29-…-package-b-durable-admission`, `2026-12-02-…-graph-progression`,
      `2026-12-03-…-corrections`, `2026-12-05-…-package-d-verification`. Rollback retention plan recorded (nothing is ever deleted).
- [ ] Hosted lanes green on the final head, including `reliability-postgres-18` (PostgreSQL 18 evidence on the final head).
- [ ] Reviewed production configuration inventory: `MAX_AUTONOMOUS_OBJECTIVES`, `MAX_DURABLE_TASKS`, `MAX_OBJECTIVE_VERIFIERS`, `MAX_OBJECTIVE_DRIVER` all unset/false until the stage below.
- [ ] Approved non-Anthropic provider, meter and budget policy. The production trusted authorizer, verdict registry, failure classifier and
      correction authorizer are default-deny; each needs a separately reviewed registry entry before any live objective can progress.
- [ ] On-call escalation owner and this runbook accepted; service account least privilege reviewed.
- [ ] Observability decided (see section 6: not built in Package G).
- [ ] Capacity limit documented (driver: `maxTasksPerTick`, `perTenantMax`, `concurrency`, `tenantIds` scoping) and a controlled no-outbound shadow proof captured.

Stages, each separately authorized, each with a rollback that only disables flags/driver: (1) code deployed default-off; (2) read-only
status/plan inspection (this package); (3) fixture/shadow driver with no external action class; (4) one enabled tenant and objective class;
(5) any external action class. Rollback never deletes tasks, task events, claims, receipts or unresolved intervention evidence.

## 5. Spec traceability

| Spec | Evidence |
| --- | --- |
| 3.8 status: state, plan revision, ready/blocked/in-flight counts, verified predicates, budget/deadline remaining, exact intervention reason | `ObjectiveStatus.js`; tests G-1…G-5, G-PG-1, G-PG-2 |
| 3.8 only independently verified `completed` is achieved | G-2, G-3, G-PG-1 |
| 3.8 CLI plan/apply/reverify/resolve with `--tenant`, `--confirm-tenant`, `--operator`; plan writes nothing | `objectiveRecovery.js`; G-6, G-PG-2, G-PG-3 |
| 3.8 resume derives from persisted state; context cannot resume an owner token | status is rebuilt from rows only; no owner token is read or accepted; G-7 |
| 6 tenant boundary | G-PG-4 |
| 6 operator disconnects after submission (driver progresses and verifies with no further request) | G-PG-1 (driver-only progression to verified completion) |
| 7 exclusions | G-7 (no provider/Anthropic path; only three existing fenced operations) |

## 6. Known gaps carried forward (not claimed by Package G)

* **Observability/alerts.** The driver emits `onAlert` events and durable `objective_driver_decision` events; no metrics/alert sink, dashboard or
  paging integration exists. Needed before stage 4.
* **Capacity limits** are driver options, not an enforced platform limit.
* **Held-out decision-quality evaluation** (spec section 6: plan relevance, least-authority choice, corrective delegation vs stop) is not
  implemented; Package G's scenarios are deterministic behavior checks. Needed before enabling anything beyond the fixture driver.
* **Reverify** re-reports a stale verifier; an operator-initiated independent verdict from the CLI is intentionally absent (no registry exists in production).
* Package E/F deferred notes in `MAX-P0-005-PACKAGE-C-CLOSEOUT.md` section 8 (N-3, N-5, D9) remain with consolidated acceptance.
