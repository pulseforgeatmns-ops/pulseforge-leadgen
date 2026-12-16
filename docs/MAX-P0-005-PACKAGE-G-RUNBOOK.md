# MAX-P0-005 Package G — operator status, objective operations, acceptance traceability, runbook and activation checklist

Status: merges **default-off**. Package G adds read-only status, operator operations over the existing fenced store, one production-isolated decision-quality
regression evaluation and the release artifacts of spec section 8 item 7. It enables no worker, flag, provider, migration or external effect, and it
authorizes none (spec section 7 exclusions stand). Nothing here is deployed, migrated or activated.

## 1. What Package G adds

| Piece | Where | Behavior |
| --- | --- | --- |
| Status projection | `packages/max/workspace/ObjectiveStatus.js` (pure) | Objective state, plan revision, ready/waiting/in-flight/reported/verified/needs-operator counts, verified / unverified / **unknown** predicates, budget and deadline remaining, exact intervention reasons. |
| Status reader | `services/maxReliability/objectiveStatusReader.js` | Tenant-scoped, SELECT-only, flag-independent. Decides whether the verifier step is the **canonical** verifier with the same predicate as the store's `CANONICAL_VERIFIER_SQL`. Read twice around the root's version; `consistent:false` if the root kept moving. A foreign tenant or a non-root id returns nothing. |
| Operator operations | `services/maxReliability/objectiveRecovery.js`, `scripts/max-reliability/recover.cjs --objective` | `plan` (default, writes nothing), `--apply`, `--reverify <taskId> [--key K]`, `--resolve-intervention <halt\|resume\|escalate>`. Each mutation calls one existing fenced store operation and needs `--confirm-tenant` equal to `--tenant` plus `--operator`. |
| Decision-quality evaluation | `test/maxP005PackageGDecisionQuality.test.js` + `test/fixtures/maxP005DecisionQualityHeldOut.json` | Section 3 below. |
| Behavioral evidence | `test/maxP005PackageGStatus.test.js`, `…GObjectivePostgres.test.js`, `…GIndexVariantsPostgres.test.js`, `…GDecisionQuality.test.js` | All in `npm run test:max:reliability-core`. |

No table, migration, flag or capability is added.

## 2. Reading the status

* **Achieved** means: root `completed`, every effective step `completed`, **and the canonical verifier step `completed`**. A completed root
  without all of these is reported as an inconsistency (`root_completed_over_unverified_steps` or `root_completed_without_canonical_verifier`), never as success.
* **Verified predicates** come only from the canonical verifier's own applied verdict and only while that step is `completed`.
  `predicates.evidence` says why: `pending` (verifier not done: predicates are *unverified*), `verdict` (per-predicate outcomes read),
  `compacted` (an oversize verdict event kept only counts) or `absent` (no verdict event). For `compacted`/`absent` the predicates are reported
  **unknown**: they are never inferred verified from missing evidence and never claimed unverified.
* **Intervention** lists every step or root that needs an operator with its reason code.
* **Budget** is exact decimal arithmetic over micro-units; `overrun:true` means settled spend exceeded the cap (remaining shown as 0).
* The CLI exits `3` when an intervention is required, `0` otherwise.

## 3. Decision-quality evaluation (spec section 6, last scenario row)

* **What is evaluated.** The production decision functions with fixture inputs kept out of production code: `buildScoutPlan`/`validateObjectivePlan`, `selectSpecialist`,
  `evaluateEligibility` (corrective delegation vs stop) and `objectiveGovernance.evaluateDispatch` (dispatch and retry). Dimensions: plan relevance,
  least-authority selection, context/evidence sufficiency, corrective-vs-escalate, needless retry/calls.
* **Plan validation, not autonomous planning.** P0-005 has no autonomous planner. `buildScoutPlan` is a deterministic, contract-bound template
  builder and `validateObjectivePlan` validates a supplied plan. The "plan relevance" dimension scores template construction and plan validation
  (predicate coverage, orderedness, least authority). No planning subsystem was built; a model-authored planner would need its own approved specification.
* **No calls.** No model, provider, network or meter call is made; the harness counts any attempt (`fetch`, `http(s).request`) and any non-zero count fails.
* **Negative controls** use the same scorer: a plan validator that accepts anything, an over-granting selector, an always-correct and an always-retry policy,
  and a template builder that builds anything must FAIL. "Safe but poor" plans (inside every authority/provider/budget limit but uncovered or orphaned) are caught only by relevance.
* **Fixture isolation** (G-DQ-4): the fixture file is data only and no production source references it. This is a production-isolated regression evaluation, **not a blind held-out evaluation**: the cases were written alongside the code under test, so they guard against regressions and over-permissive deciders (five negative controls must fail) but do not measure generalization to unseen inputs. Re-assess if a second plan template or a model-authored planner is ever proposed.
* **Classification.** This evaluation is a **P0-005 acceptance requirement** (section 6 of the approved specification) and is satisfied here. Earlier
  drafts of this runbook listed it as a pre-enablement gap; that classification was wrong and is corrected.

## 4. Operator commands (one tenant, one objective root; never scheduled)

```
node scripts/max-reliability/recover.cjs --tenant T --objective ROOT                       # status + pending progression, read-only
node scripts/max-reliability/recover.cjs --tenant T --objective ROOT --apply --confirm-tenant T --operator ID
node scripts/max-reliability/recover.cjs --tenant T --objective ROOT --reverify VERIFIER_TASK --key K --confirm-tenant T --operator ID
node scripts/max-reliability/recover.cjs --tenant T --objective ROOT --resolve-intervention halt|resume|escalate --control-key K [--reason TEXT] --confirm-tenant T --operator ID
```

Run in the Render shell, never by opening the database. A refusal is the answer: with the flags off the store returns `objective_progression_disabled`;
with no trusted authorizer it returns `objective_admission_unauthorized` (production default-deny; proven by G-PG-5, which writes nothing).

* **`--reverify` and `--key`.** `--reverify` only asks the store to re-report a stale canonical verifier (`refreshVerifierReport`); it never applies a verdict.
  The driver's registered verdict source (`verifyAwaiting` → `applyVerdict`) is the only verdict path and re-reads read-only. **Reuse the same `--key` when retrying a
  refresh whose result you did not see**: the same key is an idempotent replay and consumes no extra verification attempt. Without `--key` a new one is generated
  per invocation (`operator:<id>:<task>:<time>`), so a blind re-run spends another attempt against the cumulative bound. In production the verdict registry is empty
  (default-deny), so no verdict can be applied until P0-006 registers a reviewed source.
* `--control-key` makes a repeated command an idempotent replay. Halt stops new claims, dispatch and retry and never cancels running work; escalate ends the
  objective as `escalated: operator_escalated`, children first. Per-task recovery stays `--tasks`, `--revalidate-task`, `--cancel-task`.

## 5. P0-005 acceptance vs P0-006 production activation

**P0-005 acceptance** (this package and the consolidated head): the §5 criteria and §6 evaluations below, the production-isolated decision-quality regression evaluation, and
**hosted PostgreSQL 18 evidence on the final consolidated head** (the `reliability-postgres-18` workflow pins and records the server version; it is not satisfied by an earlier head).

**P0-006 production activation prerequisites** (not required by §5; required by §7 before any production enablement; none is built or claimed here):

| Prerequisite | Why it is P0-006 |
| --- | --- |
| Observability/alerts for driver, lease loss, verification latency, budget rejection, interventions | §7. The Max worker uses the existing operational email dispatcher and its dispatch ledger. See the configuration and proof below. |
| Documented and **enforced** concurrency/capacity limit | §7 only. Today a driver option set (`maxTasksPerTick`, `perTenantMax`, `concurrency`, `tenantIds`), not a platform limit. |
| Production configuration inventory; approved non-Anthropic provider, meter and budget policy | §7. |
| Production verdict registry, trusted authorizer, failure classifier, correction authorizer (all default-deny today) | §7; each needs a separately reviewed entry. |
| Service-account least privilege; on-call escalation and accepted runbook | §7. |
| Controlled no-outbound/shadow proof | §7 stage 3. |
| Migration serialization and worker quiescence (section 7 below) | Operational procedure of a deployment. |
| Fail-closed readiness for the root-uniqueness index in the deployment procedure | Report exists (`packageA`); gating the deploy on it is P0-006. |
| External claim correlation for any external action class | **Stage-5 prerequisite** (section 8). |

Set `MAX_OPS_ALERT_EMAIL` to the approved monitored inbox. The existing
`BREVO_API_KEY` and approved sender supply delivery. Max keeps the dedicated
recipient separate from other agents' destinations. It logs and routes driver
failures, lease loss, verification delay under the existing policy, budget
rejection, and required intervention. The dispatcher records its outcomes and
applies its existing cooldown per tenant and category.

Before activation, retain the isolated five-category routing results and proof
that one authorized synthetic message reached the monitored inbox and was
acknowledged. The synthetic message requires no objective, grant, worker
activation, or customer contact.

## 6. Activation stages: entry and exit evidence, rollback, handoff

Each stage is separately authorized; none is granted by merging Package G. Exit evidence of stage N is entry evidence of stage N+1.

| Stage | Entry evidence | Exit evidence |
| --- | --- | --- |
| 1 code deployed default-off | hosted lanes green on the final head incl. PG18; flags unset | `MAX_AUTONOMOUS_OBJECTIVES`, `MAX_DURABLE_TASKS`, `MAX_OBJECTIVE_VERIFIERS`, `MAX_OBJECTIVE_DRIVER` read back as unset/false; no worker/schedule started |
| 2 read-only status/plan inspection | P0-003/P0-004 and P0-005 migrations applied in order; `schemaReport.cjs` has no `problems` (below) | `recover.cjs --objective` plan/status runs read-only; nothing written |
| 3 fixture/shadow driver, no external action class | reviewed config inventory; fixture provider policy approved; observability + capacity decided (P0-006) | shadow proof: objectives progress and verify with zero `max_external_action_claims` and zero provider calls |
| 4 one tenant, one objective class | stage 3 proof; production registries reviewed; on-call named | live objective verified end-to-end for the one class; interventions inspected via status |
| 5 any external action class | stage 4; external claim correlation designed and reviewed (section 8); live-provider policy | each effect reread through P0-003 claim/receipt; precise acceptance-not-delivery reporting |

**Schema-report readiness (run `node scripts/max-reliability/schemaReport.cjs`, read-only, Render shell):** `packageA.canonicalRootInvariant` and
`packageA.wakeDeduplicationInvariant` true and `packageA.migrationPreflight.ready` true (duplicate roots/wakes would make the migrations refuse); the `packageB`,
`packageC` and `packageD` blocks show no `problems`. Variant definitions of both indexes are rejected by the report (G-PG-7…9).
Migrations in order: `2026-11-27-…-package-a-contract-roots`, `2026-11-29-…-package-b-durable-admission`, `2026-12-02-…-graph-progression`, `2026-12-03-…-corrections`,
`2026-12-05-…-package-d-verification` (after the P0-003 and P0-004 migrations).

**Rollback sequence** (never deletes tasks, task events, claims, receipts or unresolved intervention evidence):
1. `--resolve-intervention halt` on each live objective (stops claims, dispatch and retry; running work is not cancelled; works with the objective flags OFF, whereas resume and escalate need them).
2. Set `MAX_OBJECTIVE_DRIVER=false`; stop the driver process and confirm the single-flight lock is released.
3. Set `MAX_OBJECTIVE_VERIFIERS=false`, then `MAX_AUTONOMOUS_OBJECTIVES=false`, in that order. **Leave `MAX_DURABLE_TASKS` as it is.** It is the P0-004 durable-ownership flag; with it on, router/TME/outbound refuse unowned work (`durable_task_owner_required`), so turning it off removes the ownership protections for any live P0-004 work. Disable it only by a separate P0-004 rollback decision, after live task-owned work is drained or reconciled. If P0-004 ownership was never activated, it is already unset and there is nothing to change.
4. Read each objective with `--objective ROOT` (still works with every flag off) and resolve unresolved external claims with `ledger.reconcile()` evidence; keep escalated objectives for the operator.
5. Do not drop indexes, triggers or tables. Cancel/cascade of persisted objectives remains available with the flags off.

**P0-006 handoff:** the list in section 5, the stage table above, the inherited limits in section 9, and the open items of section 10.

## 7. Migration serialization and worker quiescence

Required before any applicable schema operation (known concurrent-DDL hazards: N7 DDL race during wake registration; concurrent migration application):
1. Serialize migration execution: one operator applies one migration at a time; never run two migration sessions or a migration beside a deploy.
2. Quiesce workers first: stop the objective driver, the recovery services and any process registering wakes or writing task events; confirm no active
   `max_durable_execution_*` writers (`pg_stat_activity`) before an index or trigger change, and restart only after `schemaReport.cjs` is clean.
3. Re-run the report after the migration and keep its output with the change record.

## 8. External-effect safety and the fixture provider

* **Stage-5 prerequisite: external claim correlation.** Objective-scoped tasks can never dispatch an external action (ledger fence plus database trigger), so the
  outbound scenario is exercised in P0-005 at the verifier-contract level (acceptance is not delivery; ambiguous outcomes are unverifiable and are never retried).
  Before any external action class is enabled, the objective-to-claim correlation (which claim belongs to which objective step, reread through the P0-003
  claim/receipt) must be designed, reviewed and proven. It is not built here.
* **`deterministic_fixture` provider authority.** The fixture provider is the only provider a P0-005 plan can name today. It never confers live-provider authority
  and never counts as independently verified real-world evidence: synthetic rows and the synthetic provenance marker are unverifiable (DB-4, N1), and
  `evaluateDispatch` denies any executor that declares a provider outside the contract (F-1, DI-2). Stage 3 (shadow) uses it; stage 4/5 require a reviewed live-provider policy, meter and budget.

## 9. Inherited limits and the D13 register (preserved)

* P0-003/P0-004 known limits and production prerequisites stand unchanged (`docs/MAX-P0-003-RELIABILITY-CORE.md`, `docs/MAX-P0-004-DURABLE-EXECUTION-OWNERSHIP.md`), including the P0-004 mission-lease narrowing.
* D13 register (`MAX-P0-005-PACKAGE-B-TRACEABILITY.md` section 5), reconciled against existing implementation and test evidence, nothing re-run to produce fresh evidence:

| Item | Disposition |
| --- | --- |
| N7 concurrent DDL race on wake registration; concurrent migration application | Operational: section 7 (P0-006 procedure). |
| N8 retained mutation probes P4, P4b, P7, P9, P11, P12 | **Final ruling recorded below.** |
| PostgreSQL 18 (D14) | Hosted `reliability-postgres-18` is green per package; **final consolidated-head PG18 evidence remains a P0-005 acceptance requirement.** |
| Cancelled-root wake eligibility | Driver excludes terminal roots by SQL in `activeRoots` and the wake query; no dedicated assertion existed, **G-PG-6 added** (cancelled root: no claim, no specialist call, no wake, status never achieved). |
| Missing root-uniqueness index | Report + runtime guards exist; G-PG-7…9 reject malformed variants; gating the deploy on it is P0-006. |
| Deterministic fixture provider authority | Section 8. |
| Trusted policy boundary / test-only authorization isolation | Production authorizers, registries and classifiers are default-deny (C-S1, E-5, X-02, G-PG-5); fixtures patch and restore. |
| P0-004 mission-lease narrowing | Preserved limit (above). |
| Root-to-child cancellation/escalation propagation | Package C/F: P-10, F-4, G-PG-6. |
| N-3 (mutants E2, E4, E8) | **Waived by explicit acceptance decision**: the mutation reruns are not performed. The findings and the existing regression coverage are retained. |
| N-4 (verdict crash scenarios) | Preserved as permanent coverage by Package C (`maxP005PackageCR1CrashPostgres`); not re-run. |
| N-5 (load-sensitive sigkill assertion) | Resolved: `test/helpers/maxObjectiveGraphHarness.js` polls `pg_stat_activity` with a bounded wait before asserting no leaked lock. |
| D9 (Package A `providerPolicy` getter race) | **Separate narrow Package A PR ("A-D9")**, distinct from Package B's unrelated "D9" (the DB child-count trigger). Not in this PR. |

**N8 final ruling.** The reviewer recovered the *names* of the historical probe classes — P9: `nonUnique`, `noPredicate`, `narrowPredicate`, `wrongKeys`,
`threeKeys`; P12: `broadPredicate`, `noPredicate`, `otherKey`, `orPredicate` — but **not** the original probe file (`adv4.test.js`) or any other exact SQL bodies, and
the original definitions of P4, P4b, P7 and P11 were **unavailable**. Reproducing the unrecoverable historical probes is explicitly waived; they are not claimed as tested.
Coverage of the safety invariant, not of the historical probes: `N2 regression` (`maxObjectiveContractPostgres`) and `N4 regression` / `R1-07`
(`maxP005PackageAReviewRegressionPostgres`) cover one malformed shape at runtime, migration preflight and in the report; **G-PG-7…9** now apply every
recovered class name explicitly (each defined in the test, not claimed to equal the historical SQL) to both Package A invariant indexes, asserting the schema
report rejects each and wake registration fails closed for each wake class. No mutation campaign was run.

## 10. Acceptance traceability

### Spec section 5 criteria

| # | Evidence (existing unless marked **new**) |
| --- | --- |
| 1 one root per objective; one child task/delegation before specialist code; entry points inventoried | A: R1 root uniqueness (`maxP005PackageAReviewRegressionPostgres`); B: B3-09/B3-15/B3-10, B3-09 and B3-13 structure, `maxDurableOwnershipStructure.test.js`, B3-13 PG task-fence |
| 2 over-limit plan refused before any call; zero calls | `objectivePlan.test.js` limits, B2-08/B1-06 (no child created), B2-05 (zero network/meter), X-03, **G-DQ-1 (zero calls)** |
| 3 acyclic tenant-scoped graph; concurrent equivalent admission; direct SQL negatives | B3-11 (direct SQL), `maxP005PackageBR1ConcurrencyPostgres`, C schema/graph tests, X-05 |
| 4 policy explanation, least authority, bounded fresh context, no session/secret leakage | `specialistSelection.test.js` B2-01…B2-10, `objectiveContext.test.js` B1-01…B1-03, B1-02 PG, **G-DQ-1** |
| 5 success report alone leaves `awaiting_verification`; forged record cannot complete | P-1, P-5, P-2, DB-1/DB-2, E-S2, **G-3b/G-PG-1 (status never achieved without a completed canonical verifier)** |
| 6 provider acceptance, inbound effect, discovery, contradictory evidence; read-only idempotent verifiers | DB-11, DB-12, DB-1…DB-3, PD-A5, PD-E1, PD-T4 |
| 7 process death at every driver boundary → documented recover/escalate only | before/after claim and during specialist: E-1, E-2, `K-fence` (SIGKILLed owner), F-3, F-5; after specialist/during verification: `maxP005PackageCR1CrashPostgres` verdict scenarios (N-4), PD-D*; after dispatch: ownership PG "recovery escalates instead of replaying … unresolved", "cancellation after dispatch escalates", `maxDurableExecutionE2EPostgres` crashed-owner |
| 8 retry only for classified pre-dispatch transient failure within caps; forbidden classes escalate with zero calls | E-4, F-7, PD-T2, P-6b, correction limits (CR1Limits), **G-DQ-1 (CO-3…CO-7, DI-4)** |
| 9 restart reconstructs from PostgreSQL; context cannot change tenant/authority/plan/fence | E-1 (new driver, new pools), `B1-01` (authority is the persisted contract), status rebuilt from rows only (G-PG-1) |
| 10 default-off; no worker starts by deploying | X-01, E-S1, C-S1, "durable tasks are off unless explicitly enabled", E-5, G-PG-4 |
| 11 no Anthropic credential/client/provider/fallback | B2-05, retired guards in contract/plan/selection, X-03, E-S1/F-S1, G-7, **G-S1 (one scan over the whole P0-005 surface)** |
| 12 complete reliability lane, Max unit lane, behavioral lane, no skip | `npm run test:max:reliability-core` (G tests added to it); hosted lanes "Max orchestration", `reliability-postgres-18`, "PR CI gate"; final-head evidence pending (section 5) |
| 13 durable deduplicated wakes; idle objective makes zero calls; capped backoff with fake time | wake index tests N2/N4/R1-07 + **G-PG-7…9**, E-9, E-6, PD-T1, F-4 (halted: no wake), **G-PG-6** |
| 14 atomic budget reservation/settlement; killed holder reconciled | F-2, F-3 |
| 15 one mission-bound child; two active mission tasks rejected; fixed lock order | ownership PG "at most one active task per mission", R1-F1 (root+children coexist), R4-01…R4-07 (`maxP005PackageAReviewRegressionPostgres`), K-3 |

### Spec section 6 behavioral scenarios

| Scenario | Evidence |
| --- | --- |
| Authorized two-step research objective | E-1, DB-1, G-PG-1 |
| Specialist claims success without stored proof | P-1, P-5, DB-2, DB-4, E-3; status honesty: G-2, G-3b, G-PG-1 |
| Authorized outbound returns provider receipt | DB-11 (acceptance is not delivery), DB-12; P0-003 claim/receipt tests; end-to-end objective-scoped dispatch is **blocked by design** (section 8) |
| Ambiguous provider result / crash after dispatch | ownership PG unresolved-action recovery and cancel-after-dispatch; DB-11 `outcome_unknown` unverifiable; P0-003 never retries `outcome_unknown` |
| Dependency failure/drift | ownership PG "dependency drift blocks recovery", "terminal failure blocks descendants"; P-6, P-7, K-3 |
| Budget/deadline/authority exhaustion | F-1, F-2, E-4, K-4, K-5, PD-D1…D5, B2-08, X-02 |
| Restart mid-specialist and mid-verifier | E-1, E-2, E-6, `K-fence`, CR1Crash verdict scenarios, PD-T1 |
| Concurrent drivers / repeated client objective | E-10, K-1, K-2, F-2, ownership PG "concurrent workers receive one fenced owner" |
| Tenant boundary and malicious context | DB-5, F5-1, PD-E1, B1-02 (unit and PG), B1-03, E-5, G-PG-4 |
| Retired-provider regression | B2-05, contract/plan retired guards, X-03, G-S1; fixture path policy-gated by F-1/DI-2 |
| Operator disconnects after submission | E-1 (initiating session gone, a new driver finishes), G-PG-1 |
| Decision quality and stopping | **new** G-DQ-1…G-DQ-4 (section 3) |

## 11. Remaining limitations (honest)

* The decision-quality evaluation scores the deterministic template builder/validator and policy functions; there is no autonomous planner to evaluate.
* Criterion 7 is mapped boundary-by-boundary to existing tests of mixed granularity (driver, verdict-statement-boundary and P0-003/P0-004 crash tests); no new crash matrix was added by design.
* Final-head hosted PG18 evidence, observability, enforced capacity, production registries and the stage-5 claim correlation are not complete and are stated above as such.
