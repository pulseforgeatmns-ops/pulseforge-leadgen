# MAX-P0-005 Package C — Closeout record

Documentation only. No implementation, migration, deployment, activation, worker, provider or external effect is introduced or authorized by this file.

| Item | Value |
|---|---|
| Pull request | #1171, branch `max-p0-005-package-c-graph-progression` |
| Baseline | `main` at `cfe874a46513578bb3ad475744adbeb1e400b952` (Packages A and B merged) |
| Approved implementation | `20ca29a4cfd623a1b7f5307c069cd44a891cb4c0` |
| Independent verdict | R1 `00f07f5`: REQUEST CHANGES. **C-R2 `20ca29a`: APPROVE** |
| Closeout | This file, the retained plan and the corrected traceability header, as one documentation-only commit on top of `20ca29a` |
| Merge commit, new `main`, ancestry check, hosted workflow run ids | Pull-request comment (not this file: recording them here would need another documentation-only commit) |

## 1. Original plan retained

`docs/MAX-P0-005-PACKAGE-C-IMPLEMENTATION-PLAN-ORIGINAL.pdf` is the original 26-page plan, dated Nov 29, 2026, committed byte-for-byte and never edited (SHA-256 `d7bd22586db5afd5101f834943f2dc59f0ea9eaa871e9bf77a83da08ed6944e6`).

* Section 7: acceptance criteria C-1…C-16.
* Section 8: behavioral test matrix (U-, S-, P-, V-, X-, R-, K-, T-, H- ids).
* Section 10: decisions U1–U10 and risks K1–K13.

Everything below distinguishes what the plan required from what was later approved. Where this closeout and the plan differ, §4 says which later approval made the difference. Nothing in the plan was rewritten to match the build.

## 2. Independent acceptance

**R1 (`00f07f5`, REQUEST CHANGES).** Two blocking findings and four non-blocking.

* F-1 (blocking): `maxChildren` was applied as a lifetime child cap, so a plan at its `maxChildren` ceiling could not be corrected.
* F-2 (blocking): the verifier's `awaiting_verification` predecessor exception was keyed on role alone and was not ordered.
* F-3 to F-6 (non-blocking): F-3 verifier exception edge handling and pure/SQL-only diamond coverage; F-4 root aggregation treats every effective step as required; F-5 the C-1 golden log pins SQL text, not behaviour; F-6 mutant M62 is killed only at unit level.
* The review also found the deadline-versus-verdict defect (V1), which the R2 deadline fix addresses.

**C-R2 (`20ca29a`, APPROVE).** F-1, F-2 and V1 are closed. Reproduced results, all on PostgreSQL 16.15 (the review environment had no PostgreSQL 18):

| Check | Result |
|---|---|
| F-1, F-2 and deadline probes written by the reviewer | Fail on `00f07f5`, pass on `20ca29a` |
| `npm run test:max:reliability-core` on a clean tree | 402/402, 0 skipped |
| All Package C test files | 120/120 |
| Mutation sweep M64 and M68–M95 against a green 20-suite baseline | 28/28 applicable killed; M80 and M03 retired as equivalent |
| Reviewer-authored mutants E1–E8 | E1, E3, E5, E6, E7 killed; E2, E4, E8 survive (N-3) |
| Migration probe: R1's C2 (guard r2) then R2's C2 (r3) | stale detected by both inspectors; upgrade applies; re-apply idempotent; the previously refused correction succeeds |
| Crash harness extended to a deadline-verdict scenario (44 statements) and a verifier-verdict scenario (54 statements) | atomic and convergent at every boundary, terminate and sigkill (one transient harness assertion failure under machine load: N-5) |
| Concurrent verdicts plus `recoverExpired` past a task deadline | exactly one transition to `escalated`, zero `objective_verdict_applied` events |

Implementer-reported, not re-run by the reviewer: 3214 unit tests passing with one existing TODO, 20/20 fixtures, 33/33 attention tests, 52/52 applicable mutants M43–M95. The four hosted workflows on `20ca29a` (PostgreSQL 18 Reliability, PR CI, Identity workflow safety, Anchor service portal safety) were reported successful on the exact candidate and are listed with their run ids in the pull-request comment. The reviewer could not read them.

## 3. Acceptance status against the original identifiers

The matrix with evidence is `docs/MAX-P0-005-PACKAGE-C-TRACEABILITY.md` §3, using the plan's own identifiers. Summary at `20ca29a`: C-1 to C-14 and C-16 met (C-1 in its revised form, §4); C-15 hosted PostgreSQL 18 evidence is the exact-candidate runs reported externally and, for the closeout head, the pull-request comment.

## 4. Original requirements versus later approved changes

### 4.1 Rulings U1–U10 (plan section 10), as approved

| Ruling | Approved content |
|---|---|
| U1 | Administered, unleased objective roots with transactional locking and fencing. |
| U2 | Objective roots are excluded from every worker ownership acquisition path. |
| U3 | Optional dependency semantics at the store and database layers; the v1 production plan stays required-edges-only. |
| U4 | Dead branches are cancelled only after corrective eligibility has been resolved. |
| U5 | Append-only supersession on the existing durable task graph: no second graph, no cloned downstream tasks. |
| U6 | Definitive failure is distinguished from unresolved or ambiguous outcomes, which escalate. |
| U7 | Empty production verifier registry; synthetic fixture evidence cannot establish verified completion. |
| U8 | Active, effective and lifetime children are separate. `maxChildren` limits active non-terminal children. The lifetime ceiling is `maxSteps + maxReplans`, verifier tasks included. Cumulative `maxReplans` is enforced independently. |
| U9 | Closed, trusted failure classifications; unknown or untrusted classifications escalate. |
| U10 | D9 remediation remains a separate mandatory requirement before consolidated P0-005 acceptance. |

### 4.2 The five approved architectural safeguards

1. Correction eligibility is resolved before irreversible downstream cancellation; dependency readiness and root aggregation use the same effective-step resolution.
2. Verdict sources are authenticated and bound to the exact tenant, objective, task and evidence.
3. Correction children are validated independently on replay: identity, authority, lineage, acyclicity and all bounds.
4. Feature flags disable autonomous activity, not the safety invariants of persisted graphs.
5. Specialist-reported failure classifications are not independently authoritative.

### 4.3 Differences from the plan text

| Area | Plan (original) | As built (later approval) | Approval |
|---|---|---|---|
| C-1 | Non-objective tasks execute the same statements as `cfe874a` | Statement-for-statement identity is impossible once the root is administered. Replaced by a golden baseline log in which every approved addition is enumerated and pinned | U1; R1 |
| C-2, R-4 | An `awaiting_verification` dependency never promotes | One exception: the canonical objective verifier, on a required edge to a step of its own root, is promotable while that predecessor is only reported. It cannot be verified until the predecessor is verified, and a verifier report older than a predecessor's verification is refused (`objective_verifier_stale`) | Original specification (as recorded in the traceability doc), narrowed to the canonical verifier by C-R2 F-2 |
| C-8, U8 | Active children never above `maxChildren`; total never above `maxSteps + maxReplans` | R1 built `maxChildren` as a lifetime cap. C-R2 F-1 restored the plan's meaning in pure eligibility, the store, replay and DB guard r3 | C-R2 F-1 |
| C-9 | A passed task deadline escalates an `awaiting_verification` task | A verdict arriving after the deadline now escalates before any source runs. The deadline is rechecked at verdict application only after N-1 is closed in Package D | C-R2 V1 (approved); N-1 |
| C-15 | Run id, job id and annotation recorded in the traceability file | Recorded in the pull-request comment, to avoid a documentation-only SHA cycle | Closeout approval |
| Child guard | Guard `r2` (PR-C5) | Guard `r3`: the C2 migration was edited in place (Package C was unmerged and unmigrated in production) | C-R2, conditional approval; see §6 |
| Verification attempts | Pending verdicts never exceed `maxAttempts` | Durably enforced from `objective_verification_error` events, with an optional caller `attemptKey` | R1-A |
| Replans | Corrections at most `maxReplans` | Also enforced as a durable count under the root lock, including zero | R1-B |

## 5. Preserved without change

* **D9** (the Package A `providerPolicy` getter race) stays open. `ObjectiveContract.js` is untouched and pinned by test `C-S3`. Package C acceptance does not waive it. By U10, D9 is fixed in a separate, small Package A remediation before consolidated P0-005 acceptance.
* **D13** (the deferred-findings register) stays complete and intact in `docs/MAX-P0-005-PACKAGE-B-TRACEABILITY.md` §5. Package C acceptance does not waive, close or alter any D13 item. The Package C pins (`C-S1`, `C-S3`, `C-S7`) pass.
* Production authorizer default-deny, empty production verifier, empty production classification and correction-budget registries, both feature flags default-off, `claim()` caller-free pin, and no startup migration.
* Package A files, `ObjectiveTaskAdmission.js`, mission and outbound code, workers and schedulers are untouched.

## 6. Migration compatibility requirement

The Package C migrations are operator-applied only, in the order Package B, then `2026-12-02-…-graph-progression.sql` (C1), then `2026-12-03-…-corrections.sql` (C2). The C2 migration was edited in place from guard `r2` to `r3`.

**Any environment that previously applied C2 at guard `r2` (for example a development or staging database built from an R1 candidate) must re-apply the updated C2 migration and pass schema readiness before activation.** Re-applying is idempotent. Until then both inspectors report `trigger_stale:max_p005_objective_child_guard` and the store fails closed on admission and corrections. There is no migration-history table for these files, so this requirement is procedural and must be part of the activation checklist. The repository has no record of any environment that used `r2`; production is not migrated.

## 7. Findings register

| ID | Finding | Disposition |
|---|---|---|
| N-1 | The verdict deadline is checked once, before the verdict source runs. The completion `UPDATE` has no deadline predicate, so a source that runs across the deadline can complete the task | **Mandatory Package D closure.** Recheck the deadline at successful verdict application. The deadline is not redefined as attempt-start authorization |
| N-2 | Replaying a deadline-escalated verdict returns `durable_task_state_conflict`, not the original `deadlineExceeded` result | Package D deadline-escalation replay consistency |
| N-3 | Three reviewer mutants survive, all defence-in-depth: E2 (DB guard terminal-state list omitting `escalated`), E4 (pure verifier exception not limited to a step of the same root; the SQL twin is killed by M73), E8 (replay `correction_replan_limit` masked by the lifetime check, so the replan half of the X11 retarget is not isolated) | Preserved for consolidated acceptance |
| N-4 | Committed crash and seeded matrices have no verifier-verdict or deadline-verdict scenario | Preserve the independent deadline-verdict and verifier-verdict crash scenarios (44 and 54 statements, terminate and sigkill) as permanent regression coverage |
| N-5 | The sigkill crash assertion that no transaction is left `idle in transaction` is load-sensitive (it failed under concurrent load and passed on a quiet machine) | Stabilize before consolidated acceptance |
| N-6 | The traceability doc described C-1…C-16 as not the plan's identifiers | **Resolved in this closeout**: identifiers restored to plan section 7, plan retained, rulings recorded |
| F-3, F-4, F-6 | Diamond and optional-edge behaviour is covered at pure and SQL level only; root aggregation treats every effective step as required (consistent with U3, since v1 plans are required-edges-only); mutant M62 is killed at unit level only | Unchanged R1 non-blocking notes; revisit when a plan can express optional edges |

### Package D/E integration requirement: stale-verifier recovery

A verifier whose report predates the current verification of a required predecessor (for example the predecessor was contradicted, corrected and re-verified after the verifier reported) is refused with `objective_verifier_stale`. Nothing changes state and no verification attempt is consumed. Today the objective cannot repair this in-band: the verifier cannot be re-run or corrected while `awaiting_verification`, and the only exit is escalation at the verifier's task deadline or the objective deadline. That bound is safe but slow.

Packages D and E must define an in-band recovery (for example, re-report after the predecessor is verified, or supersede the verifier) before verifiers are enabled in production. The stale refusal must not be weakened, and deadline escalation must remain effective.

## 8. Deferred-findings register (consolidated)

| Owner | Item |
|---|---|
| Package A remediation (U10) | D9 |
| Consolidated acceptance | D13 register (complete, in Package B traceability §5); N-3; N-5 |
| Package D | N-1 (mandatory); N-2; verifier registry and evidence reads; N-4 coverage becomes permanent |
| Package D/E | Stale-verifier recovery |
| Package E | Driver, claim loop, dispatch, wake consumption, cancelled-root wake eligibility (D13), transient-retry classification |
| Package F | Budget reservation and settlement, correction spend; the correction gate stays default-deny |
| Package G | Status projection, CLI, runbook, release artifacts |
| Activation checklist | §6 migration re-apply requirement; PostgreSQL 18 evidence on the final head |

## 9. Authorization boundary

Package C merges default-off. No production deployment, migration, activation, worker enablement, provider authorization or external effect is authorized by this closeout or by the merge. Package D requires its own separate implementation authorization.
