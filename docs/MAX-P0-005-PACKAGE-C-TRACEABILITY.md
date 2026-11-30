# MAX-P0-005 Package C — Graph Progression: Traceability, Rulings and R1 Remediation

Authoritative baseline: `cfe874a46513578bb3ad475744adbeb1e400b952` (Package B2 accepted). Approved implementation: `20ca29a4cfd623a1b7f5307c069cd44a891cb4c0` (independent C-R2 acceptance review: **APPROVE**; the earlier R1 candidates `3a71771` and `00f07f5` were REQUEST CHANGES).
Status: **independently approved; closeout recorded in `docs/MAX-P0-005-PACKAGE-C-CLOSEOUT.md`.** The original plan is retained unmodified as `docs/MAX-P0-005-PACKAGE-C-IMPLEMENTATION-PLAN-ORIGINAL.pdf`; its section 7 (C-1…C-16), section 8 (test matrix) and section 10 (U1–U10) are authoritative where this file does not record an approved later change. No migration is applied to any environment, and no worker, provider or external effect is activated. Package D (verifier production) is not started.

The merge commit, the final head's hosted workflow run ids (including the PostgreSQL 18 running-server evidence) and the run ids for `20ca29a` are reported in the pull-request comment, **not in this file**: recording a run id for the commit that contains it would require a further unvalidated documentation commit. (Plan C-15 asks for the run id in this file; recording it in the PR comment instead is an approved change, see the closeout §4.)

## 1. Rulings recorded (operator approval of the Package C plan)

All recommendations U1–U10 are approved, subject to the five refinements below.

| Ruling | Implementation |
|---|---|
| **U1 administered, unleased objective root** (approved deviation from the original specification, which leased the root) | The root is created and advanced by the progression store only. `claim`/`claimTask` exclude objective roots (`NOT_ROOT_SQL`); the DB guard `max_p005_objective_progression_guard` (c1) refuses a root that is owned, leased, claimed, running, awaiting verification or carries a fence epoch. |
| **U5 append-only supersession** | Original plan, tasks and edges are never rewritten. A correction is a new child plus a row in `max_p005_objective_supersessions` (immutable, truncate-guarded). One effective-step resolution (`max_p005_effective_task_id` SQL, `effectiveTaskId` JS) reroutes dependents. |
| Refinement 1 | Correction eligibility is resolved (`resolveCorrectionDecisions`) before any irreversible cancellation; dependency evaluation, claim readiness and root aggregation share one effective-step resolution. |
| Refinement 2 | `applyVerdict` takes a source **id** only; the store resolves the trusted source (default-deny registry, empty in production), runs it read-only in the transaction and requires exact tenant/objective/root/task/result/source binding. |
| Refinement 3 | `verifyAdmittedPlan` validates correction children independently (chain, deterministic identity, same root/tenant, unchanged specialist/scope/authority/deadline/retry, edges, delegation, selection, child limits including the verifier). |
| Refinement 4 | Safety invariants key off the persisted objective scope, not the flags: with flags off `progressObjective` refuses, `cancel` of a root still cascades, fencing/recovery remain. |
| Refinement 5 | `requestCorrection` consumes only the trusted classifier and budget ports; specialist-authored failure classes are ignored. Untrusted ⇒ root `escalated`; trusted non-correctable ⇒ `failed`. |

## 2. R1 remediation summary

| Work item | Change | Where |
|---|---|---|
| **R1-A** C-9 + forged replay | `verification.maxAttempts` is enforced from durable `objective_verification_error` events written under the root lock. Attempt identity = caller `attemptKey` when given (same key never consumes a second attempt; the recorded error is returned as a replay), otherwise each source run is one attempt. The Nth failed attempt escalates the task (`verification_attempts_exhausted`), never verifies it; recorded attempts already at the bound escalate without consulting the source. An identical verdict replay is validated against the persisted task: recorded transition, task state, evidence / result fingerprint, root, and that the source is **still trusted**; any mismatch is `objective_verdict_inconsistent` (a forged `objective_verdict_applied` event no longer yields `applied:true`). The awaiting_verification deadline path is unchanged. | `applyVerdict`, `durableExecutionOwnership.js` |
| **R1-B** C-8 | Eligibility also enforces `maxReplans` (including 0), counted from durable supersession rows under the root lock, and lifetime tasks ≤ `maxSteps + maxReplans` (verifier counted). Reasons `replan_limit_reached`, `task_limit_reached`. Existing `maxChildren`, retry, one-correction-per-step and authority checks preserved. | `ObjectiveCorrection.evaluateEligibility`, `requestCorrection`, `resolveCorrectionDecisions` |
| **R1-C** C-10, C-11 | Independent OS-process workers with their own pools; 200 seeded interleavings; SIGKILL and `pg_terminate_backend` at every statement boundary. | `test/helpers/maxObjectiveGraphWorker.cjs`, `…Harness.js`, `…R1SeededConcurrency…`, `…R1Crash…` |
| **R1-D** | B3-11 index coverage restored; C-1 statement-log comparison; C-2/3/5/6/7/12 tests. | see §4 |
| **R1-E** | This matrix; mutants M53–M67; all lanes; hosted CI on the final SHA. | §6–§7 |

Design notes a reviewer should confirm:
* `attemptKey` is optional and caller-supplied; without it every source run is an attempt (the conservative reading). A forged *error* event can only **reduce** the remaining attempts (fail-safe direction).
* (C-R2 F-1, supersedes the R1 note) `maxChildren` bounds ACTIVE (non-terminal) children only; the lifetime bound is `maxSteps + maxReplans` (verifier counted) and corrections are bounded by `maxReplans`. The R1 reading (a lifetime `maxChildren` cap) was stricter than the contract and made a plan at its `maxChildren` ceiling uncorrectable. Enforced identically in pure eligibility, transactional admission, the DB child guard (**r3**), the schema inspectors' pin and replay verification.
* The task-limit check (`lifetime ≤ maxSteps + maxReplans`) is defence in depth: through the store it is unreachable while the replan bound holds (children = plan steps + replans ≤ maxSteps + replansUsed). It is killed at the pure level (U-6, M62) and recorded as such in §6.
* The verifier-role step is promotable while its required predecessor is `awaiting_verification` (it must re-read the reported evidence — original specification §5). Non-verifier steps never are (D-C2, U-7).
* Hand-built graph shapes (diamond join, optional edge) are, by design, refused by the store's own replay verification (`verifyAdmittedPlan`, fail-closed), so they are exercised at the pure level (U-7…U-9) and at the SQL claim-readiness boundary (D-C5a, D-C6a/b) only. No production admission authority was expanded.

## 2a. C-R2 remediation (independent C-R1 review: REQUEST CHANGES)

| Item | Change | Evidence |
|---|---|---|
| **F-1** | `maxChildren` is the ACTIVE non-terminal child limit (reason `active_child_limit_reached`); `maxSteps + maxReplans` stays the lifetime bound. DB child guard `guard-version: r3` (C2 migration edited in place: it has not been applied anywhere); store inspector and `schemaReport.cjs` pin r3; replay checks `child_lifetime_limit`, `correction_replan_limit`, `child_active_limit`. | `maxP005PackageCR2ReviewRegressionPostgres` R2-A1…A4; unit U-3/U-10; mutants M68–M70, M80 |
| **F-2** | The `awaiting_verification` predecessor exception belongs to the **canonical verifier** only: objective scope, role `verifier`, specialist `max_objective_verifier`, child of this root, bound to the root's admitted `planFingerprint`, on a REQUIRED edge to an objective STEP of the same root. Identical in `evaluateDependencies` (pure), `READY_C_SQL` (claim) and the claim path used by recovery. `applyVerdict` refuses a verifier verdict while any required effective predecessor is unverified (`objective_verifier_predecessor_unverified`) or the verifier's report predates a predecessor's (`objective_verifier_stale`, no state change); replay of a verifier verdict re-checks predecessors (`objective_verdict_inconsistent`, `predecessor_unverified`). | R2-B1…B9; unit U-11; mutants M71–M78 |
| **V1** (additional finding, reviewer probe 3) | A verdict arriving after the task's deadline but before recovery no longer completes the task: it escalates with `verification_deadline_exceeded` before any source runs (`deadlineExceeded:true`). Not in the original R2 authorization text I was given; flagged for the reviewer. | R2-C1; mutant M79 |
| **Survivors** | Dedicated assertions for X05, X07, X08, X10 (maxRetries 1 and 2), X11 (retargeted to lifetime/replan replay), X12, X13, X14, X15 (re-anchored: `IF max_retries IS NULL OR NEW.ordinal > LEAST(3, max_retries) THEN`), X17, X20, X22, V01–V03; X01/X02/X04 boundaries are asserted by R2-B5/B7/B8 and U-11. | `maxP005PackageCR2SurvivorsPostgres`; mutants M81–M94 |

## 3. Acceptance matrix C-1 … C-16 (original identifiers, plan section 7)

> **Identifier provenance (N-6, resolved in the closeout).** C-1…C-16 below are the original acceptance identifiers of the approved Package C implementation plan, section 7, retained unmodified in `docs/MAX-P0-005-PACKAGE-C-IMPLEMENTATION-PLAN-ORIGINAL.pdf`; the plan's section 8 test matrix (U-, S-, P-, V-, X-, R-, K-, T-, H- ids) and section 10 rulings (U1–U10) are likewise original. The earlier statement in this file that these labels were an R1 rewrite and not the plan's identifiers was written without the plan in hand and is withdrawn: the identifiers and criteria titles match the plan. Where a row records an approved later change to a plan criterion, the closeout §4 separates it from the original requirement.
>
> Auxiliary index to the original *specification* §5 criteria (not the C-ids):
>
> | Spec §5 criterion | Package C evidence |
> |---|---|
> | 3 (acyclic tenant-scoped graph, no duplicate dispatch, direct-SQL cross-tenant/cycle refusals) | `maxP005PackageCSchemaPostgres`, D-C12, X04/X16 mutants, supersession guard S-X15/S-X17 |
> | 5 (success report ≠ completed; only a verifier reread completes; forged record cannot) | P-1…P-9, A-5…A-9, R2-B1…B9 |
> | 7 (process death at every boundary: documented recover/escalate only) | `maxP005PackageCR1CrashPostgres`, `…R1SeededConcurrencyPostgres` |
> | 10 (flags default-off; default-off behaviour compatible) | C-1 (revised) golden statement log, C-S1/C-S7 |
> | 12 (full reliability lane, no skipped PostgreSQL test) | `npm run test:max:reliability-core` |
> | 15 (fixed lock order, no deadlock, no fence bypass) | K-1…K-6, seeded concurrency, M-series mutants |
> | 1, 2, 4, 6, 8, 9, 11, 13, 14 | owned by Packages A/B/D/E/F, not Package C |

Legend: **Met** = demonstrated by committed tests on the final tree; **Met (revised)** = approved, documented deviation with equivalent or stronger evidence. Open findings that do not block acceptance (N-1…N-6, stale-verifier recovery) are registered in the closeout §7–§8.

| # | Criterion | Status | Evidence (committed tests) |
|---|---|---|---|
| C-1 | Default-off compatibility; unmodified suites; statement-log comparison | **Met (revised)** | Statement-for-statement identity is not achievable once the root is administered (U1: the claim query must exclude roots and tasks beneath a terminal root; Package C adds a schema probe and a family lookup). `maxP005PackageCC1LegacyStatementLogPostgres` runs a legacy lifecycle (accept, claim, start, heartbeat, checkpoint, report, verify, fail, cancel, cancelIfQueued, get/list/events, planRecovery, recoverExpired) with flags off against both the pre-Package-C and the Package C schema and shows: identical final states, and **after removing exactly the 6 enumerated additions + 2 enumerated in-statement rewrites + the pinned claim predicates, the statement log equals the golden baseline log captured from `cfe874a` statement for statement** (103 statements; candidate 119 / 116). Every INSERT/UPDATE/DELETE, transaction boundary and read is identical and ordered. Mutant M65 (changing legacy readiness SQL) is killed by it. Unmodified Package A/B/P0-004 suites pass except the re-premised tests in §5. |
| C-2 | Promotion exactly when required deps completed and optional terminal; never on awaiting_verification | **Met** | `D-C2` stepwise lifecycle matrix; P-1, P-2; pure U-7, U-8; claim-readiness D-C5a, D-C6b. The verifier-role exception is stated in §2. |
| C-3 | Idempotent progression, N-way concurrent identical passes, event equality | **Met** | `D-C3` (12 concurrent passes ≡ one pass, structural snapshot equality), K-1, K-6, the seeded harness's "two further passes change nothing" assertion on every one of 200 seeds. |
| C-4 | Reported ≠ verified | **Met** | P-1, P-3, P-4, P-5, P-8, P-9; R1-A A-5…A-9; harness invariant "a completed child has exactly one applied verdict" on every seed and crash boundary. |
| C-5 | Required propagation: chain and diamond; claim returns nothing | **Met** | Chain through the store `D-C5c`; diamond/join at pure level `U-7`, `U-9` and at SQL claim readiness `D-C5a` (see §2 note). |
| C-6 | Optional edges; DB refuses optional between non-objective tasks, cross-root, cross-tenant | **Met** | Pure `U-8`; claim readiness `D-C6a/b`; DB refusals `D-C6c` (non-objective, no capability, other root's capability, cross-root edge) with a positive control. |
| C-7 | Root-to-child cancellation per path; direct SQL refusal; stale owner `durable_task_fenced` | **Met** | `cancel` P-10; `cancelIfQueued` D-C7a; deadline recovery K-4/K-5; fail/verdict propagation P-6/P-7; stale owner after root cancel D-C7b and after SIGKILL + lease expiry K-fence; direct SQL D-C7c, P-11, P-12. |
| C-8 | Bounded correction: maxReplans per root (incl. 0), one per failed step, active ≤ maxChildren, total ≤ maxSteps+maxReplans, zero child rows + exact reason on denial, replay-after-correction | **Met** | `B-1…B-6` (zero, exact N, concurrent aggregate, lifetime including verifier, replay and tampered replay, store-level enforcement independent of the settle-time decision), U-6, R-1…R-9, seeded type 1/3. |
| C-9 | Verification bounds: pending verdicts ≤ maxAttempts; passed deadline escalates | **Met** | `A-1…A-9` (exact boundaries 1/2/3, replay semantics, concurrency, exhaustion, interrupted exhaustion, fabricated events), K-5, A-6; seeded type 2 asserts `errors ≤ maxAttempts` on every seed. |
| C-10 | Concurrency: two pools + OS processes, seeded, ≥200 interleavings, no 40P01, no leaked lock timeout, invariants, seed printed | **Met** | `maxP005PackageCR1SeededConcurrencyPostgres`: 200 seeds × 4 scenario types, 3 independent participants (parent pool + 2 OS processes with their own pools), operations: progression, verdict, correction, cancellation, recovery. Raw PostgreSQL error codes (40P01/55P03/23505…) fail the run. Reproduce one interleaving: `R1C_SEED_BASE=<n> R1C_SEEDS=1`. Competing outcomes demonstrated (§7.1). |
| C-11 | Crash/restart: SIGKILL and `pg_terminate_backend` at every boundary; no partial state; fresh process converges | **Met** | `maxP005PackageCR1CrashPostgres`: 5 operations × (SIGKILL + terminate) over **every statement boundary and the post-commit point** (§7.2); structural snapshot after the crash must equal exactly the pre-state or exactly the uninterrupted result; a fresh process then converges to the uninterrupted result; replay is a no-op; no leaked lock; plus owner SIGKILL → lease expiry → recovery → successor claim → stale owner fenced (K-fence). Mutant M66 (an interior COMMIT) is killed by it. |
| C-12 | Tenant isolation, composite-FK negatives | **Met** | `D-C12a` (catalog: composite tenant-scoped FKs), `D-C12b` (cross-tenant supersession refused; every public Package C call tenant-scoped), P-9, S-1. |
| C-13 | Ownership preserved: no second queue/worker/timer | **Met** | `maxP005PackageCStructure` C-S3, C-S6; the R1 workers are test-only processes; no production worker/timer added. |
| C-14 | Preservation: D9 byte-identical, D13, default-deny, no startup migration, flags default off | **Met** | C-S1 (empty registry), C-S3 (D9 contract file untouched), C-S7; operator-only migrations C1/C2, no migration added in R1; R1 adds no schema. |
| C-15 | Hosted PostgreSQL 18 on the exact final SHA with `server_version` annotation | **Reported at hand-off** | Workflow `reliability-postgres-18` (`MAX_P005_EXPECT_PG_MAJOR=18`, `MAX_P005_REQUIRE_EXPECTED_PG=1`) on the final SHA; run id and annotated `server_version` are in the PR comment (an approved change to the plan's "in the traceability file"; see the closeout §4). Local runs are PostgreSQL 16. |
| C-16 | Mutation challenge with computed statistic | **Met** | §6: M43–M67 **25/25 killed** (R1) and, after C-R2, M43–M95 **52/52 applicable killed** against a green 20-suite baseline; retired equivalents: M03 and M80 (replay active-child limit: unreachable once every correction supersedes a failed terminal step, so active children never exceed the plan's, which plan admission bounds by `maxChildren`; kept as defence in depth). |

## 4. R1-D test inventory

* `maxP005PackageBAdmissionPostgres` **B3-11b** — the unique delegation-binding index itself answers (BEFORE triggers disabled via replica role; asserts SQLSTATE `23505` and constraint `max_durable_execution_tasks_objective_step_delegation`). Restores the coverage lost when B3-11 was widened.
* `maxP005PackageCC1LegacyStatementLogPostgres` (C-1), `maxP005PackageCR1AcceptancePostgres` (D-C2, D-C3, D-C5a/c, D-C6a/b/c, D-C7a/b/c, D-C12a/b), `objectiveProgression.test.js` U-6…U-9.
* Regenerate the golden C-1 log: `git worktree add /tmp/base cfe874a…; ln -s $PWD/node_modules /tmp/base/node_modules; node test/helpers/c1Capture.cjs --tree /tmp/base --schema base`.

## 5. Re-premised existing tests (audit)

| Test | Change | Why it is legitimate |
|---|---|---|
| `maxObjectiveContractPostgres` | root now asserted **unclaimable** | U1: the root is administered; the stronger guarantee replaces "root is claimable". |
| `maxP005PackageAReviewRegressionPostgres` | `forceRootFence` replica-role SQL helper | The test needs a fenced root to exercise stale-fence logic; the claim path now refuses roots, so the shape is built under replica role. |
| `maxP005PackageBAdmissionPostgres` B3-11 | message regex widened to `/child limit exceeded|authorized correction/` | Package C's child guard r2 gives the more specific "authorized correction" reason once a plan is admitted. The lost index coverage is restored by **B3-11b**. |
| `…BR1AdmissionPostgres` N12 | 'claimed' case via `tamper` | Same as `forceRootFence`. |
| `…BR1SchemaPostgres` | preflight expects `trigger_stale:max_p005_objective_child_guard` on a B2-only schema, then C1/C2 → ok | The child guard moved r1→r2. |
| `…BStructure` | per-trigger version pins | Same. |

## 6. Mutation challenge (C-16)

Harness `test/helpers/maxP005MutationChallenge.cjs`: baseline of 18 suites must be green, each mutant is applied to a single anchor (anchor must occur exactly once), targeted suites run first, the full set only if it survives.

| Set | Result |
|---|---|
| M43–M52 (Package C guards) re-run against the green R1 baseline | **10/10 killed** |
| M53–M67 (R1: attempt cap, attemptKey, replay validation ×6, replan limit, task limit, fail-closed maxReplans, durable replan count, legacy statement log, atomicity, interrupted exhaustion) | **15/15 killed** |
| **Total M43–M67** | **25/25 killed**; infrastructure failures: none; invalid anchors: none |
| **C-R2 M68–M95** | 27 applicable (M80 retired as equivalent), **27/27 killed**; M64 re-anchored to `correctionLimits`. Whole sweep M43–M95: **52/52 applicable killed**, run on a scratch copy of the tree as a non-root user. |

First-run survivors, both investigated and fixed by strengthening tests (not by relaxing mutants): **M55** (replay task-state check) — redundant behind the evidence check, so A-7b forges events whose evidence and fingerprint *match* the task; **M64** (replan count inside `requestCorrection`) — shadowed by the settle-time decision, so B-6 removes that shadow under replica role and requires the store's own bound to answer. **M62** is killed only at the pure level (defence in depth, see §2). Equivalent mutants retired: M03 only (unchanged).

## 7. Concurrency and crash evidence (local PostgreSQL 16; hosted PG18 reported separately)

### 7.1 Seeded interleavings (C-10)
200 seeds (`R1C_SEED_BASE=1`), 3 participants, observed distinct competing outcomes (`type:rootState:observeState:supersessions → seeds`): verify-race — `t0:queued:completed:sup0` 27, `t0:cancelled:cancelled:sup0` 18, `t0:cancelled:completed:sup0` 5 (verdict beat cancel / cancel beat verdict); correction-race — `t1:queued:failed:sup1` 35, `t1:cancelled:failed:sup0` 14, `t1:cancelled:failed:sup1` 1; attempt-race — `t2:escalated:escalated:sup0` 36 (attempts exhausted), `t2:queued:completed:sup0` 14 (verified first); contradicted-vs-correct — `t3:queued:failed:sup1` 25, `t3:queued:failed:sup0` 9, `t3:cancelled:*` 16. The test asserts both sides of each race occurred.

### 7.2 Interruption matrix (C-11)
Statements per operation (= boundaries before each statement): verdict-verified 44, verdict-attempts-exhausted 49, verdict-contradicted-terminal 50, correction 46, cancel-root 19. SIGKILL: 45+50+51+47+20 = **213** interruptions (incl. post-commit); `pg_terminate_backend`: 44+49+50+46+19 = **208**. Every interruption: state equals pre-state or uninterrupted result; re-run in a fresh process converges; replay is a no-op. Rolled back vs committed at each boundary is printed (`R1K_SUMMARY`). Plus the owner-SIGKILL fencing scenario.

## 8. Local lanes (final tree, PostgreSQL 16 disposable)

| Lane | Result |
|---|---|
| `test:max:reliability-core` | **371/371** (was 328) |
| `test:max:unit` | 3213 tests, 3212 pass, 0 fail (1 pre-existing skip) |
| `test:max:fixtures` | 20/20 |
| `test:max:attention:postgres` | 33/33 |

## 9. Honest caveats

1. Local evidence is PostgreSQL 16; PostgreSQL 18 running-server evidence comes from the hosted workflow on the final SHA.
2. B2 child guard r1 → r3 (r2 in R1): a B2-only schema is reported `trigger_stale:max_p005_objective_child_guard` until C1/C2 are applied (order B → C1 → C2).
3. A PG GUC reads `''` after its transaction ends; guards compare with `IS DISTINCT FROM id::text`.
4. C-1 is met in the **revised** form documented above, which the original wording ("statement-for-statement identical") cannot satisfy under U1.
