# MAX-P0-005 Package C — Graph Progression: Traceability and Rulings

Authoritative baseline: `cfe874a46513578bb3ad475744adbeb1e400b952` (Package B2 accepted).
Status: **candidate for independent acceptance review.** Not merged, not deployed, no migration applied to any environment, no worker, provider or external effect activated. Package D (verifier production) is not started.

## 1. Rulings recorded (operator approval of the Package C plan)

All recommendations U1–U10 are approved, subject to the five refinements below.

| Ruling | Implementation |
|---|---|
| **U1 administered, unleased objective root** (approved deviation from the original specification, which leased the root) | The root is created and advanced by the progression store only. `claim`/`claimTask` exclude objective roots (`NOT_ROOT_SQL`); the DB guard `max_p005_objective_progression_guard` (c1) refuses a root that is owned, leased, claimed, running, awaiting verification or carries a fence epoch. Ownership exclusion is therefore enforced in the store, the SQL claim predicates and the database. |
| **U5 append-only supersession** | Original plan, tasks and dependency edges are never rewritten. A correction is a new child plus a row in `max_p005_objective_supersessions` (immutable, truncate-guarded). The shared effective-step resolution (`max_p005_effective_task_id` in SQL, `effectiveTaskId` in JS) reroutes dependents. |
| Refinement 1 | Correction eligibility is resolved (`resolveCorrectionDecisions`) before any irreversible cancellation. Dependency evaluation, claim readiness and root aggregation share one effective-step resolution. A superseded historical failure does not block objective success (R-4). |
| Refinement 2 | `applyVerdict` takes a source **id** only. The store resolves the source from the trusted registry (`objectiveProgressionAuthority.resolveVerdictSource`, production registry empty = default-deny), runs it inside the transaction over a read-only reread and requires an exact binding to tenant, objective, root, task, result fingerprint and source. Direct completion of an objective task needs a tx-local capability GUC set only by that path (P-4, P-5, P-3). |
| Refinement 3 | `verifyAdmittedPlan` no longer merely excludes correction children: `verifyCorrections` validates chain/ordinals, deterministic identity, same root and tenant, unchanged specialist/scope/authority/deadline/retry, edges and requirement rows, delegation row, accepted event and selection, plus active and lifetime child limits including the verifier (R-8, R-9). Acyclicity and same-root/tenant supersession are DB-enforced (R-6). |
| Refinement 4 | Safety invariants key off the persisted objective scope, not the feature flags. With flags off, `progressObjective` refuses (autonomy) but `cancel` of a root still cascades, fencing and recovery remain (P-10). |
| Refinement 5 | `requestCorrection` consumes only the trusted classifier port (`classifyFailure`) and trusted budget gate (`authorizeCorrection`); a specialist-authored `resultRef.failureClass` is ignored (R-2). Untrusted/unknown classification ⇒ root `escalated` (P-6b); trusted non-correctable ⇒ `failed` (P-6). |

## 2. Package ownership boundaries

C: progression, verdict application, aggregation, cascade, correction. D: verifier production. E: driver/claims/wakes. F: budget gate implementation (Package C only defines the default-deny port). G: CLI/status. No second queue or state machine: the P0-004 task graph remains the sole execution graph.

## 3. Schema (operator migrations, never startup DDL)

* `2026-12-02-max-p0-005-package-c-graph-progression.sql` (C1, guard-version c1): preflights; `max_p005_objective_edge_requirements`, `max_p005_objective_supersessions`; unique one-verdict and one-correction-decision event indexes; `max_p005_effective_task_id`; progression, edge and supersession guards; immutability and truncate triggers.
* `2026-12-03-max-p0-005-package-c-corrections.sql` (C2): redefines `max_p005_objective_child_guard` as **r2**: after `objective_plan_admitted`, a child can only be inserted by an authorized correction (tx-local capability bound to the root id).
* Both schema inspectors are extended: `inspectObjectiveGraphInvariant` (store) and the `packageC` block of `scripts/max-reliability/schemaReport.cjs`; the report's package B block now pins per-trigger versions. Preflight counts for duplicate verdicts and correction decisions are reported.

## 4. Honest caveats

1. **Existing tests were re-premised, not weakened silently.** Package A/B tests that claimed an objective root now force the root fence by direct SQL under `session_replication_role='replica'` (`forceRootFence`, N12 case) or assert the root is unclaimable (`maxObjectiveContractPostgres`). The B-suite migration lists gained C1/C2.
2. **B2 child guard r1 → r2.** A schema with only B2 is now reported `trigger_stale:max_p005_objective_child_guard` until C1/C2 are applied (asserted in the R1 preflight test). Apply order: B → C1 → C2.
3. **Optional edges** are unreachable from the reviewed plan template; they are covered at the pure level and in synthetic replica-role graphs only.
4. A PG GUC reads as `''` (not NULL) after the transaction that set it ends; guards therefore compare with `IS DISTINCT FROM id::text` and never coalesce.
5. Local evidence is PostgreSQL 16 (disposable). **PostgreSQL 18 running-server evidence must come from the hosted workflow on the final SHA** (`MAX_P005_EXPECT_PG_MAJOR=18`, `MAX_P005_REQUIRE_EXPECTED_PG=1`); it is recorded in §6 once available.

## 5. Acceptance-criterion → test mapping

| Area | Tests |
|---|---|
| Reported ≠ verified; trusted, bound, idempotent verdicts | `maxP005PackageCProgressionPostgres` P-1…P-9 |
| Administered root; cascade; terminal root; flags-off safety | P-2, P-10…P-13 |
| Failure classification, correction authority, supersession, replay validation | `maxP005PackageCCorrectionPostgres` R-1…R-9 |
| Concurrency, lock order, deadlines, recovery, idempotence | `maxP005PackageCConcurrencyPostgres` K-1…K-6 |
| Schema inspectors (both), damage detection, migration idempotence | `maxP005PackageCSchemaPostgres` S-1…S-4 |
| Pure progression/verdict/correction logic; structure and no-bypass pins | `packages/max/tests/objectiveProgression.test.js`, `test/maxP005PackageCStructure.test.js` |
| Guard-removal mutants M43–M52 | `test/helpers/maxP005MutationChallenge.cjs` (see §6) |

## 6. Evidence

Code SHA under test: `d3dea3a` (this document is the only later change).

| Lane | Result |
|---|---|
| Local PG16 `test:max:reliability-core` | 328/328 |
| Local `test:max:unit` | 3209 tests, 3208 pass, 0 fail |
| Local `test:max:fixtures` / `test:max:attention:postgres` | 20/20 / 33/33 |
| Mutants M43–M52 (guard removal) | 10/10 killed; M48 and M51 first survived, tests P-12b and P-13 strengthened, both re-run killed |
| **Hosted PostgreSQL 18, running server** | `reliability-postgres-18` **success** on `d3dea3a`: `server_version=18.7 (Ubuntu 18.7-1.pgdg26.04+5) major=18 expected=18`, `MAX_P005_EXPECT_PG_MAJOR=18`, `MAX_P005_REQUIRE_EXPECTED_PG=1`; run https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/actions/runs/46338777069 |
| Hosted `Max orchestration` | success (run 46338777048) |
