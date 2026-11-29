# MAX-P0-005 Package B — Traceability and Architectural Rulings

Baseline: `314232a71c61179c1903289c041c35b9056fecf3` (Package A accepted and frozen).
Branch: `max-p0-005-package-b-b1-01`.
Status: **B1-01 only** (pure bounded plan). B1-02 and later assignments are not started and need approval.

## 1. Scope of B1-01

| In scope | Out of scope (explicitly not done) |
|---|---|
| `packages/max/objectiveOrchestration/ObjectivePlan.js` (pure) | SpecialistSelection, context assembler |
| `packages/max/tests/objectivePlan.test.js` | Migration, persistence, delegation execution |
| This document | Runtime integration, drivers, provider activation, Package C |

`ObjectiveContract.js` and every other Package A file are unmodified (`git diff 314232a -- packages/max/objectiveOrchestration/ObjectiveContract.js` is empty).
`ObjectivePlan.js` requires only `./ObjectiveContract` and `../specialistDelegation/Types`; it has no I/O, clock, timer, randomness, environment, `async` or database access (enforced by a source test and by running every entry point with `Date.now`/`Math.random` stubbed to throw).

## 2. Acceptance-criterion → test mapping

Tests live in `packages/max/tests/objectivePlan.test.js`; names carry the tag.

| Criterion | Behaviour | Tests |
|---|---|---|
| **B3-01** strict versioned schema | Unknown fields refused at plan, step, completion, step-input level; missing fields/types; `schemaVersion`, template, revision, tenant, objective, contract-binding mismatches | `B3-01 … validates and carries the contract binding`; `B3-01 strict schema…`; `B3-01 missing required fields…` |
| **B3-02** deterministic reviewed Scout template | observe → recommend → verify; identical inputs give identical plans; infeasible ceilings, missing specialist/provider, replan revision, stale/malformed context refused | `B3-02 the Scout template is deterministic…`; `B3-02 the template refuses…`; `B3-02 a plan built without context…` |
| **B3-03** canonical fingerprints | Unordered collections (steps, `dependsOn`, `coversPredicates`, `requiredPredicates`) reorder-stable; ranked evidence order preserved and fingerprint-significant; every semantic field changes the fingerprint; embedded fingerprint verified | `B3-03 R6 fingerprints ignore only…`; `B3-03 R6 meaningful ordering…`; `B3-03 R6 the builder preserves ranked evidence order…`; `B3-03 any semantic change…` |
| **B3-04** dependency validation / cycles; specialist, provider, authority restrictions | Unknown/self/duplicate/cyclic edges, orphan steps, verifier shape; closed capability policy, provider allow-lists (policy ∩ approved ∩ contract), authority ≤ `recommend`, action classes, Anthropic refusal, prototype tricks | `B3-04 dependency validation…`; `B3-04 steps the completion verifier…`; `B3-04 a dependent that expires…`; `B3-04 specialists, providers, authority and action classes…`; `B3-04 Anthropic can never appear…`; `B3-04 a hostile contract or plan…` |
| **B3-05** aggregate budget/retry limits, step/child ceilings, size, completion coverage | Per-dimension aggregate across all steps, exact-boundary and 1-micro-unit overrun; template never exceeds any cap; retries per step and aggregate; ceilings from contract only; refusal/attempt/replan counters; plan and step-input byte bounds; every success predicate covered | `B3-05 R1 budgets are enforced…`; `B3-05 the template never allocates…`; `B3-05 retry budgets…`; `B3-05 step and child ceilings…`; `B3-05 R2 planning limits…`; `B3-05 serialized size…`; `B3-05 every required completion predicate…` |
| **B3-06** deadlines, freshness, pure child derivation | Step ≤ objective deadline, passed deadline refused (new) / replayable (admitted), dependent ≥ dependency; freshness `0 ≤ age ≤ freshnessMs` with `0` never unlimited; derivation deterministic, dependency-ordered, tenant-bound, mission-less, validated, frozen, pure | `B3-06 step and objective deadlines…`; `B3-06 evidence freshness boundary…`; `B3-06 child derivation is pure…`; `B3-06 derived children are tenant-bound…`; `B3-06 derivation refuses…`; `B3-06 the same plan under a different contract…`; `B3-06 the module is pure…`; `B3-06 source has no I/O…` |

### Mandatory-refinement coverage in B1-01

| # | Refinement | B1-01 status |
|---|---|---|
| 1 | Aggregate per-dimension budget ceilings | **Done** — integer micro-unit aggregate per dimension (`B3-05 R1`) |
| 2 | Objective-specific limits not widened; initial/refusal/replan distinct | **Done** — `planningLimits`, `planningBudget` (`B3-05 R2`). Per-objective refusal limit `min(8, maxReplans+1)` is a proposal awaiting confirmation |
| 3 | Delegation guard resists removed/altered markers | **Deferred to PR-B2** (persistence/delegation; prohibited here) |
| 4 | Canonical replay returns the original admitted plan | **Partly** — `validate…{ replay:true }` never re-judges clock/freshness and `deriveChildTaskInputs` is a pure function of the admitted plan. Storage and retrieval are PR-B2 |
| 5 | Persistence entry points preserve trusted authorization | **Deferred to PR-B2**; this module accepts no authorizer, policy, context or resolution parameter that could grant authority |
| 6 | Canonicalization reorders only unordered collections | **Done** (`B3-03 R6`) |
| 7 | Migration preflight/verification of every invariant | **Deferred to PR-B2** |
| 8 | Admitted plan event holds the full canonical plan | **Prepared** — plan is a self-contained canonical object ≤ 32 KiB with an embedded verified fingerprint; persistence is PR-B2 |
| 9 | Preserve reliability suites, zero new failures | **Verified** for the unit lane (see §4); PG reliability lane unchanged and untouched |

## 3. Design rulings recorded

* **[APPROVED]** D1, D5, D7, D8, D9, D11 as proposed. **D14:** explicit PostgreSQL 18 validation is required before PR-B2 acceptance.
* **[RULED]** D2 (append-only root plan event, one authoritative plan), D3 (non-terminal refusal events, no executable children from refused plans, no unbounded replanning), D4 (fixture-only provider eligibility, explicit policy), D6 (`0` is not unlimited freshness), D10 (allowlisted context is candidate input, never authority), D12, R1 (root→child cancel/escalation propagation belongs to Package C).
* **B1-01 rulings made in code (for review):**
  1. A plan is a fully self-contained, canonical, contract-bound object; it contains no mutable context reference.
  2. Steps are an id-keyed set; their order is derived (topological, lexicographic tie-break), never trusted from input.
  3. Every plan step becomes one child task (so `maxChildren` bounds `steps.length`), all mission-less.
  4. The internal verifier (`max_objective:objective_verification`) uses no provider and `observe` authority; it is the single sink that must cover every success predicate and transitively depend on every other step.
  5. Replans are unsupported: `revision` must be `1`; `planningBudget(…, 'replan')` refuses.
  6. Child dependency edges are emitted as canonical `dependencyRefs` (logical keys). Task ids do not exist before acceptance; resolving refs to `dependencyTaskIds` is the atomic persistence step (PR-B2).
  7. Budgets are summed as integer micro-units (1e-6); values that are not multiples of 1e-6 are refused, so float drift can never admit an overrun.
  8. Provider text is scanned for Anthropic/Claude in structured fields only (template, specialist, capability, provider, kind). Free-text evidence references are data.

## 4. Verification

| Check | Result |
|---|---|
| Baseline unit lane at `314232a` (`node scripts/maxTestLanes.cjs unit`) | 2934 tests, 2933 pass, 0 fail, 0 skipped, 1 todo (pre-existing) |
| `objectivePlan.test.js` | 31 tests, 31 pass |
| Unit lane after change | 2965 tests (+31), 2964 pass, 0 fail, 0 skipped, 1 todo (same pre-existing todo); `objectiveContract.test.js` 8/8 |
| Mutation probes (20 guard removals, e.g. aggregate budget, cycle check, freshness-zero, refusal widening, tenant binding, evidence reordering) | 18 killed; 1 equivalent (authority ceiling is subsumed by the closed capability policy, kept as defence in depth); 1 dead check removed; 1 initial survivor (evidence order in the builder) exposed a missing test that was added |

## 5. Deferred findings register (D13) — preserved, not remediated here

* Package A N7: concurrent DDL race during wake registration (stable-schema constraint; quiesce workers during relevant index changes).
* Concurrent migration application race (serialize migration execution).
* N8: retained mutation probes P4, P4b, P7, P9, P11, P12 — strengthen permanent coverage before consolidated P0-005 acceptance.
* PostgreSQL 18 compatibility validation (D14 — required before PR-B2 acceptance).
* Cancelled-root wake eligibility (the driver must reject ineligible roots).
* Missing root-uniqueness index — fail-closed readiness before production activation.
* The deterministic fixture provider never confers live-provider authority and never counts as verified real-world evidence.
* Trusted policy boundary and test-only authorization isolation.
* P0-004 mission-lease narrowing.
* Root-to-child cancellation/escalation propagation (Package C).
* Existing P0-003/P0-004 known limits and production prerequisites.

## 6. Unresolved architectural issues for the next assignment

1. **Refusal limit derivation** `min(8, maxReplans + 1)` is a proposal; confirm or replace.
2. **`STEP_CAPABILITY_POLICY` overlaps B2's provider/specialist profile.** B2 SpecialistSelection should become the single source and this table should be derived from it, not duplicated.
3. **PR-B2 guard** needs an indexed lookup of task-by-delegation-id; `specialist_delegations` has no `task_id` column.
4. **PR-B2 migration/verification** must cover every new index and the narrow objective-child trigger (refinement 7).
5. **PostgreSQL 18 validation** (D14) before PR-B2 acceptance.
6. The internal verifier (`max_objective_verifier`, scope role `verifier`) is a declaration only and not a registry capability; how it is executed (Package C progression, Package D independent evidence verification, Package E driver) is undecided and must not be satisfied by a model or provider call. No synthetic verification result may constitute independently verified real-world evidence.
7. **Durable refusal identity/dedup** belongs to PR-B2; the refusal ceiling stays `min(8, maxReplans + 1)`.
8. **B1-02 must consolidate** capability/provider eligibility into one authoritative policy (see item 2).
9. The Postgres compatibility test `test/maxP005PackageBObjectivePlanPostgres.test.js` is not wired into a lane (package.json is out of R1 scope); wiring belongs to PR-B2.


## 7. B1-01-R1 remediation (F1, F5, F6, F9)

Starting commit `184604ba0f4060312f7bdfdf450e1d30ace5ce49`. Package A files and migrations are untouched. F2, F3, F4, F7 and F8 are intentionally not addressed here.

**Standing v1 rulings.** The template is all-required (optional-branch semantics deferred). `maxChildren` keeps its meaning of "maximum active children"; until Package C implements progression/concurrency, Package B v1 conservatively caps *total* materialized children at that limit (`planningLimits().childCeilingSemantics = 'total_materialized_children_v1_temporary'`). The refusal ceiling is unchanged.

| Finding | Change | Permanent tests |
|---|---|---|
| F1 verifier collides with Package A root predicate | Verifier child is `specialist='max_objective_verifier'`, `executionScope.role='verifier'`; other children use role `step`. `isRootShaped()` mirrors the Package A predicate; not in the capability registry, not approved by the contract, no provider/action authority. | `R1-F1` (3 unit tests); PG: `R1-F1 root, Scout children and verifier coexist`, `R1-F1 original representation still collides` |
| F5 completion coverage by specialist step | Only `kind='verification'` steps may declare coverage (`objective_plan_verification_authority`); verifier must be a verification step (`objective_plan_verifier_invalid`). Distinct codes make each guard independently testable. | `R1-F5`, updated `B3-05` |
| F6 template name not structure | `assertReviewedTemplateShape` enforces exactly observe -> recommend -> verify: capability, authority, provider, dependencies, coverage, zero verifier budget/retry, verifier binding (`objective_plan_template_mismatch`). | `R1-F6` (2 tests) |
| F9 root/child logical-key collisions | Child key `objective-step:v1:<len>:<objectiveId>:r<rev>:<stepId>`: disjoint from `objective:<id>:root`, length-prefixed (injective). Package A root key unchanged. | `R1-F9` (2 unit tests), PG key-level test |
| STEP_ID mutation gap | Dedicated code `objective_plan_step_id_invalid`; consistently renamed ids so only the identifier is invalid. | `R1-STEPID` |

**Verification.** The permanent plan suite is 41 tests, all passing. The disposable-PostgreSQL test (real OBJECTIVES/P003/P004/P005 migrations) is 3/3. The mutation harness (the review's 87 mutants plus 21 new R1 mutants) killed 108/108 applicable mutants, including "verifier kind check removed" and "stepId regex loosened". One legacy mutant pattern no longer applies after refactor, and its equivalent is covered by a new mutant.

## 8. R1 reconciliation (remote `543bfdc` is authoritative)

Two independent R1 remediations existed (remote `543bfdc`, and a local candidate on `184604b`). The remote implementation is retained; it satisfies F1, F5, F6 and F9: distinct verifier identity (`max_objective_verifier`, role `verifier`) that never matches the Package A root predicate (migration index, `assertCanonicalObjectiveWake`, ledger fence); coverage restricted to verification steps; the exact observe→recommend→verify template enforced; child keys in a disjoint, length-prefixed namespace. Incorporated from the local candidate (no duplicate policy tables, files or implementation paths):

* **Correctness tightening:** in the reviewed template only `observe` may carry input; a non-observe step with input is `objective_plan_template_mismatch` (the remote generic input check allowed context on `recommend`).
* **Unit regressions:** adversarial coverage claims (partial claim, verifier emptied, specialist relabelled as verification, unknown predicate, `max_objective` named by any step); input smuggling; expanded `STEP_ID` boundary cases (newline/whitespace/NUL/`__proto__`/non-ASCII/33 chars, 32-char boundary, non-string ids, malformed `verifierStepId`).
* **PostgreSQL negative controls** (added to the existing `test/maxP005PackageBObjectivePlanPostgres.test.js`): second root refused with children present (both root predicates); objective wake registration with children; Package A migration re-run twice with children present and the root index verified unique/valid/ready; the legacy key format collides under the real `UNIQUE(tenant_id, logical_key)` while the reviewed format admits adversarial roots and full child sets side by side (8 distinct keys); replay is idempotent and a changed plan under the same keys is `durable_task_key_reused`.

Observation (not changed): children keep `executionScope.kind = 'objective_orchestration'` (remote design). The authoritative Package A predicates key on `specialist`/`role`, not `kind`, and PostgreSQL accepts the children; however the Package A review suite's own `rootShaped` test helper also counts `kind === 'objective_orchestration'`. PR-B2 should either keep that helper in mind or move children to a distinct kind.

## 9. Mandatory PR-B2 acceptance requirements (added)

1. **External-action fencing for mission-less objective children (blocking).** `externalActionLedger` fences only `specialist='max_objective'` / `role='root'` tasks and tasks whose claim carries a mission. Derived children (`scout` steps and the `max_objective_verifier`) are mission-less, non-root tasks and are **not** covered by that fence. PR-B2 must not be accepted until mission-less objective children are demonstrated, against real PostgreSQL, to be unable to bypass durable ownership (`taskFence`, lease, deadline, fence epoch) or external-action authorization — including: a child cannot claim or dispatch an external action without an owned fence and an explicit authorization; the verifier child can never dispatch anything; and a child cannot use a null-mission claim to reach a provider. This is **not** implemented in B1-01-R1.
2. **PostgreSQL 18 validation (D14)** of the plan persistence, child acceptance and Package A invariants is required before PR-B2 acceptance. Only PostgreSQL 16.15 was available for B1-01-R1 evidence.
3. The PostgreSQL compatibility test is not wired into `test:max:reliability-core` (outside the R1 change boundary); PR-B2 must wire it.

## 10. B1-01-R2 remediation (F2, F3, F4, F8 + odd `maxRetries`)

Starting SHA `90f020f`. Scope: `ObjectivePlan.js`, its tests, the PostgreSQL compatibility test (interface fix only: `now` passed to admission derivation) and this document. Package A, migrations and services untouched.

### 10.1 Design

- **Budgets are exact micro-units.** A budget is a JS number converted from its shortest round-trip decimal text (`String(value)`) to a BigInt of micro-units; never `value * 1e6`. Refused (`objective_plan_budget_unrepresentable`): exponent-form text, more than 6 fractional digits, values above 1e9 units, negatives, non-finite, non-numbers. The 1e9 ceiling keeps every accepted value within 15 significant digits, so number↔micro conversion round-trips exactly. Aggregate totals and cap comparisons are BigInt; no float tolerance remains. Package A still admits larger/finer caps; Package B refuses to plan under them.
- **Allocation.** Each specialist step gets `floor(capMicro / 3)` (BigInt); the verifier gets 0; `retryEach = floor(maxRetries / 2)` for observe and recommend. The builder returns `validateObjectivePlan(built, c, { now })`, so builder output is always a validated, frozen, fingerprinted plan.
- **Clock.** `now` is a Date or finite number only; null, '', booleans, arrays, objects, numeric strings, NaN, ±Infinity, BigInt are refused (`objective_plan_now_invalid`). Timestamps must be canonical ISO strings. Zero-freshness semantics unchanged (only `capturedAt === now` is fresh).
- **Admission vs reconstruction.** `validateObjectivePlan` / `deriveChildTaskInputs` are admission and require `now`; the `replay` option is removed (unknown options throw `objective_plan_option_unknown`). `reconstructObjectivePlan` / `reconstructChildTaskInputs` take no clock, require explicit `tenantId`, `objectiveId` (and `rootTaskId`, contract), and still enforce all structure, budget, template and fingerprint rules. They are **not** proof of persisted acceptance; trusted replay authorization is PR-B2.
- Non-object contract → `objective_plan_binding_required`; non-JSON step data (e.g. BigInt) → `objective_plan_invalid` instead of a raw TypeError.

### 10.2 Finding → regression

| Finding | Regressions (`packages/max/tests/objectivePlan.test.js`) |
|---|---|
| F2 | `R2-F2` allocation for 26 representative caps (3074, 25000, 50000, 100000, fractions, 1e9, 999999999.999999, 1 micro); floor/ceil/wrong-share pins; builder output validated; ±1/+2 micro boundaries per cap; exact-decimal float sums |
| odd retries | `R2-odd-retries` for maxRetries 0,1,2,3,5,7,19,20 |
| F3 | `R2-F3` 18 malformed clocks × 4 entry points; expired plan / stale evidence cannot be admitted with a bad clock; 23 malformed timestamps in context, step deadline, capturedAt, reconstruction; zero-freshness preserved |
| F4 | `R2-F4` missing/blank/ill-typed binding matrix for both derivations; conflicting tenant/objective/contract codes; no replay bypass (6 option names); admission vs reconstruction separation; contract-object requirement |
| F8 | `R2-F8` excess precision and near-multiples (incl. 1e-7, 0.1+0.2, 50000.00000000001); magnitude and non-finite refusals for steps and caps; aggregate at maximum magnitude |

### 10.3 Results

- Mutation probes (`/tmp/mut.py`, original restored after each): floor→ceil share, divisor 3→2, aggregate check removed, aggregate `>=`, 7 fractional digits allowed, magnitude cap removed, retry floor→ceil, `now` coercion, builder self-validation removed, `replay` option re-allowed, reconstruction accepting `now`, binding requirement removed, contract null check removed: **13/13 killed**. (One initial survivor — the contract null check — led to a dedicated regression.)
- `objectivePlan.test.js` 43 → 61 tests, all pass. Package A `objectiveContract.test.js` 8/8. PostgreSQL (postgres user): `maxObjectiveContractPostgres` 5, `maxP005PackageAReviewRegressionPostgres` 46, `maxP005PackageBObjectivePlanPostgres` 6 — 57/57. Unit lane: 2995 tests, 2994 pass, 0 fail, 0 skipped, 1 todo (baseline 2977 / 2976; +18 = new plan tests).

### 10.4 Limitations and deferred obligations

- Persisted acceptance and trusted replay authorization, durable refusal identity, replay deduplication and transactional refusal counting (ceiling `min(8, maxReplans + 1)`) → PR-B2.
- `executionScope.kind` remains `objective_orchestration`; PR-B2 must establish consistent root/child classification at every integration boundary.
- Budgets above 1e9 units or finer than 6 decimals are unplannable by Package B (by design).
- The three mandatory PR-B2 acceptance requirements in §9 (external-action fencing for mission-less children, PostgreSQL 18 validation, wiring the PostgreSQL test into `test:max:reliability-core`) are unchanged and still open.
