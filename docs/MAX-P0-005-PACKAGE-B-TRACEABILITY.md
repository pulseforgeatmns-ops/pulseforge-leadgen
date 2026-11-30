# MAX-P0-005 Package B — Traceability and Architectural Rulings

Baseline: `314232a71c61179c1903289c041c35b9056fecf3` (Package A accepted and frozen).
Branch: `max-p0-005-package-b-b1-01`.
Status: **B1-01 only** (pure bounded plan), candidate after R3 (§11). B1-02 and later assignments are not started and need approval.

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
| **B3-01** strict versioned schema | Unknown fields refused at plan, step, completion, step-input level; missing fields/types; `schemaVersion`, template, revision, tenant, objective, contract-binding mismatches; contract object and explicit bindings required (R2); non-JSON step data refused | `B3-01 … validates and carries the contract binding`; `B3-01 strict schema…`; `B3-01 missing required fields…`; `R2-F4 derivation requires every binding explicitly…`; `R2-F4 conflicting bindings…`; `R2-F4 admission and reconstruction require a contract object…` |
| **B3-02** deterministic reviewed Scout template | observe → recommend → verify enforced structurally (R1), not by name; identical inputs give identical plans; infeasible ceilings, missing specialist/provider, replan revision, stale/malformed context refused; builder returns an already-validated, frozen, fingerprinted plan (R2) | `B3-02 the Scout template is deterministic…`; `B3-02 the template refuses…`; `B3-02 a plan built without context…`; `R1-F6 …` (3); `R2-F2 builder output is already validated…` |
| **B3-03** canonical fingerprints | Unchanged by R1–R3: unordered collections reorder-stable; ranked evidence order preserved and fingerprint-significant; every semantic field changes the fingerprint; embedded fingerprint verified (also in reconstruction) | `B3-03 R6 fingerprints ignore only…`; `B3-03 R6 meaningful ordering…`; `B3-03 R6 the builder preserves ranked evidence order…`; `B3-03 any semantic change…`; `R2-F4 admission and reconstruction are separate…` (fingerprint mismatch under reconstruction) |
| **B3-04** dependency validation / cycles; specialist, provider, authority restrictions | Unknown/self/duplicate/cyclic edges, orphan steps, verifier shape (internal verification step only, R1); closed capability policy, provider allow-lists (policy ∩ approved ∩ contract), authority ≤ `recommend`, action classes, Anthropic refusal, prototype tricks; verifier is non-routable and confers no authority (`R1-F1 …`, `R1-F5 …`) | `B3-04 dependency validation…`; `B3-04 steps the completion verifier…`; `B3-04 a dependent that expires…`; `B3-04 specialists, providers, authority and action classes…`; `B3-04 Anthropic can never appear…`; `B3-04 a hostile contract or plan…` |
| **B3-05** aggregate budget/retry limits, step/child ceilings, size, completion coverage | Exact BigInt micro-unit aggregate per dimension (R2), exact-boundary and 1-micro-unit overrun, precision/magnitude refusal; template allocates `floor(cap/3)` per specialist step and `floor(maxRetries/2)`; ceilings from contract only; refusal ceiling `min(8, maxReplans+1)` with pinned refusal > replan > attempt precedence and strictly validated counters (R3); plan and step-input byte bounds; every success predicate covered by a verification step only | `B3-05 R1 budgets are enforced…`; `B3-05 the template never allocates…`; `B3-05 retry budgets…`; `B3-05 step and child ceilings…`; `B3-05 R2 planning limits…`; `B3-05 serialized size…`; `B3-05 every required completion predicate…`; `R2-F2 …` (4); `R2-F8 …` (3); `R2-odd-retries …`; `R3-F7 …` (4) |
| **B3-06** deadlines, freshness, pure child derivation | Step ≤ objective deadline, passed deadline refused at admission, dependent ≥ dependency; strict non-coercing clock and timestamps (R2); freshness `0 ≤ age ≤ freshnessMs` with `0` never unlimited; admission derivation requires `now`, reconstruction takes no clock and is not authorization; derivation deterministic, dependency-ordered, tenant-bound, mission-less, validated, frozen, pure | `B3-06 step and objective deadlines…`; `B3-06 evidence freshness boundary…`; `B3-06 child derivation is pure…`; `B3-06 derived children are tenant-bound…`; `B3-06 derivation refuses…`; `B3-06 the same plan under a different contract…`; `B3-06 the module is pure…`; `B3-06 source has no I/O…`; `R2-F3 …` (4); `R2-F4 there is no replay bypass…` |

### Mandatory-refinement coverage in B1-01

| # | Refinement | B1-01 status |
|---|---|---|
| 1 | Aggregate per-dimension budget ceilings | **Done** — integer micro-unit aggregate per dimension (`B3-05 R1`) |
| 2 | Objective-specific limits not widened; initial/refusal/replan distinct | **Done** — `planningLimits`, `planningBudget` (`B3-05 R2`, `R3-F7`). Refusal ceiling `min(8, maxReplans+1)` **confirmed**; durable refusal identity and counting are PR-B2 |
| 3 | Delegation guard resists removed/altered markers | **Deferred to PR-B2** (persistence/delegation; prohibited here) |
| 4 | Canonical replay returns the original admitted plan | **Partly** — the `replay` option was removed in R2 (it was a caller-supplied bypass). `reconstructObjectivePlan` / `reconstructChildTaskInputs` deterministically rebuild from a supplied plan without a clock but are **not** authorization or proof of persisted acceptance. Storage, retrieval and trusted replay authorization are PR-B2 |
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
  5. Replans are unsupported: `revision` must be `1`; `planningBudget(…, 'replan')` refuses (`replan_unsupported`).
  6. Child dependency edges are emitted as canonical `dependencyRefs` (logical keys). Task ids do not exist before acceptance; resolving refs to `dependencyTaskIds` is the atomic persistence step (PR-B2).
  7. Budgets are exact BigInt micro-units (1e-6) from shortest round-trip decimal text; finer precision, exponent text and magnitudes above 1e9 units are refused, so float drift can never admit an overrun (superseded the original float tolerance in R2).
  8. Provider text is scanned for Anthropic/Claude in structured fields only (template, specialist, capability, provider, kind). Free-text evidence references are data.

## 4. Verification (historical — B1-01 original counts)

> These counts describe the original B1-01 delivery and are retained as history only. Current counts are in §11.5 (R3) and §12.5 (B1-02).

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

1. **Refusal limit derivation** `min(8, maxReplans + 1)` — **confirmed and implemented** (R3).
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

**Standing v1 rulings.** The template is all-required (optional-branch semantics deferred). `maxChildren` keeps its meaning of "maximum active (non-terminal) children". At admission every plan child is active, so Package B bounds the plan by it (`planningLimits().childCeilingSemantics = 'total_materialized_children_v1_temporary'` is retained as the stable identifier of that admission-time rule). Package C (C-R2 F-1) applies `maxChildren` to ACTIVE children only after admission; the lifetime bound is `maxSteps + maxReplans`. The refusal ceiling is unchanged.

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

## 11. B1-01-R3 — F7 refusal accounting and consolidated finding disposition

Starting SHA `81b3f78`. Scope: `ObjectivePlan.js`, `objectivePlan.test.js` and this document. Package A files, migrations, services and the PostgreSQL test are unchanged in R3 (`git diff 314232a HEAD` touches only the four Package B files).

### 11.1 F7 — planning refusal accounting

`planningLimits(contract)` computes `maxRefusals = min(8, contract.plan.maxReplans + 1)` deterministically and now refuses non-integer plan fields (no coercion). `planningBudget(contract, { attempts, refusals }, kind)` is stateless arithmetic over caller-supplied counters:

- `attempts` and `refusals` are both required, exact keys, non-negative safe integers (`objective_plan_counter_invalid`). The previously accepted but unused `replans` counter (and any other unknown key) is refused instead of silently ignored; `kind` must be `'initial'` or `'replan'` (previously any string was treated as initial).
- Precedence, first match wins: `refusals >= ceiling` → `refusal_limit_reached`; `kind === 'replan'` → `replan_unsupported`; `attempts >= 1` → `initial_attempt_consumed`; otherwise allowed. A refusal is never an attempt.
- It does **not** establish refusal identity, deduplicate identical replays, count transactionally or enforce under concurrency, and keeps no state (no ledger). Counters are unverified caller input. **PR-B2 owns** persisted refusal identities, identical-replay deduplication, transactional counting and concurrency enforcement, and must feed this function counters read from that store.

### 11.2 Reconstruction is not authorization

`reconstructObjectivePlan` and `reconstructChildTaskInputs` have no clock and no `replay`/`trusted` switch. They re-check structure, budgets, template, bindings and fingerprint of a plan the caller supplies, and return the same canonical result admission would, minus the clock-dependent checks. They do **not** prove the plan was ever admitted or persisted, do not authorize execution or dispatch, and must never be used as the gate for creating tasks. Trusted replay authorization against a persisted, accepted plan event is a PR-B2 obligation.

### 11.3 Finding disposition matrix

| Finding | Implementation (`ObjectivePlan.js`) | Permanent regression | Historical failure | Current result | Disposition / remaining obligation |
|---|---|---|---|---|---|
| F1 verifier collides with root predicate | `INTERNAL_VERIFIER_SPECIALIST`, `VERIFIER_SCOPE_ROLE`, `isRootShaped`, `childrenOf` | `R1-F1` ×3 (unit); PG `R1-F1 root, Scout children…coexist`, `R1-F1 original representation…still collides`, `R1-F1 Package A invariants survive children` | Verifier as `max_objective` matched the Package A root index/wake/ledger predicates and collided with the real root | Distinct identity never root-shaped; coexists with root under the real index | **Closed.** `executionScope.kind` stays `objective_orchestration`; PR-B2 must make root/child classification consistent at every integration boundary |
| F2 budget arithmetic / builder consistency | `decimalToMicro`, `microToNumber`, builder `share`, builder self-validation | `R2-F2` ×4 (26 caps incl. 3074/25000/50000/100000, ±1 and +2 micro boundaries, wrong-share/ceil pins) | Cap 3074 → `1024.666666…` produced a plan its own validator rejected; magnitude-sensitive float tolerance | Exact `floor(cap/3)`; builder output always valid | **Closed** |
| F3 timestamp coercion | `nowMs`, `timestamp`, `evidenceFresh` | `R2-F3` ×4 | `Number(now)`: `null`/`''`/`false`/`[]` → 0 or 1, admitting expired plans and fresh-looking stale evidence | All non-Date/non-finite clocks and non-canonical timestamps refused; zero-freshness preserved | **Closed** |
| F4 binding and replay integrity | `idText`, `requireBindings`, `assertOptions`, `checkPlan`, `deriveChildTaskInputs`/`reconstruct*` | `R2-F4` ×5 | Unconditional `replay:true` bypassed deadline/freshness; undefined tenant/objective silently skipped binding | Bindings explicit and mismatches coded; `replay` removed; admission vs reconstruction split | **Closed in pure module.** Trusted persisted replay authorization → PR-B2 |
| F5 coverage by specialist step | `kind==='verification'` checks (`objective_plan_verification_authority`, `objective_plan_verifier_invalid`) | `R1-F5` ×2, `B3-05 every required completion predicate…` | A specialist step could cover predicates or act as verifier | Only the internal verification step may | **Closed.** Execution of the verifier (Packages C/D/E) remains undecided and must never be satisfied by a model/provider call |
| F6 template by name, not structure | `assertReviewedTemplateShape` | `R1-F6` ×3 | Any plan carrying the template name passed | Exact observe→recommend→verify enforced, including input smuggling | **Closed** |
| F7 refusal accounting | `planningLimits`, `planningBudget` (§11.1) | `R3-F7` ×4, `B3-05 R2 planning limits…` | Unused `replans` counter accepted; counters defaulted; `kind` unvalidated; precedence unpinned; plan fields uncoerced | Deterministic ceiling, strict counters, pinned precedence, no state | **Closed in pure module.** Durable identity/dedup/transactional counting/concurrency → PR-B2 |
| F8 precision and overflow | `decimalToMicro`, BigInt `totals`/`caps` | `R2-F8` ×3 | Two-micro-unit overrun and near-multiple precision bypass via float tolerance; unsafe integer sums | Exact aggregate; unrepresentable values refused | **Closed.** Package B may refuse plans Package A admits (>1e9 units, >6 decimals) |
| F9 root/child key collision | `stepLogicalKey` | `R1-F9` ×2 (unit); PG `R1-F9 …` ×3 | Child key could equal a root key / each other under the real `UNIQUE(tenant_id, logical_key)` | Disjoint, length-prefixed, injective keys | **Closed** |

### 11.4 The six genuine mutation-test gaps

| Gap | Permanent regression | Mutants (all killed in R3) |
|---|---|---|
| Verifier-kind enforcement | `R1-F5 a specialist step cannot become the verifier…`, `R1-F1 derived children are never root-shaped…` | verifier kind check removed (3 tests fail); verifier role → step role (2) |
| STEP_ID validation | `R1-STEPID …` | check removed in plan validation (1); check removed in key derivation (2) |
| Floor-to-ceil at micro-unit boundaries | `R2-F2 floor-to-ceil and wrong-share allocations are pinned`, `R2-F2 the builder allocates exactly floor(cap/3)…`, `R2-F2 one-micro-unit boundary…` | `(x+2n)/3n` (5) |
| Odd `maxRetries` | `R2-odd-retries …` | `Math.ceil` (2) |
| Refusal-versus-attempt precedence | `R3-F7 refusal-versus-attempt precedence…`, `R3-F7 the refusal ceiling…`, `R3-F7 planning counters…` | ceiling +1 (3); global min dropped (2); refusal check after replan (1); after attempt (1); `>` for `>=` (3); attempts include refusals (3); unknown counter accepted (1); kind unvalidated (1); counters coerced (1) |
| Allocation share | `R2-F2 floor-to-ceil and wrong-share…`, `R2-F2 the builder allocates exactly…` | divisor 3→2 (3) |

R3 probe run: 16/16 killed, none survived (with the 13 R2 probes, 29/29 distinct guard removals killed since R2). No tests were duplicated; R3 only rewrote `B3-05 R2 planning limits…` for the new required-counter signature and added four `R3-F7` tests.

### 11.5 Validation (R3)

- PostgreSQL: Ubuntu **16.15** (only version available; PostgreSQL 18 validation remains mandatory for PR-B2, §9 item 2). `maxObjectiveContractPostgres` 5/5, `maxP005PackageAReviewRegressionPostgres` 46/46, `maxP005PackageBObjectivePlanPostgres` 6/6 — 57/57, 0 fail, 0 skipped, 0 todo.
- `objectivePlan.test.js` 65/65 (R2: 61). `objectiveContract.test.js` 8/8.
- Unit lane: 2999 tests, 2998 pass, 0 fail, 0 cancelled, 0 skipped, 1 todo. Baseline (`90f020f`) 2977 / 2976; R2 2995 / 2994; R3 +4. The single TODO is the **pre-existing** `acceptance target: every graded turn passes all applicable dimensions` (P0 semantic generalization repair), unrelated to Package B; no new TODOs.
- Package A unchanged: `git diff 314232a HEAD` lists only the four Package B files (this document, `ObjectivePlan.js`, `objectivePlan.test.js`, the Package B PostgreSQL test).

### 11.6 Remaining obligations (unchanged)

The D13 register (§5) is preserved in full. The three mandatory PR-B2 acceptance requirements in §9 remain open: external-action fencing for mission-less children, PostgreSQL 18 validation, wiring the PostgreSQL test into `test:max:reliability-core`. PR-B2 additionally owns: persisted acceptance and trusted replay authorization, durable refusal identity/deduplication/transactional counting/concurrency, and consistent root/child classification.

## 12. B1-02 — SpecialistSelection

Pure module `packages/max/objectiveOrchestration/SpecialistSelection.js`. No registry, router, execution path, migration, persistence or Package A change.

### 12.1 Policy consolidation approach

- One closed, deeply frozen `ELIGIBILITY_POLICY` lives in `SpecialistSelection.js`: `scout:acquisition_intelligence` (observe/recommend, `deterministic_fixture` only, providerClass `fixture`, no action classes) and the internal `max_objective_verifier:objective_verification` (observe, no provider, `internal: true`).
- `ObjectivePlan.STEP_CAPABILITY_POLICY` is now the *same object* (`===`), not a copy. ObjectivePlan no longer defines `MAX_AUTHORITY`, `ROOT_SPECIALIST` or `INTERNAL_VERIFIER_SPECIALIST`; it imports them.
- One evaluator (`evaluateCandidate`) serves both selection and plan step validation (`evaluateStepEligibility`). `PLAN_CODE_BY_REASON` maps each reason to the existing plan error code, and plan reports the first failure in the historical order (capability, specialist, provider, retired, authority, action), so accepted plan behaviour is preserved.
- Eligibility is the intersection of: identity, policy, registry (callable entry), contract allow-list and approved set, authority (policy ∩ registry support ∩ ceiling `recommend`), provider (policy ∩ approved ∩ contract; retired names refused including disguised forms), action classes (policy ∩ approved ∩ contract; none approved in v1). Nothing a caller supplies can add to this set.
- Selection results carry fixed `grants` (`liveProviderCall`, `externalAction`, `independentlyVerifiedEvidence` all `false`), tenant/objective/contract-fingerprint binding, an explanation of every candidate, and a fingerprint; `assertSelectionBinding` checks binding, fingerprint and grants.
- Structural misuse throws `SpecialistSelectionError`; value-level problems return deterministic refusals with `reason`, `reasons[]` and `recommendation` (`escalate` only when every violated constraint is operator-amendable via the contract: `contract_specialist_not_allowed`, `provider_not_in_contract`; otherwise `refuse`). This module recommends only; no escalation, dispatch or delegation persistence is implemented.
- `createSpecialistSelector({ registry })` exists for registry-absence and non-callable tests. A registry can only remove candidates; it is snapshotted at creation.

### 12.2 B2-01..B2-10 → tests (SUPERSEDED by §13.2)

> Superseded. The numbering below was derived from the assignment text because the original criteria were not at hand; it is **not** authoritative. The authoritative criteria are those of §5 of the revised `MAX-P0-005-PACKAGE-B-PLAN.md`, mapped in §13.2. Retained only as history.

| ID | Criterion | Tests |
|---|---|---|
| B2-01 | Eligibility derives from the existing callable registry (absence, non-callable, authority support, snapshot) | 7 |
| B2-02 | Single authoritative policy; plan and selection share table and evaluator; plan codes preserved | 4 |
| B2-03 | Intersection: capable-but-unauthorized, authorized-but-incapable, no substitution, unknown capability | 8 |
| B2-04 | No authority or action-class widening; missing/malformed/unknown authority fails closed | 7 |
| B2-05 | Provider policy: retired and disguised names, unknown/malformed, not in contract; fixture grants nothing | 7 |
| B2-06 | Tenant, objective and contract binding; forged results; contract re-validation | 7 |
| B2-07 | Determinism under key, list and registry ordering; frozen results; no clock/randomness | 6 |
| B2-08 | Structured refusal; escalate vs refuse; missing/malformed capability; no eligible specialist | 6 |
| B2-09 | Internal verifier and root identities never selectable (spelling variants, contract, provider) | 6 |
| B2-10 | Caller injection (unknown/accessor/inherited/symbol fields, prototype pollution), purity, Package A unchanged | 7 |

Historical failure behaviour pinned: before consolidation, ObjectivePlan carried its own `STEP_CAPABILITY_POLICY`, so a second table could drift from what selection would allow; the identity assertion (`P.STEP_CAPABILITY_POLICY === S.ELIGIBILITY_POLICY`) and the plan-vs-selection agreement test fail if a second table is reintroduced.

### 12.3 B1-01 follow-ups (the only two)

- `planningBudget` snapshots `attempts` and `refusals` once before validating and using them. Regression: accessor counters whose first read is valid and later reads are `NaN`/different (and the reverse) are read exactly once and the validated value decides; an invalid first read is refused.
- §4 original B1-01 counts are marked historical.

### 12.4 Mutation probes

58 guard-removal/weakening probes across selection and the plan mapping. Initial pass: 47 killed, 6 survivors, 1 mutation that did not apply. Follow-up tests closed the real gaps (recomputed-fingerprint forgery with altered grants; disguised retired-name variants; registry snapshot semantics) and all re-probed mutations were killed. Remaining 4 survivors are equivalent and kept as defence in depth: the authority ceiling (subsumed by policy membership), the policy-record exact field match (key is derived from the same two fields and policy keys contain one colon), `hasOwn` on the authority rank table (the policy and registry checks still refuse prototype names), and reason de-duplication / registry-snapshot freezing (no observable difference). Two of my own tests were initially flaky because two `contract()` calls a millisecond apart have different fingerprints; fixed by sharing one contract.

### 12.5 Results

| Check | Result |
|---|---|
| `specialistSelection.test.js` | 65 tests, 65 pass (5 consecutive runs) |
| `objectivePlan.test.js` | 66 tests, 66 pass (65 + accessor regression; B3-06 purity list updated for the new import) |
| `objectiveContract.test.js` (Package A) | 8/8 |
| Unit lane | 3065 tests, 3064 pass, 0 fail, 0 skipped, 1 todo (same pre-existing todo); baseline before B1-02 was 2999 |
| Plan output vs accepted `7205203` | `buildScoutPlan`, `deriveChildTaskInputs`, `reconstructChildTaskInputs` byte-identical for a fixed input, so the PostgreSQL compatibility suites were not re-run |

### 12.6 Unresolved decisions and deferred obligations

- ~~`providerPolicy` key semantics remain undefined; selection does not read it.~~ Resolved in §13.1.
- No tie-break branch exists because the policy has one eligible specialist per capability; one must be designed before a second is added.
- `createSpecialistSelector` is a test seam; production code uses `selectSpecialist`.
- Runtime escalation, execution and delegation persistence remain out of scope. D13 (§5) and the three PR-B2 requirements (§9) are unchanged.

## 13. B1-02-R1 — acceptance corrections

### 13.1 `providerPolicy` ruling and implementation

Inspection: Package A (`ObjectiveContract.js`) accepts `providerPolicy` as an optional plain object, rejects any value that is not an approved provider (today only `deterministic_fixture`) or that names a retired provider, and stores a frozen copy. Its **keys have no defined meaning** in Package A or in the approved specification; the revised Package B plan defines only a closed provider *profile* `scout:acquisition_intelligence → deterministic_fixture`.

Ruling (no new permission semantics, Package A untouched): `providerPolicy` is read through the shared evaluator with exactly one restrictive reading, everything else fails closed.
- `{}` / absent constrains nothing (the fixture-only path is preserved).
- An entry `"<specialist>:<capability>": "<provider>"` is a **pin**, honoured only when the key is a non-internal entry of the closed eligibility policy and the value is already one of that entry's policy providers and approved. A pin can only narrow (the candidate's provider must equal it); it adds nothing to `allowedProviders`, the closed policy or the approved set.
- Any other entry (unknown key, internal key, provider outside the policy, non-string, prototype-named key) makes **every** specialist candidate ineligible with `provider_policy_unsupported`. One valid entry cannot launder an invalid one. The internal verifier has no provider and is unaffected.
- The same evaluator serves ObjectivePlan step validation (`provider_policy_unsupported` → `objective_plan_provider_unapproved`), so a plan cannot be built under an unsupported policy. This is a deliberate fail-closed tightening: before R1 the plan ignored `providerPolicy` entirely.

Tests: `B1-02-PROVIDER-POLICY` (6).

### 13.2 Authoritative criteria (plan §5) → permanent tests

Tests live in `packages/max/tests/specialistSelection.test.js`. Counts are runtime tests.

| ID | Criterion (plan §5) | Implementation / correction | Tests |
|---|---|---|---|
| B2-01 | Positive Scout selection at observe/recommend; explanation lists every considered candidate with verdict and reason | Candidate universe is now **every registry entry** plus non-internal policy entries; each carries `verdict` and `reason` (was: same-capability only) | 3 |
| B2-02 | Unavailable capability, unknown capability, unresolvable adapter rejected | **New** `adapter_unresolvable`: callable entry's adapter must be wired in `specialistDelegation` (new read-only `registeredAdapterNames()` export); unreadable or non-list ⇒ nothing resolvable. Tested in fresh processes | 10 |
| B2-03 | Callable paige / test_intelligence rejected as `specialist_not_in_contract` regardless of tenant policy | Reason renamed to the specified `specialist_not_in_contract`; **new** `tenantPolicy` request field so the claim is testable | 7 |
| B2-04 | Unsupported authority, no silent downgrade, unmapped action classes | Reason renamed `action_class_unmapped`; downgrade test added | 10 |
| B2-05 | Provider outside contract/profile, retired variants, malformed; zero network or meter calls | Network primitives trapped across 16 provider variants; zero calls. (Meter modules are not trapped: selection imports no meter and calls none) | 9 |
| B2-06 | Tenant policy can only narrow | **New** `tenantPolicy` `{blockedSpecialists, blockedCapabilities, allowedSpecialists, allowedCapabilities}`: block lists remove, allow lists intersect, wider lists have no effect; malformed ⇒ structural throw | 5 |
| B2-07 | Determinism; selection + explanation fingerprint invariant under registry permutation | Every rotation and the reversal checked on selection, explanation and fingerprint; registry duplicates now refused (a duplicate made `find` order-dependent) | 7 |
| B2-08 | Explicit `no_eligible_specialist` with rejected candidates and reasons | Reason is first on every refusal; no-candidate path now lists candidates | 5 |
| B2-09 | Static budget validation | **New** optional `budget` request field, exact BigInt micro-unit comparison against contract caps via new shared `ObjectiveBudget.js` (ObjectivePlan delegates to it, behaviour unchanged): unknown dimension or above cap ⇒ `budget_exceeds_cap`; equal accepted; unrepresentable ⇒ `budget_malformed`; no write | 4 |
| B2-10 | Authoritative callable registry; no competing table; every profile entry maps to a registry entry | Every non-internal policy key must exist, be callable and adapter-resolvable and be supported by the registry; only one module declares eligibility authorities | 9 |

Additional permanent tags (assignment items, not plan criteria): `B1-02-PROVIDER-POLICY` 6, `B1-02-AMBIGUITY` 2, `B1-02-SEAM` 3, `B1-02-BIND` 7, `B1-02-INTERNAL` 6, `B1-02-INJECT` 5, `B1-02-PURITY` 2, `B1-02-RECOMMEND` 2, `B1-02-REQUEST` 1. Total 103.

### 13.3 Additional rulings implemented

- **Multiple eligible candidates fail closed** (`ambiguous_eligible_candidates`) in `decideAmongEligible`. The closed policy has one specialist per capability, so the selector cannot reach it; the branch is tested directly and by mutation. No ranking policy exists or is invented.
- **`createSpecialistSelector`** accepts only `{ registry }` (extra keys, accessors, non-registry throw). A registry can only remove candidates: a hostile subclass listing extra specialists, extra authority or duplicate/malformed entries cannot widen eligibility (extra authority is still refused by the closed policy; duplicates/malformed throw `specialist_selection_registry_invalid`).
- Refusal recommendations are computed from candidates relevant to the request (same capability, requested specialist), so irrelevant registry entries listed in the explanation do not turn `escalate` into `refuse`.
- Reason codes now follow the plan: `specialist_not_in_contract`, `action_class_unmapped`, `budget_exceeds_cap`, `no_eligible_specialist`.

### 13.4 Results

| Check | Result |
|---|---|
| `specialistSelection.test.js` | 103 tests, 103 pass |
| `objectivePlan.test.js` | 66/66 |
| `objectiveContract.test.js` (Package A) | 8/8 |
| Unit lane | 3103 tests, 3102 pass, 0 fail, 0 skipped, 1 pre-existing todo |
| Plan / `deriveChildTaskInputs` / `reconstructChildTaskInputs` vs `a1903f6` | byte-identical for a fixed input ⇒ PostgreSQL suites not re-run |
| Mutation probes on new/corrected guards | 46 distinct mutations: 37 killed on the first pass, 9 survived. Three were real gaps (adapter-load failure path, non-list adapter names, the ambiguity refusal, unreachable through the closed policy) and were closed with tests (fresh-process tests and a direct `decideAmongEligible` test); all re-probed mutations were then killed. The other 6 survivors are equivalent (shadowed by an earlier guard or by Package A's approved-provider set): adapter `callable` re-check, providerPolicy internal-key and value-in-policy checks (each shadowed by the other), tenant/budget accessor guards (an accessor yields `undefined` and fails the next check), float-vs-micro budget compare (representable amounts differ by ≥1e-6) |

### 13.5 Remaining integration obligations (PR-B2 and later)

- B2-08: durable intervention event, unchanged root still `queued`, and **zero** persisted children/delegations are integration obligations of `ObjectiveTaskAdmission`; selection is pure and only refuses.
- B2-05 meter assertion: when a meter exists in the admission path, add a counter check there.
- `tenantPolicy` is a request field today; the admission adapter must source it from the tenant's real policy, never from the caller.
- A ranking policy is required before a second specialist can share a capability.
- Runtime escalation, execution and delegation persistence remain out of scope. D13 (§5) and the three PR-B2 requirements (§9) are unchanged.

## 14. B1-03 — ObjectiveContextAssembler

Module: `packages/max/objectiveOrchestration/ObjectiveContextAssembler.js` (requires only `./ObjectiveContract`; no I/O, clock, env, model or provider). Tests: `packages/max/tests/objectiveContext.test.js` (67). Criteria below are the **actual §5 B1-01..B1-11** of the revised Package B plan.

### 14.1 Criterion → permanent tests (pure-module share) and PR-B2 obligations

| Criterion | Pure-module tests (prefix `B1-xx`) | Remains for PR-B2 (real PostgreSQL) |
|---|---|---|
| B1-01 root + contract authority | forged/wider `suppliedContract` yields byte-identical snapshot; no request field can carry authority; persisted contract re-validated by Package A (widened/malformed → `context_reader_contract_violation`); binding incl. contract fingerprint; wrong role/binding root → not found | The real re-read of root task + contract row from PG |
| B1-02 tenant isolation | colliding ids across tenants → 0 foreign items; foreign vs nonexistent root/objective/evidence ref identical refusal (code, message, status, keys); every reader call carries frozen exact binding; readers that ignore the binding are refused; thrown reader errors never leak | Real tenant-scoped SQL and cross-tenant integration tests. Fixture readers are a **mock**, not proof of isolation |
| B1-03 exclusions | canaries (session id, token, e-mail, conversation, CIE blob, foreign company) absent from serialized result; free-text ref/source refused; non-allowlisted context values never read; `excluded` categories listed | Real loaders must not select those columns |
| B1-04 provenance | ref/kind/source/retrievedAt + observedAt-or-null on every row; missing `observedAt` refused (not defaulted); evidence cannot claim authoritative/mutable kind; contradictions and unknowns carried unreconciled; free-text codes refused | — |
| B1-05 freshness | boundary tests for freshness 0 and 60000 at ages −1, 0, N, N+1; null/invalid/non-ISO observation → `fresh:null`, never sufficient; 0 ≠ unlimited; one instant per assembly; clock injected and strictly validated, `Date.now` never read; registry day-granular flags ignored; authoritative rows exempt | DB clock read once per assembly and injected as `now` |
| B1-06 sufficiency | each closed reason (`missing, unavailable, stale, contradicted, truncated, below_min_items`) in canonical order; any insufficient required step ⇒ `admissible:false`, `assertAdmissible`/`stepPlanContext` throw; per-step verdicts; duplicates count once; determinism vs source order; `insufficient_context` separate from the closed set | Durable `objective_intervention` event; 0 persisted children/delegations (not implemented here, per assignment) |
| B1-07 domain allowlist | unsupported domain/capability/malformed request refused with reader call count 0 (including later steps); allowlist ⊂ `TurnFrame.EVIDENCE_DOMAINS`; readers argument snapshotted | — |
| B1-08 bounds | >32 items/refs, 33 duplicates, >16 KiB snapshot (isolated via two-step case), >10 plan refs at conversion → `context_too_large`; exact-bound acceptance | — |
| B1-09 prompt-injection inertness | hostile objective text, candidate values, evidence and unknowns: authority part byte-identical; `selectSpecialist` outcomes and `buildScoutPlan` fingerprint unchanged; authority-shaped keys only listed by name; network/fetch trapped | — |
| B1-10 read-only + idempotent | same inputs+clock ⇒ equal snapshot and fingerprint; frozen result; request/reader data unmutated; only read interfaces called, `evidenceByRef` only when refs requested; accessors refused unread | SELECT-only pool wrapper against PG |
| B1-11 D10 candidate context | tenant/objective/active; provenance `mutable_context`, `authority:false`, `operator_objectives.context.<key>`; allowlist `geography/segments/exclusions`; ≤20 items, ≤120 chars (code points), ≤2 KiB, boundary == cap accepted, cap+1 refused, raw count before dedupe; exclusions narrow only, `excluded_all`; absent/empty never inferred (objective text ignored) → `insufficient_context`; invalid/oversize → refusal | Real objective row loader |

### 14.2 Reader boundary (design)
Four read-only functions, injected: `root`, `objective`, `evidence`, `evidenceByRef`. Each receives a frozen `{tenantId, objectiveId, rootTaskId}` (plus `domain`/`limit` or `ref`). A reader is trusted to scope by that binding and to return the same `null` for foreign and nonexistent rows. The assembler re-checks what it can (tenant on every row, id match, role `root`, ref echo, Package A contract validation) and maps every miss, mismatch or throw to the one fixed `context_source_not_found`. Unknown/accessor/non-function readers are refused. Reader responses are whitelist-picked (not redacted), so unlisted fields never reach the snapshot.

### 14.3 Design decisions
- `ALLOWED_EVIDENCE_DOMAINS` = `crm_pipeline`, `scout_execution` (v1 subset of the TurnFrame enum).
- Insufficient evidence **returns** a result; `assertAdmissible` is the refusal. `insufficient_context` is `candidateStatus`, outside the closed six reasons.
- `suppliedContract` is accepted only so it can be ignored and reported in `diagnostics`.
- Contract expiry vs `now` is not checked here (ObjectivePlan/PR-B2).
- Step/response accessor violations surface as `context_reader_contract_violation`; request-level accessors as `context_request_invalid`.

### 14.4 Mutation probes
33 focused mutants (freshness operators/future/null/zero, tenant/role/kind/observedAt checks, contract re-validation, ref echo, domain allowlist, ref/item/snapshot/candidate bounds, each sufficiency reason, fresh-only counting, authority flags, authority-shaped regex, reader binding, diagnostics): all killed. One initial survivor (snapshot bound, masked by the per-step bound) was a test gap; closed with the two-step case.

### 14.5 Unresolved integration obligations (PR-B2, unchanged)
D13 register (§5) and §9 requirements are preserved: authoritative tenant-policy sourcing (never from the caller), zero meter/provider/network calls during admission, real root/contract re-read, real tenant isolation tests, DB clock once per assembly, SELECT-only wrapper, durable intervention event with 0 persisted children/delegations.

## 15. PR-B1-R1 — trusted composition boundary remediation (D1, D4, D5, D6)

Starting SHA `b262c1c6c61a5262acd86bedaeaa04edb74e5a0c` (independent review: REQUEST CHANGES). Scope: D1, D4, D5, D6 only. Package A, persistence, migrations, runtime execution, providers and permissions are untouched. Fingerprints remain **unkeyed integrity digests**; no signing infrastructure, authorization service or competing policy registry was introduced. The shared `ELIGIBILITY_POLICY` / `evaluateCandidate` is the only evaluator.

### 15.1 Finding → boundary → permanent regression → historical failure → current result

| Finding | Implementation boundary | Permanent regression (`packages/max/tests/p005PackageBR1.test.js`) | Historical failure at b262c1c | Current |
|---|---|---|---|---|
| **D1** forged selection accepted (recomputable fingerprint ≠ authorization) | `assertSelectionBinding` now requires an explicit `tenantPolicy` (`null` = none), compares it with the recorded one, then **re-derives** the result from the recorded request under the authoritative tenant/objective/validated contract/tenant policy through the shared evaluator; any difference → `specialist_selection_result_forged`. `decideAmongEligible` is no longer exported (internal only); `resolveSingleEligible` mints nothing. | `R1-D1-GENUINE`, `-P1`, `-P2`, `-TENANT-POLICY`, `-EXPORT`, `-ROUNDTRIP` | forged `selected` with valid fingerprint accepted; export present; tenant policy ignored | pass |
| **D4** context snapshot unbound / integrity unchecked / verdict trusted | `assertAdmissible(result, expected)` and `stepPlanContext(result, stepId, expected)` require `{tenantId, objectiveId, rootTaskId, contract}` (`context_binding_required`), verify canonical integrity (`context_integrity_mismatch`), reject tenant/objective/root/contract mismatch (`context_*_mismatch`), validate structure (`context_result_invalid`) and **re-derive** every step verdict and the result verdict from the snapshot's own facts (`context_verdict_mismatch`): a step is sufficient only with no reasons, a complete candidate and cited refs that are observed, fresh sources carried by the snapshot, in the required quantity. New export `verifyContextResult`. | `R1-D4-GENUINE`, `-BINDING`, `-P3`, `-P4`, `-INTEGRITY`, `-FOREIGN`, `-STEP`, `-STALE-CITE` | any snapshot, any tenant/root/contract, any forged `sufficient` accepted | pass |
| **D5** omitted plan bindings skipped | `validateObjectivePlan` requires `tenantId` and `objectiveId` (`objective_plan_binding_required`); `checkPlan` compares unconditionally; `buildScoutPlan` passes its bindings; child derivation already required all three and still does; reconstruction API unchanged (still binding-mandatory, clock-free). | `R1-D5-F4` (original F4 + D5 reproduction), `-TENANT-SWAP`, `-CHILDREN`, `-RECONSTRUCT` | `validateObjectivePlan(plan, c, {now})` admitted any tenant's plan | pass |
| **D6** reconstruction indistinguishable from admission | Module-private `WeakMap` provenance (`admission_validated` / `reconstructed`) over the returned plan and child list; `planProvenance()` and `assertAdmissionValidated()` exported. No field is added to any plan or child, so persisted representations and fingerprints are byte-identical; copies/literals are unmarked and refused by `assertAdmissionValidated`. | `R1-D6-P19`, `-UNMARKED`, `-REPRESENTATION` | reconstructed output indistinguishable | pass |

Of the 21 new tests, 13 fail at b262c1c (the 8 others are guards that already held: genuine-path acceptance, child-derivation bindings, reconstruction bindings, representation equality, and the follow-up tests written after mutation probing).

### 15.2 Mutation probes (41 mutants over the four corrected boundaries)

32 killed, 9 survived; every survivor was analysed and is equivalent or defence-in-depth, none is a missing assertion: D1-05 (dropping `actionClasses` from re-derivation: the closed policy permits only `[]`, and any non-empty forged value is still caught by the record comparison), D1-07/D1-08 (the two record comparisons — fingerprint and canonical form — are redundant twins), D1-10 (swallowing a re-derivation exception: unreachable, the selector cannot throw after contract verification), D1-11 (the mutant is a no-op), D4-07 (contract-binding presence check is shadowed by contract validation), D5-01/D5-02/D5-08 (validate/reconstruct `requireBindings` and the `checkPlan` comparison are two layers of one rule; removing both, D5-03, is killed). First-pass survivors that were real gaps (per-step forged sufficiency, citing a source the snapshot records as stale, genuine round-trip of `specialist`) were closed with `R1-D4-STEP`, `R1-D4-STALE-CITE` and `R1-D1-ROUNDTRIP`.

### 15.3 Consumer contract changes

`assertSelectionBinding(result, { tenantId, objectiveId, contract, tenantPolicy })`; `assertAdmissible(result, { tenantId, objectiveId, rootTaskId, contract })`; `stepPlanContext(result, stepId, { tenantId, objectiveId, rootTaskId, contract })`; `validateObjectivePlan(plan, contract, { now, tenantId, objectiveId })`. Existing tests were updated for these signatures only; no expectation was weakened. §13 text naming `decideAmongEligible` as an exported helper is superseded by this section.

### 15.4 Limitations and obligations that remain

- Re-derivation proves a selection is what the **shared evaluator** yields for its recorded request; it does not prove the request was the one the orchestrator intended, nor that the tenant policy the consumer supplies is authoritative — sourcing tenant policy from the database is PR-B2.
- A context snapshot that is internally consistent, correctly bound and carries a recomputed fingerprint is indistinguishable from a genuine one in a pure module; **trusted provenance requires PR-B2's authoritative persisted retrieval**. R1 guarantees only that binding, integrity, structure and verdict derivation hold.
- A selection that explicitly requested `provider: null` re-derives as an absent-provider request; since all consumable results are `selected`, this does not affect consumption.
- Provenance marks are in-process object identity: they do not survive serialization or copying (by design: they fail closed). Persisted acceptance verification remains PR-B2.
- **D9 (pre-existing Package A defect, not remediated here):** `ObjectiveContract.js` `providerPolicy` getter/TOCTOU (lines ~93, 98, 158). Package A is frozen in this assignment; D9 **must be remediated before consolidated MAX-P0-005 acceptance**.
- Out of scope for R1: D2, D3, D7, D8 (remediated in §16). PR-B2 obligations in §9/§14 are unchanged.

### 15.5 Validation (R1)

| Check | Result |
|---|---|
| Four targeted suites (objectiveContext / specialistSelection / objectivePlan / objectiveContract) | 67 / 103 / 66 / 8 = 244, all pass (unchanged counts; only call signatures updated) |
| New `p005PackageBR1.test.js` | 21 / 21 pass on the corrected code; 13 fail at b262c1c |
| Full unit lane `npm run test:max:unit` | 3191 tests / 3190 pass / 0 fail / 1 todo (starting SHA: 3170 / 3169 / 0 / 1) |
| PostgreSQL compatibility (PG 16.15; PG 18 remains a PR-B2 obligation) | 6 + 46 + 5 = 57 pass; child representations are unchanged (byte-identical, pinned by `R1-D6-REPRESENTATION`) |

## 16. PR-B1-R2 — evidence consistency and structured boundary errors (review findings D2, D3, D7, D8)

Starting SHA `872c6b9763ed4f7dab77a3cc5277e2351c175f28` (R1). Note: "D2/D3/D7/D8" here are the **independent-review defect numbers** (report `PR-B1-REVIEW-b262c1c`), not the plan's §5 design decisions of the same numbers. R1 guarantees and permanent regressions (`p005PackageBR1.test.js`) are unchanged and pass. Package A, persistence, migrations and providers are untouched.

### 16.1 Finding → boundary → permanent regression → historical failure → current result

| Finding | Implementation boundary (`ObjectiveContextAssembler.js` unless noted) | Permanent regression (`packages/max/tests/p005PackageBR2.test.js`) | Historical failure at 872c6b9 | Current |
|---|---|---|---|---|
| **D2** malformed contradictions dropped (P5) | `readEvidencePage`: `contradictions` and `unknowns` must be lists (absent, `null`, object or string → `context_reader_contract_violation`); each contradiction's `refs` must be a list; list length above 8 → `context_too_large`; nothing is silently emptied or truncated. | `R2-D2-VALID`, `-P5`, `-BOUNDS` | `contradictions: {…}` or `'CONFLICT'` gave `sufficient` | pass |
| **D3** cross-domain duplicates (X-dup) | A ref seen in several domains (and in explicit refs) must agree on every field except the domain label (`source`, `observedAt`, `retrievedAt`, freshness) or the assembly fails with `context_reader_contract_violation`; an agreeing duplicate is kept once, first sorted domain wins, so the snapshot has one row per ref. | `R2-D3-XDUP`, `-SOURCE`, `-DEDUP`, `-EXPLICIT` | stale-in-one/fresh-in-other counted fresh and snapshot row said stale | pass |
| **D7** reserved namespaces | Evidence refs (page items, explicit refs) and contradiction refs may not start with `root:` or `objective:` (case-insensitive) → `context_item_invalid` / contract violation. Ordinary refs containing colons (`run:1:ev`, `rootcause-1`) still work. | `R2-D7-RESERVED`, `-ROWS` | evidence `root:R1` produced a second `root:R1` source row | pass |
| **D8** structured boundary errors | Sparse candidate lists → `context_candidate_invalid`; `plan.completion` and the whole plan are cloned through `plainJsonClone` so circular/BigInt data is an `ObjectivePlanError` (`ObjectivePlan.js`); reader identities match only as the exact string or same safe integer (`idMatches`) instead of `String(x)`, so arrays and `toString()` objects never match. | `R2-D8-SPARSE`, `-PLAN`, `-COERCION`, `R2-R1` (R1 interplay) | raw `TypeError`s; `['T1']` matched tenant `T1` | pass |

8 of the 13 new tests fail at 872c6b9 (the others are valid-path guards, the bounds guard, the explicit-ref guard that already held, the R1-interplay test and the colon-ref guard).

### 16.2 Mutation probes (26 mutants)

25 killed, 1 survived. The survivor, D8-01 (sparse-list check removed), is an equivalent twin: an absent entry reads as `undefined`, which `candidateString` already refuses with the same `context_candidate_invalid`. First-pass survivors that were real gaps were closed: coercion tested only with non-matching values (now each identity field is tested with a value that would match if coerced), whole-plan circularity (now reached through `template`), and an over-broad reserved prefix (now `rootcause-1` / `objectives:1` must pass). A redundant final list-bound check was removed rather than tested.

### 16.3 Validation (R2)

| Check | Result |
|---|---|
| Four targeted suites | 244 pass (unchanged) |
| R1 regression suite | 21 pass; R2 suite 13 pass |
| Full unit lane | 3204 tests / 3203 pass / 0 fail / 1 todo (R1: 3191 / 3190) |
| PostgreSQL compatibility (PG 16.15) | 57 pass (child representations unchanged) |

### 16.4 Remaining limitations

- Readers are still a trusted boundary: R2 makes a malformed or inconsistent reader response fail loudly, not trustworthy. Authoritative persisted retrieval, DB clock and tenant-policy sourcing remain PR-B2.
- Contradictions remain reader-asserted facts; the assembler does not independently detect them.
- D9 (Package A `providerPolicy` getter TOCTOU) remains a pre-existing issue that must be remediated before consolidated MAX-P0-005 acceptance. PostgreSQL 18 validation remains a PR-B2 obligation.

## 17. PR-B2 — durable admission core, atomic task/delegation persistence, execution fencing

Scope: `ObjectiveTaskAdmission`, `admitObjectivePlan` (durable ownership store), migration
`2026-11-29-max-p0-005-package-b-durable-admission.sql`, the objective-step delegation fence, and the
ledger/trigger dispatch fence. Production admission authorization stays default-deny (D12); tests patch
the module export and restore it. No claim, start, schedule, provider call, model call or external action
is added by this package.

### 17.1 Requirement → permanent tests

| ID | Requirement | Test (file) |
|---|---|---|
| X-01 | Default-off: flags off → no query reaches the DB | `X-01` (`maxP005PackageBAdmissionPostgres`) |
| X-02 | Unpatched production authorizer denies every actor; nothing written; no caller-supplied authorizer | `X-02` (admission PG), `X-02` (structure) |
| X-03 | No model/provider/network client reachable from admission | `X-03` (structure) |
| X-05 | Migration idempotent; every invariant index valid, unique, ready | `X-05` (admission PG) |
| B1-02 | Tenant isolation; absent and foreign roots indistinguishable | `B1-02` (admission PG) |
| B1-06 / B2-08 | Insufficient context → one bounded intervention, no child/edge/delegation; no eligible specialist refused with no persisted work | `B2-08/B1-06`, `B2-08` (admission PG) |
| B1-10 | Context assembly is read-only (reader pool refuses writes) | `B1-10` (admission PG) |
| B2-10 | Migration is operator-applied only, never startup DDL | `B2-10` (structure) |
| B3-07 | Failure mid-transaction and SIGKILL of the admitting process leave no orphan task/edge/delegation/event; restart replays | two `B3-07` tests (admission PG) |
| B3-08 | 20 concurrent identical admissions across pools → 1 plan + 19 replays; conflicting plans have one winner | `B3-08` (admission PG) |
| B3-09 / B3-15 / B3-10 | Admission creates exactly the graph, delegations and one plan event; root untouched; nothing runs; single production caller | `B3-09/B3-15/B3-10` (admission PG), `B3-09`, `B3-10` (structure) |
| B3-11 | Direct SQL cannot exceed maxChildren, cross tenants, mismatch objective, edit a child input; one delegation ↔ at most one task; marker cannot be removed | two `B3-11` tests (admission PG) |
| B3-12 | Admission racing wake registration and root cancellation: no deadlock, no ambiguous state | `B3-12` (admission PG) |
| B3-13 | An objective-step delegation runs only under its own PostgreSQL-confirmed task fence; unmarked delegations behave as before; call sites pinned | `B3-13` ×2 (admission PG), `B3-13` (structure) |
| B3-14 / B3-17 | Replay returns the persisted plan without writes, including after the contract deadline; different plan conflicts; second plan event impossible | `B3-14/B3-17`, `B3-14` (admission PG) |
| §9.1 | Mission-less objective children cannot dispatch an external action (ledger fence + DB trigger) | `9.1` (admission PG, structure) |

### 17.2 Defect found and fixed in the migration

The first draft of the child trigger matched scope kind `objective_step`, while the store writes
`objective_orchestration` (roles `step` / `verifier`). The guard would have matched nothing. Corrected
and covered by the `B3-11` direct-SQL test.

### 17.3 Guard probes (X-07)

Each guard was disabled in turn and the admission suite re-run; every probe produced a failing test.

| Guard disabled | Caught by |
|---|---|
| `assertObjectiveStepFence` call in `executeDelegation` | `B3-13` |
| Ledger `objectiveScoped` fence | `9.1` |
| `max_p005_objective_child_guard` trigger | `B3-11`, `X-05` |
| `max_p005_objective_dispatch_guard` trigger (alone, and with the ledger fence) | `9.1`, `X-05` |
| `max_p005_delegation_marker_guard` trigger | `B3-11`, `X-05` |
| Server-side admit re-validation | `B3-09…`, `B3-14` |
| Unique index `…_one_objective_plan` | `B3-14/B3-17`, `X-05` |
| Unique index `…_step_delegation` | `B3-11`, `X-05` |
| Unique indexes `…_plan_identity`, `…_intervention_identity` | `X-05` (structural) **and, since R1, behavioural**: identity-index tests in `maxP005PackageBR1SchemaPostgres` (§18.3). The earlier "no behavioural test" statement is superseded. |

### 17.4 Shared-code edits and the Package A pin

`externalActionLedger.js`: the Package A root predicate line is kept byte-identical (pinned by
`objectivePlan.test.js` R1-F1); the objective-scope widening is a separate `objectiveScoped` condition.
`specialistDelegation/Types.js`: `objectiveStep` added to the business-context allowlist.
Existing P0-003, P0-004, Package A and B1 suites pass unmodified.

### 17.5 CI finding: PostgreSQL 18 was not actually exercised

`test/helpers/disposablePostgres.js` starts a local `initdb` cluster; it never reads `DATABASE_URL` or the
workflow's service container. The earlier "PG18" runs (including run #7) therefore ran (by inspection of the helper; not confirmed from run logs) on whichever
`initdb` was first on `PATH`. **Correction (R1, F-03):** the statement that the workflow set `MAX_P005_EXPECT_PG_MAJOR=18` was false at
`e8691e3`; the workflow had no `env:` block and the assertion was conditional. Superseded by §18.1 (E): the
pin is now a job-level env, the disposable-PG helper asserts the running `server_version_num` for every
suite under `MAX_P005_REQUIRE_EXPECTED_PG=1`, and `SHOW server_version` is written to the job summary.
Results from runs before R1 must not be cited as PG18 evidence.

### 17.6 Deferred (not in PR-B2)

**All four deferrals were rejected by the independent review and are implemented in R1 (§18)**:
schema report (both implementations) and migration preflight; tenant-scoped EvidenceRegistry reader (no
production activation); selection explanation in `accepted` events; identity-index behavioural tests.

### 17.7 Results

Superseded by §18.6. (PR-B2 as first delivered, PG16: admission 19/19, reliability-core 195/195; the
review then found 17 of 30 guard removals surviving.)

## 18. PR-B2-R1 — remediation of the independent review (REQUEST CHANGES at `e8691e3`)

Scope: F-01..F-09 of `MAX-P0-005-PR-B2-REVIEW-e8691e3`. Architecture, transaction shape, lock order and
recovery behaviour are preserved. Production admission authorization remains default-deny. No merge,
deployment, migration, worker/provider activation, external send or hold release. D9 and D13 untouched;
no Package A remediation, no Packages C–G.

### 18.1 Finding → remediation → permanent regression

| Finding | Remediation | Permanent regression (file) |
|---|---|---|
| F-01 | The store resolves `authorizeObjectiveAdmission` itself inside its transaction (production default-deny); both flags gated at the store; caller-asserted `authorization` and seam keys rejected (`objective_admission_untrusted_input`); only the verified decision is persisted; actor/tenant checked before a connection is taken | `R1Admission` (flags, actor/tenant mismatch, revoked/throwing/denied/permissive-mismatch/decision-tenant, verified-only persistence, fast-fail); `Admission` X-02 (forged shapes, seam keys) |
| F-02 | Tenant-scoped `EvidenceRegistry` reader under genuine READ ONLY (pool: `REPEATABLE READ READ ONLY`; tx client: SAVEPOINT + `SET LOCAL transaction_read_only`); closed domains `crm_pipeline`, `scout_execution`; only ids/timestamps/source names copied; bounded (≤16 KiB), redacted, immutable snapshot persisted per child; context fingerprint in the plan event; selection explanation in `accepted` events; not activated in production | `R1Evidence` (9 tests: tenant isolation, colliding ids, redaction incl. injection and canary, snapshot bound + fingerprint, freshness/stale refusal, no cross-tenant borrowing, forged-evidence plan refused, read does not write, closed-domain spy) |
| F-03 | Job-level `MAX_P005_EXPECT_PG_MAJOR=18` and `MAX_P005_REQUIRE_EXPECTED_PG=1`; helper asserts `server_version_num` for every suite; `SHOW server_version` to `$GITHUB_STEP_SUMMARY`; `CLAUDE.md` and §17.5 corrected | `Structure` workflow/helper pins; hosted evidence §18.6 |
| F-04 | Store locks the root (FOR UPDATE) and objective (FOR SHARE), re-reads status/tenant/id, verifies context fingerprint and evidence provenance | `R1Admission` (cancelled/paused/completed objective, foreign objective, absent/foreign/non-root ids, cancelled root); `R1Evidence` forged-evidence |
| F-05 | Store counters feed `planningBudget`/`planningLimits`; admission refused after budget exhaustion; replay consumes no attempts | `R1Admission` (cap 3, cap 8, exhaustion, replay); `R1Concurrency` (cap-3/8 concurrent distinct, 20 identical) |
| F-06 | Guards classify by parentage (objective root parent, bound delegation) and only for mission-less tasks (mission-owned keep P0-004 semantics); rogue children rejected; dispatch refused for objective-bound children even with altered scope metadata; ledger and SQL guards agree | `R1Schema` (altered-scope dispatch, loose objective-bound task, parentage-alone and delegation-alone with ledger-path asserts, child-guard negatives); `R1Admission` rogue children |
| F-07 | `inspectObjectivePlanInvariant`/`assertObjectivePlanInvariant` fail closed (indexes, triggers, guard-version `r1` marker, tgtype bits); both schema-report implementations extended; migration preflight aborts loudly instead of silently skipping; forged persisted plans rejected by cross-check against child rows | `R1Schema` (valid schema under both implementations, 10 damage cases each fail-closed then repaired, preflight prerequisites and aborts, clean case); `R1Admission` 8 forged-reconstruction cases |
| F-08 | B3-14 uses genuine expiry (9 s deadline, 9.5 s real wait); weakened assertions tightened; B3-07/08/12/16 raised to the plan criteria; identity-index behaviour; mutants killed (§18.5) | `R1Admission`, `R1Schema`, `R1Concurrency` |
| F-09 | `verified` added to the DB dispatch guard; infrastructure (SQLSTATE 08/53/57/58/40/XX, driver errors) vs business errors (`objective_admission_infrastructure_failure`); `acceptOn` internal; delegation pre-planting and marker misuse refused; reader pool uses a real read-only transaction; injection seams rejected; checked-out clients get an `error` listener and `release(err)` | `R1Schema` (prohibited claim states, marker lifecycle); `R1Concurrency` (infrastructure vs business, `pg_terminate_backend`); `R1Admission` (pre-planting, seams absent); `Admission` B3-13 missing-marker fence lookup |

### 18.2 R1 group → implementation

| Group | Implementation |
|---|---|
| R1-A | `durableExecutionOwnership.js` (authorization, flags, budget, objective lock), `ObjectiveTaskAdmission.js` |
| R1-B | `objectiveEvidenceReader.js`, `objectiveAdmissionContext.js`, `objectiveReadOnly.js` |
| R1-C | migration `2026-11-29-max-p0-005-package-b-durable-admission.sql`, `externalActionLedger.js`, `schemaReport.cjs`, `specialistDelegation/index.js` |
| R1-D | four R1 suites + `test/helpers/maxObjectivePlanWorker.cjs` + `test/helpers/maxP005MutationChallenge.cjs` |
| R1-E | `.github/workflows/max-p005-postgres18.yml`, `test/helpers/disposablePostgres.js` |

### 18.3 Original acceptance criteria (plan numbering) — status after R1

| ID | Status | Where proven |
|---|---|---|
| B1-01 | MET | `Admission`/`R1Admission` forged-contract and fingerprint cases |
| B1-02 | MET | `Admission` B1-02; `R1Evidence` colliding ids and tenant isolation |
| B1-03 | MET (PG) | `R1Evidence` canary exclusion on real rows |
| B1-04, B1-07, B1-08 | B1 pure suites (unchanged) | PR-B1 |
| B1-05 | MET | `R1Evidence` freshness, single DB clock |
| B1-06 | MET | `Admission` B2-08/B1-06 |
| B1-09 | MET (PG) | `R1Evidence` prompt-injection inertness |
| B1-10 | MET | `Admission` genuine `runReadOnly` pool and client tests; `R1Evidence` read-does-not-write |
| B1-11 | MET | `R1Evidence` persisted snapshot + fingerprint |
| B2-01..07, 09 | B1 pure suites (unchanged) | PR-B1 |
| B2-08 | MET | `Admission` two PG tests |
| B2-10 | MET (label drift noted: plan B2-10 is the single registry, PR-B2 test of that name covers migration operator-only) | `Structure` |
| B3-01..06 | B1 pure suites | PR-B1 |
| B3-07 | MET | rollback, SIGKILL, `pg_terminate_backend` (`R1Concurrency`) |
| B3-08 | MET | 20 admissions across 2 pools × 2 OS processes (`R1Concurrency`) |
| B3-09, B3-10, B3-15, B3-17 | MET | `Admission`, `Structure` |
| B3-11 | MET | direct-SQL negatives incl. duplicate plan identity (`R1Schema`, `Admission`) |
| B3-12 | MET | 50 lock-order trials including `recoverExpired`, both outcomes asserted (`R1Concurrency`) |
| B3-13 | MET | `Admission` B3-13 ×3 incl. missing-marker lookup |
| B3-14 | MET | genuine deadline expiry (`R1Admission`) |
| B3-16 | MET | cap-3, cap-8, concurrent distinct, 20 identical (`R1Concurrency`) |
| X-01 | MET | adapter and store |
| X-02 | MET | store-level authorization, production default-deny |
| X-03 | MET | `Structure` |
| X-04 | MET | §18.6 |
| X-05 | MET locally on PG16; **PG18 pending hosted evidence** | `R1Schema`; §18.6 |
| X-06 | MET | this table |
| X-07 | MET | §18.5 |
| X-08 | MET | §5 intact; D9/D13 untouched |
| §9.1 | MET | parentage-based guards (`R1Schema`, `Admission` 9.1) |
| §9.2 / D14 | Pending hosted PG18 evidence | §18.6 |
| §9.3 | MET | `package.json` `test:max:reliability-core` includes the 4 R1 suites |

### 18.4 Notable defects found during R1

- Mission-owned child falsely fenced (`durable_task_fenced`) by the first parentage classifier: both ledger and SQL guards gated on mission-less.
- A terminated backend crashed Node (unhandled `error` on a checked-out client): listener + `release(err)` in `tx()` and `runReadOnly`.
- A test client left at `session_replication_role = replica` poisoned the shared pool and disabled triggers for later tests; reset before release.

### 18.5 Mutation challenge

`test/helpers/maxP005MutationChallenge.cjs` (manual dev tool, not in CI). At R1 it held 36 mutants (M01–M36) and the
R1 report claimed 36/36 killed with no equivalents. **That statistic was wrong:** M03 (dropping the second
`trustedAuthorization` check) is an *equivalent* mutant, and six real survivors (N04, N11, N12, N18, N20, N23) were
found by the independent review. The corrected figures are in §19.3.

### 18.6 Results

Local, PostgreSQL 16 (PG18 not runnable locally; sandbox policy forbids executing downloaded binaries): pre-existing 12
reliability suites 161/161; `test:max:reliability-core` 268/268 (final, includes the missing-marker fence test); `test:max:unit` 3204 tests / 3203 pass / 0 fail / 1 todo (pre-existing); structure 13/13.
Hosted PG18: see the final report (run, job, step and `server_version` line for the final SHA).

### 18.7 Remaining limitations

- Production authorizer stays default-deny; nothing is activated.
- (closed in R2, §19.4) `scout_execution` now has a positive PostgreSQL test.
- Any failed read in the registry's single READ ONLY transaction fails closed to `unavailable`.
- The mutation harness is manual, not in CI.
- The deadline test costs ~10 s real time.
- The `tx()`/`runReadOnly` listener change touches shared store code (all suites pass).
- D9 (Package A `providerPolicy` getter TOCTOU) remains open for consolidated acceptance.

## 19. PR-B2-R2 — closure of the independent R1 acceptance review (candidate `364e5ae`)

Scope: the nine original findings were confirmed closed and are not reopened; no architecture change. R2 adds
permanent coverage and corrects evidence and statistics. Nothing is merged, deployed, migrated or activated.

### 19.1 NEW-01 — PostgreSQL version probe violated the hosted network guards
`assertRunningServerVersion` opened an in-process `pg` connection, which the guarded lanes record as unexpected network
(`net.connect`). The probe now runs in a **child process** over the instance's unix socket
(`readVersionInChild`, `NODE_OPTIONS` cleared), so the guarded process opens no socket. Permanent regression:
`test/disposablePostgresNetworkGuard.test.js` (3 tests; fails on the R1 helper, passes now) — no in-process connection
attempt, a wrong `MAX_P005_EXPECT_PG_MAJOR` pin is rejected, and `MAX_P005_REQUIRE_EXPECTED_PG` without a pin is rejected.

### 19.2 Six permanent behavioral regressions
| Mutant | Invariant | Permanent test |
|---|---|---|
| N04 | an objective-scoped child cannot exist without a canonical same-tenant root (DB trigger) | `R2-N04` (schema suite) |
| N11 | plan admission requires root `missionOwnership: "none"` (every other value and absence refused, zero rows) | `R2-N11` |
| N12 | intervention only on a canonical, queued, unowned, mission-less root | `R2-N12` |
| N18 | replay rejects a verifier whose recorded selection is not internal (`child_selection`) | `R2-N18` |
| N20 | replay rejects child context-snapshot content edits with the fingerprint left intact (`child_context_integrity`) | `R2-N20` |
| N23 | replay rejects a child whose persisted `execution_scope` drifted (`child_scope`) | `R2-N23` |
Where the invariant concerns persisted state, the test forges it with the table's user triggers disabled (modelling direct SQL); each asserts the refusal code,
the exact replay problem code and unchanged row counts, and has a positive control that proves the guard is the cause.

### 19.3 Corrected mutation statistics
Harness now has 42 defined mutants (M01–M42). **M03 is retired as equivalent**: `trustedAuthorization` is not exported
and has exactly two call sites, each preceded by the tenant/actor binding, so the removed check is unreachable; this is
pinned structurally in `maxP005PackageBStructure` rather than by weakening production code. **41/41 applicable
mutants killed, 0 survivors, 0 invalid** (full run, PostgreSQL 16 locally); M37–M42 are the six above. The harness remains
a manual developer tool, not a CI gate.

### 19.4 Positive `scout_execution` coverage
`test/maxP005PackageBR2ScoutExecutionPostgres.test.js` (3 tests): the production reader returns tenant-scoped, observed
`agent_log` and `prospects` evidence for two tenants with differing observation times; admission that *requires*
`scout_execution` evidence commits and its persisted event cites the scout refs, names no foreign tenant, and replays;
a tenant with no scout rows cannot satisfy the requirement and persists nothing. `clients`, `missions`, `touchpoints`,
`agent_log` and `prospects` are minimal stubs of the application schema (the real snapshot schema is not in the
migration set); the acquisition-mission migration is the repository's own.

### 19.5 PostgreSQL 18 evidence
The dedicated workflow now runs `scripts/max-reliability/reportPostgresVersion.cjs`, which starts a disposable instance
and prints the running server's `server_version` as a `::notice` annotation, a log line and a job-summary row, and runs
the network-guard regression before the full lane. Local runs are PostgreSQL 16; the PG18 value is read from the
hosted run for the final SHA (see the final report).

### 19.6 Other
`objectiveReadOnly.js` no longer claims READ ONLY rejects advisory locks (it does not).
