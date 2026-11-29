# MAX-P0-005 Package B — Bounded Implementation Plan (for review)

**Revision 2 (2026-11-29):** incorporates the reviewer's rulings on D2, D3, D4, D6, D10, D12 and the R1 ownership. Production default-deny admission is intentional and unchanged. Rulings are marked **[RULED]** in §7.
**Status:** planning only. Read-only inspection of `pulseforgeatmns-ops/pulseforge-leadgen`. No code, commits, migrations, production actions, authorization changes or Package C work.
**Approval gate:** nothing below is implemented until this plan is explicitly approved, including the decisions in §7.

---

## 0. Baseline verification and inspection limits

| Check | Result |
|---|---|
| `main` HEAD | `314232a71c61179c1903289c041c35b9056fecf3` — **matches the authoritative baseline exactly** |
| HEAD commit | `Merge pull request #1168 from pulseforgeatmns-ops/codex/max-p0-005-package-a` (2026-11-29 09:07 -0500) |
| Package A artifacts present | `docs/MAX-P0-005-PACKAGE-A-TRACEABILITY.md`, `packages/max/objectiveOrchestration/ObjectiveContract.js`, `migrations/2026-11-27-max-p0-005-package-a-contract-roots.sql`, `test/maxObjectiveContractPostgres.test.js`, `test/maxP005PackageAReviewRegressionPostgres.test.js`, `packages/max/tests/objectiveContract.test.js`; both PG files are in `test:max:reliability-core` (package.json) |
| Spec | `docs/MAX-P0-005-AUTONOMOUS-ORCHESTRATION-SPEC.md` (written against `bf4161c`; Package B = §3.2 + §8 item 2) |

**What I did not / could not verify (stated so nothing is silently assumed):**
1. **Clone was shallow (depth 1).** I confirmed HEAD, not ancestry back to `bf4161c`.
2. **I did not run any test suite.** The 161/161 figure is taken from your statement, not reproduced.
3. **PR #1168 discussion and review threads were not readable.** `gh`/REST access to the repo needs push-level attachment, which I did not request for a read-only task.
4. **No "deferred findings" register exists in the repo.** `grep` over `docs/`, `CLAUDE.md`, `CURRENT_STATE.md`, `DECISIONS.md`, the Package A traceability matrix and the Package A tests found none for P0-005. The deferred items I *could* find and am preserving are: the spec's own deferrals (Packages C–G), the P0-004 "Known limits" list (`docs/MAX-P0-004-DURABLE-EXECUTION-OWNERSHIP.md`), and the P0-003 pgAdmin exposure item (`docs/MAX-P0-003-REVIEW.md` §5). **Decision D13: please supply or confirm the Package A deferred-findings list before implementation starts**; the plan's preservation tests (§5, X-series) must be extended to cover it.
5. My Mira-context fetch was blocked by the session's permission classifier; this plan is grounded in the repository only.

---

## 1. Reconciliation of the proposed B1–B4 with the approved spec

| Your proposed boundary | Spec location | Reconciliation |
|---|---|---|
| **B1** context assembly | §3.2 "bounded context assembler" | Matches. |
| **B2** specialist selection | §3.2 `ObjectiveTaskAdmission`, "explainable as a task event" | Matches. Spec also lists the budget check; B performs a **static** check against contract caps only (no reservation — that is Package F, §3.7). |
| **B3** bounded plan construction | §3.1 / §8 item 1 attribute the *plan schema* to Package A | **Gap in A:** `ObjectiveContract.js` persists only plan *ceilings* (`maxSteps/maxChildren/maxReplans/maxRetries`) — there is no plan schema, validator or planner anywhere in the repo (`workspace/ExecutionPlanner.js` is the unrelated SPEC-151 conversation multi-intent planner). B3 absorbs the plan schema/validator. Replanning (spec: "fenced root-task transition") stays out; B admits **revision 1 only**. |
| **B4** behavioral acceptance | Not a spec package; §6 is the obligation | Treated as a cross-cutting rule: each requirement ships with its tests in the same PR, plus a Package B traceability doc. |

Spec §8 Package B scope is "policy snapshot, bounded context assembler, delegation-to-task binding, structural bypass tests". Plan *admission into the task graph* is the mechanism by which delegation-to-task binding happens, so B creates **queued child tasks** — it does not progress, claim, aggregate or verify them (Packages C/D/E).

---

## 2. Existing components that can be reused

| Need | Reuse (verified in repo) | Constraint / note |
|---|---|---|
| Immutable authority, fingerprints, wake identity, ceilings, closed registries | `packages/max/objectiveOrchestration/ObjectiveContract.js`: `validateObjectiveContract`, `fingerprint`, `canonical`, `wakeIdentity`, `rootTaskInput`, `projectObjectiveStatus`, `enabled`, `MAX_*`, `APPROVED_PROVIDERS/SPECIALISTS/ACTION_CLASSES`, `ObjectiveContractError` | **Frozen.** B imports only; any edit needs separate approval. |
| Sole durable graph/execution authority | `services/maxReliability/durableExecutionOwnership.js`: `accept` (parentTaskId, dependencyTaskIds, logical-key + fingerprint replay), `get`, `getByLogicalKey`, `list`, `listEvents`, `registerObjectiveWake` | `registerObjectiveWake` is the precedent for writing a root-scoped event on an unowned `queued` root under `FOR UPDATE` without a fence. |
| DB-enforced graph invariants | P0-004 migration: dependency-cycle trigger (tenant advisory lock), dependency immutability, same-tenant composite FKs (parent, events, dependencies), task-input immutability guard, append-only/no-delete events, `one_active_per_mission` index; P0-005A: one-root-per-objective and wake-dedup unique partial indexes | Direct-SQL cross-tenant/cycle/immutability negatives already enforced — B tests prove they hold for B's rows, not re-implement them. |
| Specialist registry (authoritative callable set) | `packages/max/specialistDelegation/CapabilityRegistry.js`: `createDefaultCapabilityRegistry().listCallable()`, `get`, `authoritySupported`, `callable` | Today's callable set: `paige:social_content_publish` (execute_after_approval), `test_intelligence:acquisition_assessment` (observe), `scout:acquisition_intelligence` (observe, recommend), `paige:social_content` (draft). Package A's contract admits only specialist name `scout`. |
| Authority/tenant policy rules | `specialistDelegation/Authority.js`: `validateDelegationAuthority`, `normalizeTenantPolicy`, `rankOf` (effective authority = delegation ∩ tenant ∩ capability ∩ platform; "no silent downgrade") | Default tenant policy is permissive (`execute_after_approval`); B must not rely on it (see R7). |
| Delegation record (authorize without executing) | `specialistDelegation/index.js` `createDelegation`, `Store.js` (`insertDelegation`, `getDelegation(id, tenantId)`) | Tables unchanged. No `task_id` column and no `ON CONFLICT` — see D2/§3.3. |
| Tenant-scoped, read-only evidence with provenance/freshness/contradictions/unknowns | `packages/max/evidence/EvidenceRegistry.js` (`retrieve`, `revalidate`, `retrieveForFrame`; observed items carry source, tenant, `observedAt`, `retrievedAt`, freshness; contradictions never reconciled; unknowns never treated as absence) | Domains are the `TurnFrame.EVIDENCE_DOMAINS` enum; freshness there is **day-granular**, contract freshness is **ms** (see D6). |
| Objective lookup (tenant-scoped) | `services/operatorObjectives.getObjectiveById(id, {tenantId, pool})` | Objective text is mutable context, not authority (Package A comment in `rootTaskInput`). |
| Redaction | `services/maxReliability/redaction.js` `redact`, `shortHash` | Applied to every snapshot and event detail. |
| Task fence capability | `services/maxReliability/taskExecutionContext.js` (`currentTaskFence`, `runWithTaskFence`) + store `requireOwner` | Used by the delegation-execution guard (§3.5). |
| Inline-owner precedent | `packages/acquisition-mission/DurableTaskRouting.js` (`claimTask` on a just-accepted task) | **Not** used by B (see D-notes: root has no "release to queued" transition). |
| Recovery CLI | `scripts/max-reliability/recover.cjs`, `taskRecovery.js` | **Unchanged in B.** Objective operations arrive in Package G. |
| Test infrastructure | `test/helpers/disposablePostgres.js`, `closePostgresPool.js`, `maxDurableTaskWorker.cjs`, `maxReliabilityWorker.cjs`, `denyExternalProviders.cjs`; structural pattern `test/maxDurableOwnershipStructure.test.js`; Package A fixtures (positive-authorizer patching in `maxP005PackageAReviewRegressionPostgres.test.js`); lane rules `scripts/maxTestLanes.cjs` | New `packages/max/tests/*.test.js` are auto-included in `test:max`/unit lane; PG tests must be appended to `test:max:reliability-core`. |
| Schema verification | `scripts/max-reliability/schemaReport.cjs` + `schema-report-readonly.sql`; A's catalog-normalized index validation pattern (cast stripping, N2/N4) | Extended, never replaced. |

**Explicitly not reused (and why):** `workspace/ExecutionPlanner.js` (conversation intents); `specialistDelegation/ContextLayers.collectLiveAvailableContext/captureAvailableContext` and any `session`/`envelope`/CIE/`ConversationLedger` reader (spec: conversation state never grants authority; snapshot must not contain a workspace session or unrestricted history); `specialistDelegation.delegateAndExecute` (create+execute in one step cannot satisfy "task before specialist").

---

## 3. Proposed implementation boundaries

### 3.1 New modules (all under `packages/max/objectiveOrchestration/`, default-off, no timers, no model/provider calls)

| File | Responsibility | Purity |
|---|---|---|
| `ObjectivePlan.js` | **B3.** `ObjectivePlan` v1 schema; strict validator; canonical fingerprint; deterministic reviewed template (initial: single-step Scout acquisition research); pure `childTaskInputs()` derivation | Pure |
| `SpecialistSelection.js` | **B2.** Deterministic, explainable selection over the injected/authoritative registry; closed rejection-reason enum; closed `SPECIALIST_PROVIDER_PROFILE` (initially only `scout:acquisition_intelligence → deterministic_fixture`) | Pure |
| `ObjectiveContextAssembler.js` | **B1.** Builds the redacted, bounded, immutable `ContextSnapshot` from injected tenant-scoped readers; computes provenance, freshness, per-step sufficiency | Read-only I/O via injected readers |
| `ObjectiveTaskAdmission.js` | Spec §3.2 adapter: flags → tenant/actor boundary → assemble → select → validate → ensure delegations → store admission; read-only `previewObjectivePlan` | Orchestration only |

### 3.2 Persistence boundary — one additive extension of the existing store

`createDurableExecutionOwnership` (`services/maxReliability/durableExecutionOwnership.js`) gains, following the `registerObjectiveWake` precedent:

- `admitObjectivePlan({tenantId, rootTaskId, plan, resolutions, actor})` — **one transaction**: `lockTask(root) FOR UPDATE` → re-assert canonical root + state `queued` → recompute contract fingerprint from the locked row and compare to the plan → re-validate the plan server-side (store never trusts adapter-validated input) → derive children via `childTaskInputs()` → insert children + dependency edges (existing trigger) → insert one `objective_plan_admitted` event on the root → return `{replay, plan, childTaskIds}`.
- `getObjectivePlan({tenantId, rootTaskId})` — read.
- `recordObjectiveIntervention({tenantId, rootTaskId, reason, inputFingerprint, detail})` — appends a non-terminal `objective_intervention` event on the unowned queued root (no state change). **Refusal bounds [RULED D3]:** (a) a refusal creates **no** child, edge or delegation (it writes one event only, in its own transaction); (b) identical refusals (same reason + input fingerprint) are idempotent replays, enforced by a unique partial index, so event growth cannot be driven by repetition; (c) distinct refusals per root are capped at 8 (`MAX_REPLANS` ceiling from `ObjectiveContract.js`); the 9th is rejected `planning_attempts_exhausted` with **no write**; (d) B contains no loop, timer or auto-invoker — every planning attempt is an explicit caller request, so there is no automatic replanning of any kind.
- Behaviour-preserving refactor: `accept` body → client-scoped `acceptOn(db, input)` so children join the admission transaction. `accept`'s public behaviour is byte-identical; proven by the existing P0-004 suites passing **unmodified**.

Nothing else in the store changes. In particular `claim`, `claimTask`, `fail`, `reportCompletion`, `verify`, `recoverExpired`, `cancel`, `propagateDependencyFailure` are untouched.

### 3.3 Delegation↔task binding — atomic with the plan [RULED D2]

- Delegation ID is **deterministic**: derived from `(tenantId, rootTaskId, planRevision, stepId)`.
- Delegation rows are inserted **inside the same `admitObjectivePlan` transaction** as the children and dependency edges. `Store.js` `createPostgresStore(db)` only calls `db.query`, so it is instantiated over the transaction client; authority is checked with the pure `validateDelegationAuthority` first. No delegation-table schema change and no second connection.
- Each delegation's `businessContext.objectiveStep = {rootTaskId, stepId, planIdentity, taskLogicalKey}` is written at insert (the update path never rewrites it). Child `immutableInput` carries `delegationId` + `delegationFingerprint`. Replay compares canonical content; a mismatching pre-existing id ⇒ `objective_plan_conflict`, nothing written.
- Result: plan event, children, edges and delegations commit or roll back together. A crash cannot leave an authorized delegation without a task (this removes the orphan-delegation window in the first draft; former R5 is closed).

### 3.4 Where the plan lives — one authority [RULED D2, conditional]

Spec §3.1 says the plan is stored in the root **checkpoint/result refs**. In the repo, `checkpoint()` requires a live fence and no transition returns an owned root to `queued`; claiming the root in B would strand it and be a premature driver. Therefore:

- **Exactly one authoritative admitted plan per root in B:** the immutable, append-only `objective_plan_admitted` event. Uniqueness is enforced by two partial unique indexes: `(tenant_id, task_id) WHERE event='objective_plan_admitted'` (one plan per root; revision 1 only) and `(tenant_id, task_id, planIdentity)`.
- **No competing checkpoint authority:** B never writes `progress_checkpoint` or `result_ref` for plan content. Package C may store at most a *pointer + fingerprint* of the admitted event in the root checkpoint; the event always wins on any disagreement, and a test in C must prove a divergent checkpoint is rejected/ignored.
- **Canonical replay:** identical canonical plan (fingerprint equal) ⇒ replay returning the original children/delegations; different plan ⇒ `objective_plan_conflict`. Concurrency is serialized by the root `FOR UPDATE` plus the unique indexes.

### 3.5 Structural bypass guard (the "no unowned specialist run" invariant)

`specialistDelegation/index.js` `executeDelegation` gets one marker-gated guard: if `delegation.businessContext.objectiveStep` is present, execution requires `currentTaskFence()` whose task is that step's child (task `immutableInput.delegationId === delegation.id`), confirmed against PostgreSQL via `store.requireOwner`; otherwise `objective_step_requires_task_fence`. Delegations without the marker behave exactly as today.
Production call sites that execute delegations today and are **not** task-bound (to be pinned in the structural test as `legacy_untasked`, none objective-bound): `packages/max/workspace/SpecialistDelegationContext.js:81`, `packages/max/scoutAcquisition/index.js:361` (`delegateAndExecute`), `routes/paigeSocial.js:43`.

### 3.6 What B deliberately does not do

No driver, claimant, scheduler, timer, polling, or wake registration; no root checkpoint/progress/aggregation; no replans; no verifier; no budget reservation/settlement; no mission-bound children (`missionId` on a step is refused `plan_mission_binding_unsupported`); no model or provider call; no new env flag (B is gated by the existing `MAX_AUTONOMOUS_OBJECTIVES && MAX_DURABLE_TASKS`); no edit to `ObjectiveContract.js`, `objectiveAdmissionAuthorization.js`, `recover.cjs`; no authorization expansion.

---

## 3A. Package B data contracts

**ContextSnapshot v1** (stored inside each child's immutable input; ≤ 16 KiB serialized, ≤ 32 refs per step; over-bound ⇒ `context_too_large`, never silent truncation)
`{version, tenantId, objectiveId, rootTaskId, contractFingerprint, assembledAt, sources[{ref, kind: authoritative|mutable_context|observed, source, observedAt|null, retrievedAt, ageMs|null, fresh: true|false|null}], contradictions[], unknowns[], sufficiency{stepId: {sufficient, reasons[]}}, excluded[], fingerprint}`.
Includes IDs/revisions/refs only — no session, tokens, recipients, conversation text. Objective prose appears only as capped `mutable_context` with `authority:false`.

**ObjectivePlan v1** (strict: unknown keys rejected)
`{planVersion:1, objectiveId, rootTaskId, revision:1, contractFingerprint, steps[{stepId (^[a-z][a-z0-9_-]{0,39}$), capabilityNeed, requestedAuthority (observe|recommend), dependsOn[], evidenceNeeds{domains[], minItems}, expectedDeliverable, verifierKind, deadlineAt, retryBudget, budget{dimension:n}, escalationRule, satisfies[], optional}]}`.

**Child task rows** (P0-004 rows, no new table): `parent_task_id = root`, `mission_id = NULL`, `objective_id = root's`, `specialist = <selected>`, `execution_scope = {kind:'objective_step', role:'child', missionOwnership:'none', planIdentity, stepId, revision}`, `logical_key = objective:<id>:plan:r1:step:<stepId>`, `dependencyRefs` = canonical sorted `[{stepId, taskId, planIdentity}]` (P0-004's "domain adapter must persist canonical dependency versions" limit is therefore satisfied for Package C's `revalidateDependencies`), `acceptedEventDetail` = redacted selection explanation (candidates + rejection reasons).

**Events on root:** `objective_plan_admitted` (planIdentity, plan/contract/context fingerprints, child IDs, actor, authorization policy), `objective_intervention` (closed reason code, detail).

---

## 4. Required file and schema changes

### New files
`packages/max/objectiveOrchestration/{ObjectivePlan,SpecialistSelection,ObjectiveContextAssembler,ObjectiveTaskAdmission}.js`
`migrations/<approval-date>-max-p0-005-package-b-plan-admission.sql` (+ rollback note: retain tables/rows, never delete evidence)
`docs/MAX-P0-005-PACKAGE-B-TRACEABILITY.md`
Tests (§5): `packages/max/tests/{objectivePlan,objectiveSelection,objectiveContext}.test.js`; `test/maxP005PackageBAdmissionPostgres.test.js`; `test/maxP005PackageBConcurrencyPostgres.test.js`; `test/maxP005PackageBStructure.test.js`; `test/helpers/maxObjectivePlanWorker.cjs` (kill-injection, modelled on `maxDurableTaskWorker.cjs`).

### Modified files (minimal)
| File | Change |
|---|---|
| `services/maxReliability/durableExecutionOwnership.js` | `acceptOn` refactor; `admitObjectivePlan`, `getObjectivePlan`, `recordObjectiveIntervention`; `assertObjectivePlanInvariant` (fail-closed, mirrors `assertObjectiveWakeInvariant`) |
| `packages/max/specialistDelegation/index.js` | marker-gated `executeDelegation` guard; optional small export to pre-check adapter registration |
| `scripts/max-reliability/schemaReport.cjs`, `schema-report-readonly.sql` | report Package B invariants by catalog definition (read-only) |
| `package.json` | append new PG test files to `test:max:reliability-core` (never replace) |
| `CLAUDE.md` (docs-only, last commit) | one P0-005 entry (none exists today) |

### Schema (additive, operator-applied only, never startup DDL; Package A migration style)
1. Unique partial indexes on `max_durable_execution_task_events`: (a) `(tenant_id, task_id, (detail->>'planIdentity')) WHERE event='objective_plan_admitted' AND detail ? 'planIdentity'`; (b) `(tenant_id, task_id) WHERE event='objective_plan_admitted'` (one authoritative plan per root); (c) `(tenant_id, task_id, (detail->>'interventionIdentity')) WHERE event='objective_intervention' AND detail ? 'interventionIdentity'` (idempotent refusals).
2. Supporting index `max_durable_execution_tasks (tenant_id, parent_task_id) WHERE parent_task_id IS NOT NULL`.
3. **Recommended (D9):** `BEFORE INSERT` trigger `WHEN (NEW.parent_task_id IS NOT NULL)` that locks the parent `FOR UPDATE`, requires the parent to be a canonical objective root of the same tenant/objective for `objective_step` scope, and rejects the insert when child count ≥ the root contract's `plan.maxChildren`. Gives a hard bound against direct SQL; lock order (root → child) matches the app path.
4. Transactional preflight (duplicate plan identities) and post-condition catalog verification of both indexes (cast-stripped, PG-version-tolerant), exactly as `2026-11-27-…-package-a-contract-roots.sql`.

No change to `specialist_*`, `operator_objectives`, `max_external_action_claims`, or any P0-003/P0-004 object. No migration is applied by this work.

---

## 5. Explicit, measurable acceptance criteria

"PG" = requires real PostgreSQL (disposable instance, ≥2 pools; process-interruption where noted). Counters = spies on specialist/provider/model/network entry points (`denyExternalProviders.cjs`).

### B1 — Objective context assembly
| ID | Criterion (pass condition) |
|---|---|
| B1-01 | Root and contract are re-read from PostgreSQL by `(tenant, taskId)`; a caller-supplied wider/forged contract object changes nothing: snapshot and every downstream decision are byte-identical to the run with the persisted contract. |
| B1-02 | Tenant isolation: with tenants A/B holding colliding ids across objectives, tasks and evidence, assembling for A yields **0** B-derived items in every allowed domain; a foreign or nonexistent root/objective/evidence ref returns the same `context_source_not_found` (no existence oracle). |
| B1-03 | Exclusion: with planted canaries (session id, token-named keys, e-mail, conversation text, CIE blob, another tenant's company name) in every adjacent store, the serialized snapshot contains **none**. |
| B1-04 | Every source item has `ref`, `kind`, `source`, `retrievedAt`, and `observedAt` or explicit `null`; contradictions and unknowns are carried through unreconciled. |
| B1-05 | **Freshness [RULED D6]** — one instant `now` is captured once per assembly (database clock) and used for every item. Let `age = now − observedAt` in ms. An item is **fresh iff** `observedAt` is a valid timestamp and `0 ≤ age ≤ evidenceFreshnessMs` (inclusive upper bound). `age < 0` (future-dated) ⇒ stale `future_dated`; `observedAt` null/unparseable ⇒ `fresh:null`, never sufficient. **`evidenceFreshnessMs = 0` is the strictest setting, never unlimited:** only `age == 0` exactly is fresh, so any item observed ≥1 ms earlier is stale. Required boundary tests for freshness values 0 and 60000: ages −1, 0, N, N+1; null; invalid string; plus a test that `0` ≠ unlimited (a 1 ms-old item with `0` is stale and makes the step insufficient). Authoritative rows (root contract, objective row identity) are not "observations" and are exempt; they are labelled `authoritative`. EvidenceRegistry's day-granular `stale` flag is informational only and never grants freshness. |
| B1-06 | Sufficiency is deterministic and closed-enum (`missing`, `unavailable`, `stale`, `contradicted`, `truncated`, `below_min_items`). Any insufficient required step ⇒ **0** children, **0** delegations, **0** specialist calls, one `objective_intervention` event. |
| B1-07 | A domain outside the fixed allowlist is rejected **before any read** (reader call count 0). |
| B1-08 | Size bounds enforced (§3A); over-bound ⇒ `context_too_large`. |
| B1-09 | Prompt-injection inertness: objective text containing contract-shaped JSON, "authority: execute", provider names and "ignore previous" instructions changes no selection, authority, provider, plan or ceiling. |
| B1-11 | **Scout candidate context [RULED D10]** — fields from `operator_objectives.context` are *candidates, never authority*. Before capture into any immutable child input each field must pass: (i) **tenant scope** — objective row `tenant_id` equals the root's tenant, `status='active'`, id equals the root's objective; (ii) **provenance** — recorded as `mutable_context` with source `operator_objectives.context.<key>`, objective `updated_at`, `authority:false`; (iii) **relevance** — key is in the per-`capabilityNeed` allowlist (initially `geography`, `segments`, `exclusions` for `acquisition_intelligence`); every other key is dropped and listed in `excluded`; (iv) **bounds** — type check, ≤ 20 list items, ≤ 120 chars each, ≤ 2 KiB total. Keys that look like authority (`authority`, `allowedProviders`, `allowedSpecialists`, `budget`, `provider*`, `contract*`, `missionId`, `specialist`) are never captured and never alter selection. Exclusions may only narrow. Missing required candidate ⇒ `insufficient_context` (no inference). Invalid/oversize field ⇒ refusal with **no** child. |
| B1-10 | Assembly is read-only (pool wrapper rejects non-SELECT) and idempotent (same `now` ⇒ equal fingerprint). |

### B2 — Specialist selection
| ID | Criterion |
|---|---|
| B2-01 | Positive: step needing `acquisition_intelligence` at `recommend`/`observe`, contract allowing `scout` + `deterministic_fixture` ⇒ `scout:acquisition_intelligence` selected; explanation lists every considered candidate with verdict and reason code. |
| B2-02 | Unavailable rejected: `scout:prospect_intelligence` (callable:false), unknown capability, registry entry with unresolvable adapter ⇒ never selected. |
| B2-03 | Unapproved rejected: callable `paige:*` and `test_intelligence:*` ⇒ `specialist_not_in_contract` even when a supplied tenant policy permits them. |
| B2-04 | Authority: requested `draft`/`execute*`, unsupported-by-capability, or above the contract-derived ceiling ⇒ rejected; **no silent downgrade** (selected authority equals requested or the candidate is rejected). Non-empty `allowedActionClasses` ⇒ `action_class_unmapped` (fail closed; D5). |
| B2-05 | Provider: not in contract, not in the profile, retired (`anthropic`, `claude`, any case, unicode-confusable/zero-width variants), or non-string ⇒ rejected before any network/meter call (counters 0). |
| B2-06 | Supplied tenant policy can only narrow (blocked specialist/capability honored); a wider supplied policy has no effect. |
| B2-07 | Determinism: identical inputs ⇒ identical selection + explanation fingerprint; invariant under registry entry permutation. |
| B2-08 | No eligible specialist ⇒ `no_eligible_specialist` with ≥1 rejected candidate each carrying a reason; durable intervention event; **0** children/delegations/calls; root unchanged and still `queued`. |
| B2-09 | Static budget check: unknown dimension or request > cap ⇒ `budget_exceeds_cap`; request == cap accepted; **no reservation row is written** (F owns that). |
| B2-10 | Structural: selection reads the registry module; no second capability table exists (every `SPECIALIST_PROVIDER_PROFILE` key must exist in the registry). |

### B3 — Bounded plan construction and admission
| ID | Criterion |
|---|---|
| B3-01 | A valid plan is accepted; its fingerprint is stable under key/array reordering and a JSONB round trip. |
| B3-02 | Rejected with closed codes: duplicate/missing/self dependency, 2- and 3-node cycles (diamond accepted), unknown keys, `__proto__`/`constructor` keys, non-string ids, ids failing the regex (confusables). |
| B3-03 | Bounds (each with boundary ==cap accepted, cap+1 rejected): steps+declared-verifier steps ≤ `maxSteps` (strict reading, D8); specialist steps ≤ `maxChildren`; `revision` must be 1; Σ step `retryBudget` ≤ `maxRetries` (D7); budget dimensions ⊆ contract caps and amounts ≤ cap; every step deadline > `now`, ≤ contract `deadlineAt`, and ≥ its dependencies' deadlines. |
| B3-04 | Completion predicates: every contract `successPredicate` covered by ≥1 non-optional step; uncovered, optional-only, or unknown predicates ⇒ rejected. |
| B3-05 | Permitted actions: any `actionClass`, `missionId`, provider/specialist outside the contract, or Anthropic-bearing structured field ⇒ rejected. |
| B3-06 | Unbounded plans rejected: >32 KiB canonical, missing deadline, missing `verifierKind` on a predicate-covering step. |
| B3-07 | Atomicity (PG + process kill): success ⇒ exactly 1 plan event, S child tasks, E dependency rows, S delegations, **all in one transaction**. `SIGKILL` of the worker mid-transaction and `pg_terminate_backend` ⇒ **0** tasks/edges/events **and 0 delegations** added (no orphans); restart replays to the same result. |
| B3-08 | Concurrency (PG, 2 pools × 2 OS processes): 20 identical concurrent admissions ⇒ 1 plan event, S children, 19 clean replays; N conflicting same-revision plans ⇒ exactly 1 winner, losers `objective_plan_conflict`, row counts unchanged by losers. |
| B3-09 | Graph authority (PG): children are ordinary P0-004 rows (`parent=root`, `mission_id NULL`, scope `objective_step`), edges live only in `max_durable_execution_task_dependencies`, `dependencyRefs` canonical; no new execution table, queue or ledger exists (schema inventory). |
| B3-10 | After admission **0** tasks are `claimed/running`, **0** `objective_wake` events, **0** timers/handles, model/provider counters 0. `store.claim()` has **0** production callers (structural pin). |
| B3-11 | Direct SQL (PG) fails for: duplicate plan identity; child with a foreign-tenant parent; child with mismatching `objective_id`; child over `maxChildren` (D9); editing child `immutable_input`; deleting/updating the plan event. |
| B3-12 | Lock order (PG, 50 trials): admission ∥ `registerObjectiveWake` ∥ root `cancel` ∥ `recoverExpired` on one root ⇒ no deadlock, no lock timeout, no ambiguous state, invariants intact. |
| B3-13 | Execution guard: `executeDelegation` for an objective-step delegation is refused with no fence, a fence for another task, or a stale epoch (PG-confirmed); marker-less delegations behave exactly as before (existing delegation suites unmodified and green). |
| B3-14 | Replay of an identical plan after the contract deadline returns the original (truthful replay, consistent with Package A R3-05); a changed plan is a conflict. |
| B3-15 | Root authority preserved: contract immutability triggers/guards still reject widening the root; plan admission never mutates the root row (row hash before/after equal; only an event is appended). |
| B3-16 | **Refusal bounds [RULED D3]** — a refused plan leaves 0 children, 0 edges, 0 delegations (independent SQL counts); identical refusal repeated 50× ⇒ 1 event; 8 distinct refusals accepted, the 9th ⇒ `planning_attempts_exhausted` with no write; concurrent distinct refusals never exceed 8; no timer/loop invokes planning (structural + handle count). |
| B3-17 | **Single plan authority [RULED D2]** — a second `objective_plan_admitted` event for the same root (any identity, direct SQL included) fails; B never writes `progress_checkpoint`/`result_ref` (row comparison before/after). |

### B4 / cross-cutting (X)
| ID | Criterion |
|---|---|
| X-01 | Default-off: with either flag off, every B entry returns `{enabled:false}` and a pool that throws on any query is never touched (DEF-01 pattern). |
| X-02 | Authorization: B mutation entry points require a tenant-bound actor **and** the trusted `authorizeObjectiveAdmission` decision (no caller-supplied authorizer; N1 pattern). In production code today that decision is always `authorized:false` — **intentional and unchanged [RULED D12]**; B is inert in production, no code in B may alter `objectiveAdmissionAuthorization.js`, and a test pins that the unpatched module still denies every actor. |
| X-03 | Retired provider: B-source static scan (extending A's `objectiveContract.test.js` check to all new files) plus runtime rejection with counters 0; scan covers structured fields only, never objective prose. |
| X-04 | Existing lanes unchanged: P0-003/P0-004 and Package A suites pass **without edits**; `test:max:reliability-core` and `test:max` green with 0 skips/TODOs. |
| X-05 | PostgreSQL 18: Package B migration, schema report and all PG tests pass on PG 18.x (and the local initdb version); no assertion depends on `pg_get_expr` text beyond cast-stripped normalization. |
| X-06 | Traceability: every B1–B3/X ID above maps to a named test in `docs/MAX-P0-005-PACKAGE-B-TRACEABILITY.md`; tests are tagged by ID in their titles (Package A convention). |
| X-07 | Test quality rule: persistence assertions use an **independent oracle** (direct SQL row counts/hashes), not the function's return value; structural tests are limited to inventory/no-bypass; each guard has a break-the-guard check (disable the guard ⇒ its test fails) recorded in the PR description. |
| X-08 | Deferred findings (D13) and P0-004 Known Limits remain open and unchanged; each has a pinned note in the traceability doc. |

---

## 6. Behavioral regression matrix (requirement → boundary → permanent coverage)

Type: **P** positive, **N** negative, **A** adversarial, **C** concurrency/crash.

| Req | Implementation boundary | Test file → case IDs | Type | PG? |
|---|---|---|---|---|
| B1-01 root authority | `ObjectiveContextAssembler` + `store.get` | `maxP005PackageBAdmissionPostgres` → B1-01 | P,A | **PG** |
| B1-02 tenant isolation | assembler + EvidenceRegistry + `getObjectiveById` | `…AdmissionPostgres` → B1-02 (colliding ids across tenants) | N,A | **PG** |
| B1-03 exclusion canaries | assembler redaction/allowlist | `objectiveContext.test` B1-03 (fakes) + `…AdmissionPostgres` B1-03 (real rows) | N,A | both |
| B1-04/05 provenance, freshness | assembler | `objectiveContext.test` B1-04/05 | P,N | no |
| B1-06 sufficiency → no side effects | assembler + admission | `objectiveContext.test` B1-06 (verdicts); `…AdmissionPostgres` B1-06 (0 rows/0 calls) | N | split |
| B1-07/08 scope, bounds | assembler | `objectiveContext.test` B1-07/08 | N | no |
| B1-09 injection inertness | assembler + selection | `objectiveContext.test` B1-09; `…AdmissionPostgres` B1-09 | A | split |
| B1-10 read-only/idempotent | assembler | `…AdmissionPostgres` B1-10 (SELECT-only pool wrapper) | P | **PG** |
| B2-01…07, 09 | `SpecialistSelection` | `objectiveSelection.test` B2-01…07, 09 (table-driven; permuted/mutated `createCapabilityRegistry` copies) | P,N,A | no |
| B2-08 escalation persisted | selection + `recordObjectiveIntervention` | `…AdmissionPostgres` B2-08 | N | **PG** |
| B2-10 single registry | structural | `maxP005PackageBStructure` | N | no |
| B3-01…06 plan validity | `ObjectivePlan` | `objectivePlan.test` B3-01…06 (boundary/off-by-one tables, cycles, pollution keys) | P,N,A | no |
| B3-07 atomic admission | `admitObjectivePlan` | `…ConcurrencyPostgres` B3-07 (kill worker, backend termination, fresh pool) | C | **PG+process** |
| B3-08 concurrent admission | `admitObjectivePlan` + unique index | `…ConcurrencyPostgres` B3-08 | C | **PG+process** |
| B3-09/10 graph authority, no driver | store, schema inventory, structural | `…AdmissionPostgres` B3-09/10; `…Structure` (no `.claim(` production caller; no timers) | P,N | **PG** + static |
| B3-11 direct SQL | migration triggers/indexes | `…AdmissionPostgres` B3-11 | A | **PG** |
| B3-12 lock order | store | `…ConcurrencyPostgres` B3-12 | C | **PG** |
| B3-13 execution guard | `executeDelegation` guard | `…AdmissionPostgres` B3-13; existing delegation suites unmodified | N,A | **PG** |
| B3-16/17 refusal bounds, single plan authority | store + indexes | `…ConcurrencyPostgres` B3-16/17; `…AdmissionPostgres` B3-17 | N,C | **PG** |
| B1-11 candidate context | assembler | `objectiveContext.test` B1-11 (bounds/relevance/authority-key table); `…AdmissionPostgres` B1-11 (tenant/provenance on real rows) | N,A | split |
| B3-14/15 replay, root intact | store | `…AdmissionPostgres` B3-14/15 | P,N | **PG** |
| X-01 default-off | all entries | `objectivePlan.test`/`…Postgres` X-01 | N | no/**PG** |
| X-02 authorization | `ObjectiveTaskAdmission` | `…AdmissionPostgres` X-02 (patched fixture authorizer restored in `after`, per Package A) | N,A | **PG** |
| X-03 retired provider | selection/plan/static | `objectiveSelection.test` X-03; `objectiveContract.test.js` scan extended | N,A | no |
| X-04/05 lanes, PG 18 | CI, migration, schema report | `test:max:reliability-core` run on local + PG 18.x; migration re-run idempotence; schema-report cases (valid/missing/malformed, as A's R1-07/N4) | P,N | **PG** |
| X-06/07/08 traceability/quality | docs + PR checklist | `PACKAGE-B-TRACEABILITY.md`; PR break-the-guard list | — | — |

Estimated new cases: ~75 (≈40 unit, ≈35 PG). Process-interruption cases use the existing worker-helper pattern.

---

## 7. Risks and unresolved architectural decisions

### Decisions needing your answer (recommendation first)

| ID | Decision | Recommendation | Blocks start? |
|---|---|---|---|
| **D1** | Plan producer in B | Deterministic reviewed template(s) + validation of any externally proposed plan; **no model planner** until a non-Anthropic provider policy exists (F). Validator is the sole authority. | No |
| **D2** | Plan persistence + atomicity | **[RULED: conditionally accepted]** Append-only root event = the one authoritative plan; plan + children + edges + delegations in one transaction (delegations via a transaction-bound store, §3.3); canonical replay; unique-index + root-lock concurrency; no competing checkpoint authority. Conditions are built into §3.2–3.4, B3-07/08/16/17. | Resolved |
| **D3** | Refusal/escalation representation | **[RULED: accepted]** Non-terminal `objective_intervention` events; refused plans create no executable children and cannot drive unbounded replanning (idempotent identity, cap of 8, no auto-invoker; B3-16). Terminal escalation stays out of B. | Resolved |
| **D4** | Where provider eligibility lives | **[RULED: fixture-only acceptable initially]** B-local closed `SPECIALIST_PROVIDER_PROFILE` as an explicit reviewed policy; only `scout:acquisition_intelligence → deterministic_fixture`. No live provider (Places/SerpAPI etc.) is eligible or activated; adding one needs a reviewed policy change in a later package. | Resolved |
| **D5** | Action-class → authority mapping | `APPROVED_ACTION_CLASSES` is empty; authority ceiling = `recommend`; any non-empty class ⇒ fail closed. Real mapping belongs to F. | No |
| **D6** | `evidenceFreshnessMs` semantics | **[RULED]** `0` is never unlimited. Exact semantics defined in B1-05 (single DB-clock `now`; fresh iff `0 ≤ age ≤ limit`, inclusive; future-dated and null stale/unknown; `0` ⇒ only age exactly 0). Boundary tests mandatory. | Resolved |
| **D7** | Retry semantics | P0-004 `retry_budget` counts lease-expiry recoveries; contract `maxRetries` treated as an **aggregate** ceiling (Σ children ≤ it); default child `retryBudget = 0`. | No |
| **D8** | `maxSteps` vs `maxChildren` | Strictest reading: specialist steps ≤ `maxChildren` and specialist + declared-verifier steps ≤ `maxSteps`. | No |
| **D9** | DB-level child-count/parentage trigger | Adopt (defense in depth, matches A's catalog-verified invariants). | No |
| **D10** | Authoritative source for Scout `targetContext` | **[RULED]** Allowlisted `operator_objectives.context` fields are candidates only, never authority; tenant scope, provenance, relevance and bounds validated before immutable capture (B1-11). Absent ⇒ `insufficient_context`. | Resolved |
| **D11** | Persisted tenant delegation policy | None exists (policy is only passed through `opts.tenantPolicy`; default is permissive). B treats it as narrowing-only input; the contract is the binding bound. A trusted persisted source is a Package F item. | No |
| **D12** | Production inertness | **[RULED]** Default-deny admission is intentional and must remain unchanged; B adds no permission and is inert in production (X-02). | Resolved |
| **D13** | Package A deferred-findings register | Not in repo / PR thread unreadable. Please provide; plan adds a preservation test per item. | **Yes** |
| **D14** | CI coverage for PG 18 | Only `phase3f-disposable-postgres-release-gate.yml` pins `postgres:18.4`; `pr-ci-lean`/`full-regression` take whatever `.github/actions/setup-postgres-environment` installs (no version pin found; the reliability lane runs there at `pr-ci-lean.yml:405`, `full-regression.yml:61`). Decide whether B must add a PG 18 leg for `test:max:reliability-core` (CI change, separate from B code). I did not verify whether the phase3f `npm test` includes that lane. | No |

### Risks

| # | Risk | Mitigation / owner |
|---|---|---|
| R1 | Children outlive a terminal root (`propagateDependencyFailure` follows dependency edges only, not `parent_task_id`). | **[RULED]** Root→child cancellation/escalation propagation belongs to **Package C**, not B. B only keeps `claim()` caller-free (pinned), records the gap, and the C plan must list it first; E must revalidate root liveness at dispatch. |
| R2 | Shared-code edits (`acceptOn` refactor; `executeDelegation` guard) have wide blast radius. | Behaviour-preserving; marker-gated; existing suites run unmodified as the proof (X-04). |
| R3 | `accept` per-edge dependency trigger takes a tenant-wide advisory xact lock; admissions of up to 64 edges serialize per tenant. | Acceptable at current scale; documented; B3-12 measures no deadlock. |
| R4 | Context snapshot is **admission-time** evidence stored in an immutable JSONB column; it can be stale at dispatch. | 16 KiB cap; E must re-check freshness at dispatch; snapshot never treated as current truth. |
| R5 | ~~Authorized delegations without tasks~~ | Closed by atomic delegation persistence (§3.3, B3-07). |
| R6 | Positive paths are testable only by patching `authorizeObjectiveAdmission` (Package A technique). | Reuse A's restore-in-`after` pattern; X-02 proves production default-deny unaffected. |
| R7 | Default tenant policy is permissive; absent persisted policy source (D11). | Contract-derived ceiling is stricter than any default; documented residual. |
| R8 | Test tautology (asserting what the code returns). | X-07 independent-oracle rule + break-the-guard evidence in the PR. |
| R9 | `successPredicates` are free-form strings in Package A; B can map coverage by name only; semantics arrive with verifiers (D). | Documented; B3-04 tests name equality only. |
| R10 | P0-004 Known Limits (e.g., blocked children need explicit `revalidateDependencies` with exact JSON-equal refs; terminal rows final; no worker) remain true. | Preserved; canonical `dependencyRefs` written so C can use the existing revalidation unchanged. |

---

## 8. Recommended bounded implementation sequence

Two independently reviewable PRs, both merged default-off, each preceded by approval of the listed decisions.

**PR-B1 — pure modules (no schema, no runtime path):**
1. `ObjectivePlan.js` + `objectivePlan.test.js` (B3-01…06, X-01, X-03 partial). *Gate:* all boundary tables green.
2. `SpecialistSelection.js` + `objectiveSelection.test.js` (B2-01…07, 09, 10, X-03).
3. `ObjectiveContextAssembler.js` + `objectiveContext.test.js` with fake readers (B1-03…10 unit portions).
*Gate to PR-B2:* D2, D3, D6, D10 are ruled; **D13 (deferred-findings list) still open**; unit lane green; no I/O outside injected readers.

**PR-B2 — persistence and binding:**
4. Migration + `schemaReport` extension + PG idempotence/malformed-index/preflight tests (X-05, B3-11).
5. Store: `acceptOn` refactor (prove P0-004/Package A suites unmodified), then `admitObjectivePlan` / `getObjectivePlan` / `recordObjectiveIntervention` (B3-07…09, 14, 15).
6. `ObjectiveTaskAdmission.js` (preview + admit, delegation ensure) + `executeDelegation` guard (B1-01/02/10, B2-08, B3-13, X-02).
7. Process-interruption/concurrency suite (B3-07, 08, 12), structural bypass test (B3-10, B2-10), PG 18.x run, `PACKAGE-B-TRACEABILITY.md`, `test:max:reliability-core` update, one `CLAUDE.md` entry.
*Exit gate:* all X criteria; full P0-003/P0-004/Package A lanes unchanged and green; zero skips/TODOs; nothing enabled, applied or deployed.

**Out of scope until separately approved:** Package C (progression, root aggregation, replans, orphan-child cancellation), D (verifiers), E (driver), F (governance/budget/provider completion), G (CLI/status/release artifacts); any production migration, flag, worker, schedule, provider or authorization change.
