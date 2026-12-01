# MAX P0-005 Package D — approved refinements, D0 findings and traceability (D-A)

Status: **D-A candidate for focused independent review. Not merged. Not deployed.** Baseline `1ef7af96781f3093aaf2d83c00d5907421eab020`.
The original approved plan is retained unchanged in `docs/MAX-P0-005-PACKAGE-D-PLAN.md`. This document records what the approval added
and what D-A actually delivers, with its limits. D-B (registry, closed predicate catalog, composite verifier, evidence adapters) starts only
from the accepted D-A baseline.

## 0. Identifier namespaces (the plan reused `D-n` for two different things)

| Namespace | Meaning | Where defined |
|---|---|---|
| `PD-A1`…`PD-A19` | Package D **acceptance criteria** (the plan's §8 `D-1`…`D-19`, renumbered) | plan §8 |
| `PD-R1`…`PD-R11` | Package D **approved decisions** (the plan's §9 `D-1`…`D-11`, renumbered) | plan §9 |
| `PD-F1`…`PD-F6` | The **six refinements** attached to the approval | §1 below |
| `N-1`…`N-6`, `D9`, `D13`, `E2/E4/E8`, `C2 r3` | **Inherited** findings from Packages A–C; they keep their own IDs | Package C closeout, Package B traceability §5 |

Test identifiers are `PD-<area>n` in `test/maxP005PackageDVerificationPostgres.test.js` (R runtime, E interface, A authority, T attempts,
D deadline, S stale refresh, K kinds, V verdict), `DS-n` (schema) and `D-Sn` (structure).

## 1. The approval's refinements and where D-A answers them

| Ref | Requirement | D-A implementation | Tests |
|---|---|---|---|
| PD-F1 | Aggregate source runtime; `statement_timeout` is not an aggregate bound | One absolute deadline per source run (`objectiveVerificationReader.js`): every read is clamped to the time remaining, a stalled source/read is abandoned, the snapshot connection is destroyed, later reads reject, the late result is discarded. Default 5 s, hard max 15 s (PD-R11). Final in-statement deadline predicate and DB trigger retained. | PD-R1, R2, R3 |
| PD-F2 | Exact verifier authority; registration is not authority | `source.authority = { kinds, predicates, roles? }` is checked **before** the source runs against the trusted predicate catalog port (`resolvePredicateRequirement`, default-deny). The store derives the one outcome from per-predicate observations; sources supply observations only (`validateSourceOutput` refuses `outcome`, `evidenceRefs`, extra keys). The verdict is bound to the immutable task, result fingerprint, **contract fingerprint** and **effective-predecessor fingerprint**. | PD-A1…A5, PD-V1 |
| PD-F3 | Durable attempt/retry accounting | A caller-stable `attemptKey` is required. error, pending and verifier-refresh observations are one cumulative attempt count against `verification.maxAttempts`; same key never consumes a second attempt or re-runs a source; `nextCheckAt` is persisted for pending **and** error, clamped to the polling policy and the remaining deadline; an early call is `not_due` and consumes nothing; no window before the deadline ⇒ escalate, never an immediate retry loop. | PD-T1…T4 |
| PD-F4 | Evidence sufficiency (D-B) | **Not in D-A.** D-A supplies the level model (`observed < accepted < delivered < business_outcome`), the demotion of insufficient levels, and the kind/level catalog port. The discovery/deliverable/internal-mutation adapters, exclusions, DNC conflicts, provenance and freshness checks are D-B. | PD-A3, PD-K1 |
| PD-F5 | Genuine read-only enforcement | D0 inspected `runReadOnly`: **it is not a boundary against a raw client on either path** (a client can `ROLLBACK` its way out and write; the client path is a savepoint in a writable transaction). Verification therefore never hands a source a client: it receives a frozen context and `read(name, params)` over a closed catalog of fixed tenant-/family-scoped SELECTs executed on a separate `REPEATABLE READ READ ONLY` connection. Snapshot consistency, effective-step binding and final transactional revalidation are preserved. | PD-E1, PD-E2, D-S3, D-S4 |
| PD-F6 | Stale refresh, canonical verifier only | `refreshVerifierReport`: canonical verifier only, only while stale, bound to exact effective predecessor identities, result fingerprints and completion event ids; consumes an attempt; preserves report, inputs, deadline and authority; it is **not** a verdict and not evidence — completion still needs a fresh independent `applyVerdict`. A refresh stops covering a predecessor that has changed since. | PD-S1…S3 |

## 2. D0 findings (resolved plan gaps)

1. `runReadOnly` (Package B2) is acceptable for the fixed SELECT readers it was built for, and **unsafe for third-party verifier code**. Documented and pinned by PD-E2; Package B/C behaviour is unchanged.
2. The events table has no event-name CHECK, so no migration is needed for the new event names. D1 adds only uniqueness indexes and a deadline trigger.
3. Evidence tables surveyed for D-B: `max_external_action_claims` (states, `provider_ref`, `correlation_id`; `reconcile()` is a write and is never called by verification), `max_request_receipts`, `acquisition_mission_outbound_executions/provider_events/contributions/observations`, task `result_ref`/`evidence_refs`. No new tables are planned.
4. `MIN_POLL_MS` is 5 s in the contract. Package C tests that call `applyVerdict` repeatedly need a controllable due-gate; a constructor seam (`verificationClock`) affects **only** the "is this check due" gate, never a deadline or a schedule (both use the database clock).

## 3. Inherited findings (not waived)

| ID | Status in D-A |
|---|---|
| N-1 (deadline at successful verdict application) | **Closed**: re-checked after the source returns (PD-D1/D2), in the completion/failure UPDATE statement, and by the D1 trigger (PD-D4). |
| N-2 (deadline-escalation replay consistency) | **Closed** for deadline, exhaustion and no-window decisions: the same call replays; a different call on a decided task is a state conflict; a forged decision is `objective_verdict_inconsistent` (PD-D3). |
| N-3 (surviving mutants E2/E4/E8) | Preserved; their suites remain in the mutation baseline. |
| N-4 (permanent crash scenarios) | See §5 — added to `maxP005PackageCR1CrashPostgres`. |
| N-5 (load-sensitive sigkill idle-in-transaction assertion) | **Fixed** in `maxObjectiveGraphHarness.checkInvariants`: bounded 10 s poll for the server to reap a killed backend, then assert zero. The property (no leaked lock) is unchanged and still asserted. |
| D9 (separate Package A remediation) | **Not addressed here and not waived**; Package D does not touch `ObjectiveContract.js` (pinned by D-S5). |
| D13 register | Unchanged; remains deferred as recorded in Package B traceability §5. |
| C2 r3 readiness | Unchanged and required: apply B → C1 → C2 (r3) → **D1**. `schemaReport.cjs` now reports `packageD` and a duplicate-key preflight; the store fails closed (`objective_verification_schema_invalid`) when D1 is absent. |

## 4. Acceptance criteria — D-A status (honest)

| PD-A | Status |
|---|---|
| A1 reported ≠ verified | Held from Package C; retained (all C lanes green). |
| A2 production verifier allowlist | **D-B.** Production `resolveVerdictSource` and `resolvePredicateRequirement` stay `null` (D-S1). |
| A3 every required predicate verified independently | D-A: store-side coverage/aggregation; unknown predicate ⇒ `unverifiable` without running the source (PD-A2, A4, A5). Adapters: D-B. |
| A4 synthetic evidence never verifies | **D-B** (needs evidence adapters). |
| A5 distinct evidence levels | D-A: level order and demotion (PD-A3). Mapping of `dispatch_attempted`/`outcome_unknown`/`failed_definitive`: D-B. |
| A6 tenant isolation of evidence reads | D-A: reader reads are tenant- and family-scoped (PD-E1). Adapter reads: D-B. |
| A7 no write/dispatch/network/model call in verifiers | D-A: no client is exposed; structural tests; READ ONLY snapshot. |
| A8 freshness/provenance/relevance/completeness | **D-B.** |
| A9 pending + durable nextCheckAt, bounded attempts | Met (PD-T1…T4) **and (F1) for every source fault: thrown, timed-out, malformed, binding-invalid and stale-input observations are durable attempts with bounded `nextCheckAt`** (F1-1…F1-4, PD-R1…R3, PD-A4). |
| A10 N-1 | Met (PD-D1, D2, D4). |
| A11 N-2 | Met (PD-D3). |
| A12 replay validated against persisted state | Met for verdict, deadline, exhaustion, **and (F4) every attempt event: pending, error and refresh replays are validated against the persisted task, contract fingerprint, result fingerprint, attempt sequence, source and transition; a forged event is `objective_verdict_inconsistent`** (F4-1, F4-2). |
| A13 N-4 permanent crash tests | See §5. |
| A14 stale-verifier recovery | Met (PD-S1…S3). |
| A15 Package C behaviour unchanged | All Package C lanes pass. The C-1 golden statement log was **not** re-pinned (it covers non-objective paths only) — verified by running it. |
| A16 bounded source runtime / lock hold | Met (PD-R1…R3). |
| A17 default-off | Unchanged flags; production authority ports deny; no worker, provider authorization or dispatch (D-S6). |
| A18 D9 / D13 / N-3 / N-5 / r3 | §3. |
| A19 hosted PostgreSQL 18 on the exact head | Recorded in the PR (run ids in a PR comment, not in this file). |

## 5. Crash matrices (N-4, permanent; statement counts at this head: verdict-deadline 47, verdict-verifier 67, verdict-pending 53, refresh 57, verdict-fault 53, verdict-post-source-deadline 66, recover-deadline 30)

Added to `test/maxP005PackageCR1CrashPostgres.test.js` (sigkill and `pg_terminate_backend` at every statement boundary of the real operation,
in a separate OS process): `verdict-deadline`, `verdict-verifier`, `verdict-pending`, `refresh`, and (review remediation) `verdict-fault` (a throwing source, F1), `verdict-post-source-deadline` (the deadline crossed WHILE the source runs, F6) and `recover-deadline` (`recoverExpired` at the deadline, F6), in addition to the existing verdict scenarios.
The *at-commit* boundary (the deadline passing between the post-source check and the completing UPDATE) cannot be placed at a statement boundary by a crash harness; it is covered behaviourally by PD-D5 (a pool proxy moves the deadline between those two statements) and mutant M114.

## 6. Known limits of D-A

* No production verifier is registered; nothing can verify anything in production (by design until D-B and a separate approval).
* The reader catalog has two reads (`family_task`, `family_task_events`). D-B adds evidence reads at module load, never per call.
* A source that burns CPU synchronously without awaiting cannot be preempted by a JS timer; the absolute deadline bounds every await and every read, not a tight synchronous loop. Real sources are I/O-bound named reads.
* `verificationClock` exists for tests only; production never passes it.
* PostgreSQL 16 locally; PostgreSQL 18 evidence is the hosted workflow on the exact head.

## D-A verification results (local, PostgreSQL 16)

- Mutation challenge (M96–M114, Package D lifecycle): every applicable mutant is killed by a targeted suite; no survivors. M101 (kind-mismatch demotion) and M114 (in-statement deadline predicate) initially survived and were closed by strengthening PD-A3 (kind demotion asserted independently of the level requirement) and adding PD-D5 (deadline passes between the post-source check and the completing statement). Inherited equivalents M80 and M03 remain retired as documented.
- (Superseded by §7 for the remediated head.) Original candidate: lane 457/457.
- Pure unit coverage for the verification module is in `packages/max/tests/objectiveVerification.test.js` (PU-1..PU-5).

### Limits of this evidence
- Local runs use PostgreSQL 16. PostgreSQL 18 acceptance on the exact reviewed head is pending the hosted workflow and is NOT claimed here.
- D-A registers no production verifier; the reader catalog has two reads; provider acceptance and inbound effect adapters belong to D-B.
- Synchronous CPU-bound sources cannot be preempted; the aggregate deadline bounds async work and discards late results.
- D9 and the D13 register are neither addressed nor waived by D-A.


## 7. Review remediation — independent review of 693e2b34 (REQUEST CHANGES): finding-by-finding disposition

Finding ids (F1…F6) are the reviewer's; they are distinct from PD-A/PD-R/PD-F (this package) and from the inherited N-/D9/D13 ids.

| Finding | Disposition | Where / tests |
|---|---|---|
| **F1 HIGH** failed source runs rolled back without consuming an attempt | **Fixed.** A thrown, timed-out, malformed, binding-invalid or stale-input source run is recorded as a durable `error` attempt (`reasonCode` `source_failed` / `source_timeout` / `source_output_invalid` / `binding_invalid` / `stale_inputs`), counts toward `verification.maxAttempts`, schedules a bounded `nextCheckAt` (clamped to policy and the remaining deadline; no window ⇒ escalate), replays by `attemptKey` without re-running the source, and the Nth escalates `verification_attempts_exhausted`. Only reader-connection unavailability (infrastructure, nothing ran) stays a retryable refusal and consumes no attempt (F2). | F1-1…F1-3; crash `verdict-fault`; mutants M115, M116 |
| PD-R1 contradictory timeout assertion | **Corrected.** PD-R1/R2/R3 now assert exactly one durable `source_timeout` attempt, no re-run on replay, no immediate retry (`not_due`), and that the family lock is released. Two Package C tests (K-1, P-4) encoded the old rollback behaviour and were updated to the new semantics (not weakened: P-4 asserts the verdict is never applied and one attempt is recorded per mis-bound source). | PD-R1…R3, PD-A4, C K-1, C P-4 |
| **F3 MEDIUM** same-key `refreshVerifierReport` replay after deadline / exhaustion / no-window | **Fixed.** One shared `decisionReplay` serves `applyVerdict` and `refreshVerifierReport`; refresh decisions record their call identity. The deadline decision is task-wide and path-independent (plan D-11): any later call replays it, whether it came from `applyVerdict`, `refreshVerifierReport` or `recoverExpired`. Exhaustion and no-window are call-specific; any other call is `durable_task_state_conflict`. A decision event that disagrees with the persisted task is `objective_verdict_inconsistent`. Refresh after the deadline escalates. | F3-1…F3-3; mutants M119, M124, M125 |
| `recoverExpired` origin behaviour vs the plan | **Resolved explicitly.** The plan (D-11, line 201) requires the same outcome from every path, which is now implemented and tested. Recovery settles in `safety` mode (it never creates progress) while the in-call path settles in `full` mode; after the next `progressObjective` both paths reach the identical graph (F3-5). This is a deliberate, documented difference, not an accident. | F3-4, F3-5; crash `recover-deadline` |
| `applyVerdict` × `recoverExpired` interleavings | **Tested** concurrent and in both orders, six trials: exactly one escalation, one consistent end state, later calls replay, recovery is a no-op afterwards. | F3-4 |
| **F2 MEDIUM** reader acquires a second connection while the family transaction holds the first | **Fixed.** Acquisition is bounded (default 1s, hard max 5s, never beyond the source budget); a late client is released immediately; failure is `objective_verification_reader_unavailable` (retryable, nothing consumed). An optional isolated `verificationReaderPool` removes the starvation entirely. A 2-connection pool with 6 concurrent calls fails fast and recovers on retry; with an isolated reader pool all six apply. **Wiring requirement for any future production caller:** supply a reader pool or size the family pool above peak concurrency + 1; the default falls back to bounded acquisition, never to an unbounded wait. | F2-1…F2-3; mutants M117, M118 |
| **F4 MEDIUM** replay bindings for pending/error/refresh | **Fixed.** Same-key replay validates source identity, root, attempt sequence, max attempts, transition states, outcome↔event kind, result fingerprint, contract fingerprint and (refresh) predecessor shape; a refresh key replayed as a verdict (or the reverse) is `objective_attempt_key_conflict`; a different source on the same key is `objective_verdict_conflict`. | F4-1, F4-2; mutants M120–M123 |
| **F5 / F6** missing behavioural and crash coverage | **Added.** Same-tenant cross-objective read isolation (behavioural), retained-reader rejection after completion, 65th-read rejection, refresh after deadline, post-source deadline and `recoverExpired` crash matrices, concurrency/size tests. **At-commit** is covered by PD-D5 (see §5). **Stale-input revalidation** is retired as an *independently reachable* path: the family transaction holds the root and every child row lock for the whole run, so no writer can change the effective inputs mid-run (F1-4 proves a concurrent correction blocks until the verdict commits). The check stays as defence in depth and is recorded as an equivalent mutant (M133), not counted as killed. | F5-1, F5-2, F6-1, F6-2, F1-4; mutants M126–M129 |
| **M105** incidental kill | **Reworked.** M105 is now a valid-SQL mutation (`$2::uuid IS NOT NULL`) that only the behavioural cross-objective test (F5-1) can kill. | M105 |
| Shallow-frozen context | **Fixed.** The verifier context and every reader row are deep-frozen copies (`frozenCopy`). | F5-1; M126–M128 |
| Lock-hold vs `lock_timeout` | **Dispositioned (accepted, documented).** A source runs while the family locks are held. Contenders wait `lock_timeout` (5s) and then get the existing retryable `objective_progression_busy`. The default source budget (5s) equals `lock_timeout`, the approved hard maximum (15s) exceeds it: a contender can see `busy` during a slow source. This was the approved D-11 trade-off; it is bounded, retryable and never a deadlock, and a stalled source cannot hold the lock past its absolute deadline (PD-R3). Not changed. |
| C2-r3 migration gating | **Fixed.** The D1 migration refuses to apply unless the child guard is `guard-version: r3`; the store inspector and `schemaReport.cjs` (`packageD`) report `child_guard_not_r3` / `child_guard_missing`. | DS-2, DS-6; M131, M132 |
| Bounded JSONB payloads | **Fixed.** Every verification event detail goes through `boundDetail` (12 KiB; oversize lists compacted deterministically, still-oversize refused `objective_verification_payload_too_large`). Source output was already bounded (≤64 predicates, ≤10 refs/predicate, ≤10 total, ≤128-char refs, ≤64-char reason codes). | PU-6, D-S7; M130 |

### Remediation evidence (local, PostgreSQL 16.15)
- Full `npm run test:max:reliability-core`: **485/485** passing (was 457), including the new remediation suite (18), the three new crash scenarios in both sigkill and terminate modes, the updated Package C tests and the C-1 golden statement log (unmodified).
- All four D suites: Verification 25, Schema 13, Structure 7, Remediation 18; pure unit suite `objectiveVerification.test.js` PU-1…PU-6.
- Mutation challenge M96–M132 (including the reworked M105) over 25 baseline-green suites: every applicable mutant killed, no survivors; M133 (stale-input revalidation) is a documented equivalent. Run in three parallel copies of the exact tree.
- The D-A review-time tests M101/M114 kills remain.

### Remaining limitations (unchanged or new)
- No production verifier is registered; the reader catalog still has two reads (D-B adds more).
- A synchronous CPU-bound source cannot be preempted by a JS timer.
- Stale-input revalidation is defence in depth and not independently killable (M133, documented above).
- M118 is killed by a *hang* in the pool-starvation test when mutated (leaked connection); F2-1 now bounds its own teardown so the kill is a fast assertion failure.
- D9 and the D13 register remain neither addressed nor waived.
- PostgreSQL 18 evidence for this head is the hosted workflow on the exact SHA (PR comment).

## 8. Package D-B — verifier registry, predicate catalog, composite and adapters

Base: main `04f2de30` (D-A merged at the independently approved head `80c498eb`). Lean methodology: representative behavior tests, no mutation campaign, no new crash matrix; the existing regression lane runs once in hosted CI.

**Delivered** (`services/maxReliability/outcomeVerifiers/`): closed versioned `catalog.js` (production: `lead_list_ready` → discovery, `evidence_verified` → deliverable, `objective_state_committed` → internal mutation; test-only: provider acceptance/delivery, inbound response), frozen `registry.js` (no registration API; resolves only with `MAX_OBJECTIVE_VERIFIERS=true`, default off, and an allowlisted id), `composite.js` (`ovr:composite:v1`), adapters `discovery.js`, `deliverable.js`, `internalMutation.js` and test-only `provider.js` (provider acceptance + inbound effect), shared `evidence.js` (ISO-date and numeric normalization, synthetic markers, bounded refs) and the closed `reads.js`. The production authority ports delegate to the registry and stay default-deny.

**Discovery qualifies, it does not count.** A claimed prospect counts only if the tenant's record, re-read now, is: not fixture/synthetic; created after the objective began and not a business the tenant already had (same canonical website/business-email domain or company, created earlier); qualified by the same gates as setter visibility (`isHardExcluded` + `passesSoftGate`, plus the tenant outreach-review hold); reachable (email or phone); and carrying an established business identity. Rows sharing an identity count once. A claimed id not in the tenant is `contradicted` (absent), an inflated claimed `count` is `contradicted`, zero qualified is `contradicted`, missing/oversized locator or synthetic evidence is `unverifiable`. The specialist's report is only a locator of claimed ids.

**Store/reader delta (D-A code touched, deliberately small):** (1) a specialist step is verified against the predicates whose catalog entry names that step as `subjectStep`; the canonical verifier re-verifies all; an entry without `subjectStep` applies to every task (D-A behavior unchanged); a step with no applicable predicate is refused `objective_verdict_no_applicable_predicate`, consuming nothing. Needed because the Scout plan completes `observe` and `recommend` through verdicts before the verifier can run. (2) `source.reads` (static, module-load) are merged into the reader's closed catalog; the reader gained optional per-parameter bounded patterns. (3) the source context gains `effectiveFamily` (store-computed effective steps).

**Tests:** `maxP005PackageDBVerifiersPostgres.test.js` (13: end-to-end Scout flow; qualified-vs-counted; known/pre-objective rows; synthetic; tenant isolation; insufficient evidence; deliverable contradiction; unauthorized/default-off; internal mutation; no-applicable-predicate; provider level model; inbound correlation; date/numeric normalization) and `maxP005PackageDBStructure.test.js` (4: read-only/inert modules, closed reads, frozen registry, default-deny).

**Limits (not hidden):**
- Freshness of discovery evidence is satisfied by re-observation (`observedAt` is the snapshot's database instant) plus net-new-since-objective-start; rows do not carry an age bound of their own.
- Minimum qualified prospects is 1 (constant); the contract has no target-count field.
- The Scout `result_ref` locator shape (`prospectIds`, `count`, `provenance`) and the `recommend` deliverable shape are defined here; no production Scout step executor exists yet to emit them.
- Inbound adapter matches touchpoints `action_type LIKE 'inbound\_%'` with `external_ref` equal to the claim's correlation id or provider ref; that column convention is assumed, not confirmed against Riley/Brevo writers, and the adapter is test-only.
- A same-company sibling hold is honored through `anchorOutreachReviewSql`; no other tenant-specific review logic is added.
- Unresolved claims (`dispatch_attempted`, `outcome_unknown`) are escalated by the store before any verifier runs; the adapter's `unverifiable` mapping is defence in depth.

**Carried to Package E (not implemented here):** a separate reader pool, bounded infrastructure-retry backoff, and reader-unavailability alerts. D9 and the D13 register remain neither addressed nor waived. No deployment, migration, activation, worker enablement, provider authorization or external dispatch is introduced; `MAX_OBJECTIVE_VERIFIERS` is off by default.

## 9. Package E record (autonomous driver, default-off)

`services/maxReliability/maxObjectiveDriver.js` (+ `scoutObjectiveExecutors.js`) is the single, default-off driver (`MAX_OBJECTIVE_DRIVER=true` plus the existing objective flags; not wired into server.js or any scheduler). It only composes existing store APIs: `recoverExpired` -> `revalidateDependencies` -> `progressObjective` -> `claimTask` (fenced, heartbeated) -> registered executor -> `reportCompletion` -> `applyVerdict` (`ovr:composite:v1`) -> `refreshVerifierReport` (bounded) -> `progressObjective`. Single-flight advisory lock, one concurrency cap, per-tenant fair rotation, finite tick/execute timeouts, every decision a task event (`recordDriverEvent`: `objective_driver_decision|alert|backoff`). Default-deny: a step is claimed only if an executor is registered (production registers none). A **distinct** verification reader pool is required; reader unavailability backs off (bounded, jittered), consumes no attempt, and raises a durable alert + `onAlert`. D-B carry-over closed: `evidenceFreshnessMs` is passed to sources and enforced against the database clock and the qualified records' own timestamps (missing/unparseable -> `freshness_unavailable`, future-dated -> `evidence_future_dated`, stale -> pending `evidence_stale`). Tests: `maxP005PackageEDriverPostgres` (E-1 Anchor Cleaning objective surviving driver replacement, E-2 recovery, E-3 verification failure/freshness, E-4 bounded retry, E-5 authorization, E-6 reader outage, E-7 fairness) and `maxP005PackageEStructure`. No migration, provider authorization or dispatch.

## 10. Package F record (governance completion, default-off)

`services/maxReliability/objectiveGovernance.js` (pure) + store/driver integrations. **Dispatch and retry** are governed from the persisted root contract and the task's own authority: halted objective, passed deadline, specialist/provider/action class outside the contract or the closed approved sets, and retry beyond the step/contract bound are denied BEFORE the claim (and re-checked immediately before start); a denial escalates once (`governance_denied` / `retry_not_permitted`), never runs. **Budget** (no table, no migration): `reserveObjectiveBudget` / `settleObjectiveBudget` / `releaseObjectiveBudget` / `reconcileObjectiveBudget` keep append-only reservation events on the objective root, decided under the family lock (`settled + reserved + requested <= cap`, and within the step's share); exhaustion escalates `budget_exhausted`; settlement converts the exact reservation once under the task fence before the step is reported; release is refused when an external effect is possible; crash recovery settles (reported / effect possible) or releases (no effect possible). A chargeable executor declares `budget`; it runs only under a current reservation. **Operator controls**: `controlObjective` (halt / resume / escalate) requires a tenant-bound actor authorized by the same trusted admission policy (default-deny), idempotent by `controlKey`; halt stops claims, dispatch, retry and wakes, never cancels running work. **Driver**: one heartbeat timer covers claims waiting behind a slower step; failed driver-event writes are counted, exposed in `stats()` and alerted once per tick; refused verification attempts are counted durably and escalated at `maxRefusals`; exhausted verifier-report refreshes escalate (`verifier_refresh_exhausted`). Tests: `maxP005PackageFGovernancePostgres` (F-1..F-7) + F-S1 in the Package E structure test. No migration, provider authorization or dispatch.
