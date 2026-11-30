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
| A9 pending + durable nextCheckAt, bounded attempts | Met (PD-T1…T4). |
| A10 N-1 | Met (PD-D1, D2, D4). |
| A11 N-2 | Met (PD-D3). |
| A12 replay validated against persisted state | Met for verdict, deadline, exhaustion; detail records per-predicate observations. |
| A13 N-4 permanent crash tests | See §5. |
| A14 stale-verifier recovery | Met (PD-S1…S3). |
| A15 Package C behaviour unchanged | All Package C lanes pass. The C-1 golden statement log was **not** re-pinned (it covers non-objective paths only) — verified by running it. |
| A16 bounded source runtime / lock hold | Met (PD-R1…R3). |
| A17 default-off | Unchanged flags; production authority ports deny; no worker, provider authorization or dispatch (D-S6). |
| A18 D9 / D13 / N-3 / N-5 / r3 | §3. |
| A19 hosted PostgreSQL 18 on the exact head | Recorded in the PR (run ids in a PR comment, not in this file). |

## 5. Crash matrices (N-4, permanent; statement counts at this head: verdict-deadline 47, verdict-verifier 67, verdict-pending 53, refresh 57)

Added to `test/maxP005PackageCR1CrashPostgres.test.js` (sigkill and `pg_terminate_backend` at every statement boundary of the real operation,
in a separate OS process): `verdict-deadline`, `verdict-verifier`, `verdict-pending`, `refresh`, in addition to the existing verdict scenarios.

## 6. Known limits of D-A

* No production verifier is registered; nothing can verify anything in production (by design until D-B and a separate approval).
* The reader catalog has two reads (`family_task`, `family_task_events`). D-B adds evidence reads at module load, never per call.
* A source that burns CPU synchronously without awaiting cannot be preempted by a JS timer; the absolute deadline bounds every await and every read, not a tight synchronous loop. Real sources are I/O-bound named reads.
* `verificationClock` exists for tests only; production never passes it.
* PostgreSQL 16 locally; PostgreSQL 18 evidence is the hosted workflow on the exact head.

## D-A verification results (local, PostgreSQL 16)

- Mutation challenge (M96–M114, Package D lifecycle): every applicable mutant is killed by a targeted suite; no survivors. M101 (kind-mismatch demotion) and M114 (in-statement deadline predicate) initially survived and were closed by strengthening PD-A3 (kind demotion asserted independently of the level requirement) and adding PD-D5 (deadline passes between the post-source check and the completing statement). Inherited equivalents M80 and M03 remain retired as documented.
- Baseline across the 23 mutation suites: green. Full `test:max:reliability-core` lane: 457/457 passing locally on PG 16.15.
- Pure unit coverage for the verification module is in `packages/max/tests/objectiveVerification.test.js` (PU-1..PU-5).

### Limits of this evidence
- Local runs use PostgreSQL 16. PostgreSQL 18 acceptance on the exact reviewed head is pending the hosted workflow and is NOT claimed here.
- D-A registers no production verifier; the reader catalog has two reads; provider acceptance and inbound effect adapters belong to D-B.
- Synchronous CPU-bound sources cannot be preempted; the aggregate deadline bounds async work and discards late results.
- D9 and the D13 register are neither addressed nor waived by D-A.
