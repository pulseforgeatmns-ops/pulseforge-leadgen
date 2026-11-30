# MAX P0-005 Package D — Independent Outcome Verification: implementation plan

Planning only. Nothing in the repository was modified, and nothing was deployed, migrated, activated or authorized.
Baseline: `main` at `1ef7af96781f3093aaf2d83c00d5907421eab020`.

Items marked **(confirm in D0)** are things I inferred from grep or partial reads and have not verified. D0 is a read-only step that settles them before any code is written.

---

## 0. Post-merge workflow check

No failures on `1ef7af96`.

| Run | Result |
|---|---|
| Identity workflow safety (push) 46443213313 | success |
| Full platform regression, off PR path (push) 46443213194 | success |
| Check runs: Signal V1 core, Global startup smoke, Studio Substral, Max orchestration, Paige governed social, Decision shadow, Anchor governed outbound, Revenue PostgreSQL, Acquisition mission suite, identity-workflow | all success |

## 1. What was read, and what was not

**Read:** the P0-005 spec (§3.3–3.7, §4, §5, §8); the Package C closeout in full; `ObjectiveVerdict.js`; `objectiveProgressionAuthority.js`; `applyVerdict`, `verifierOrdering` and `settle` in `durableExecutionOwnership.js`; the `externalActionLedger` header, states and `reconcile`; `requestReceipts.js`; `objectiveEvidenceReader.js`; `objectiveReadOnly.js`; the contract validator; and the verifier and predicate parts of `ObjectivePlan.js` and `ObjectiveProgression.js`.

**Skimmed by grep only:** `EvidenceRegistry.js`, `ExecutionEvidence.js`, `routes/webhooks.js`, and the C1 migration header.

**Not read:** the original Package C plan PDF (the closeout summarizes it), the Package A/B traceability bodies and the D13 register text, `taskRecovery.js`, `executionRecovery.js`, and the C1/C2 trigger bodies beyond the lines quoted. D13 is preserved by not touching its subject matter. D0 re-reads it before code.

---

## 2. Assessment of what exists

### 2.1 Already in place (Package C): the application side

- `applyVerdict(tenantId, rootTaskId, taskId, sourceId, attemptKey?)` runs inside one family transaction (lock order root, then children by id). It takes a **source id only**, resolves it through `objectiveProgressionAuthority.resolveVerdictSource`, runs it in a read-only savepoint, and requires an exact binding of tenant, objective, root, task, result fingerprint and source.
- The production registry is empty and default-deny (U7). `completed` for an objective step or verifier is reachable only inside the verdict transaction. A DB trigger enforces this through the `max_p005.objective_verdict` GUC.
- Verification attempts are durable: `objective_verification_error` events, an optional `attemptKey`, and escalation at `maxAttempts`.
- The deadline is checked **once, before the source runs** (this is N-1).
- Verifier ordering: the canonical verifier is refused while a required predecessor is unverified (`objective_verifier_predecessor_unverified`) or its report predates a predecessor's (`objective_verifier_stale`).
- Replay is validated against the persisted task (R1-A).

### 2.2 Gaps Package D must fill

| # | Gap | Evidence |
|---|---|---|
| G1 | No verifier implementation exists. `resolveVerdictSource` returns `null`. | `objectiveProgressionAuthority.js` |
| G2 | `pending` is a spec outcome (§3.4, §4) but is **not** in `ObjectiveVerdict.OUTCOMES` (verified, contradicted, unverifiable, error). There is no `nextCheckAt`, no per-predicate result, and no minimum poll interval enforcement. | `ObjectiveVerdict.js` |
| G3 | The source context contains the task only. It does not carry the contract, the success predicates, the effective-step view, freshness, or a database-clock `now`. | `applyVerdict` `source.verify({...})` |
| G4 | N-1: the completion `UPDATE` has no deadline predicate, so a slow source can complete a task past its deadline. I reproduced this earlier with a slow-source probe: `applied:true`. | `applyVerdict` |
| G5 | N-2: a replay of a deadline-escalated verdict finds no `objective_verdict_applied` event and returns `durable_task_state_conflict`. The same probably holds after `objective_verification_exhausted` **(confirm in D0)**. | `applyVerdict` |
| G6 | Stale-verifier stranding. The only exit today is deadline escalation. | closeout §7 |
| G7 | Predicate-to-evidence mapping. Contract predicates are opaque strings. Nothing maps a predicate to a verification kind or an evidence requirement. | `ObjectiveContract.js` |
| G8 | The source runs while the family locks are held, and nothing bounds its runtime other than the task deadline. | `applyVerdict` |

### 2.3 Evidence infrastructure: reuse, do not build new

| Need | Existing store | Notes |
|---|---|---|
| Durable verification record | `max_durable_execution_task_events` (append-only) | The verdict, error and deadline events are already there. D adds a few event names and no table. |
| Task results and evidence refs | `max_durable_execution_tasks.result_ref` / `evidence_refs`, plus `specialist_completed` events | Fingerprinted by `PV.resultFingerprint`. |
| External-action state | `max_external_action_claims`. States: `claimed`, `dispatch_attempted`, `provider_acknowledged`, `verified`, `failed_definitive`, `outcome_unknown`, `abandoned_not_dispatched`. Has `provider_ref` and `correlation_id`. | The ledger already separates acceptance (`provider_acknowledged`) from independent verification (`verified`). D reads it and never calls `reconcile()`. |
| Request receipts | `max_request_receipts` (`task_id`, state, response) | Read-only evidence of an accepted or replayed request. |
| Read-only reads over tenant records | `objectiveEvidenceReader` and `EvidenceRegistry` through `runReadOnly` (a genuine `READ ONLY` transaction or savepoint). Currently limited to domains `crm_pipeline` and `scout_execution`. | Provenance and freshness fields are already modelled. |
| Synthetic markers | `provenance: 'synthetic_fixture'` on `scoutResult` / `result`, and the sticky `mission.syntheticEvidence`. | A verifier must treat these as non-evidence. |
| Inbound observations | Brevo webhook and Riley write `touchpoints` with `external_ref`. Brevo message-id correlation also exists in the email event path. | **(confirm in D0)** the exact tables and columns. |

**Conclusion: no new evidence storage.** Optionally, one small migration adds DB-level twins of the deadline rule and a uniqueness index for the deadline event (§7).

### 2.4 Constraint worth stating plainly

Objective-scoped tasks can never dispatch external actions (ledger fence plus DB trigger), and the only plan template in production is the Scout template: observe, recommend, verify. So **no objective step today produces a task-linked outbound claim.** The provider-acceptance and inbound-outcome verifiers can be built and tested against real PostgreSQL rows, but they have nothing to verify in production until an outbound objective class exists (Package F or later). I recommend building them to the contract level only (§4.3, phase D-B2).

---

## 3. Proposed architecture

### 3.1 Verifier contract

A verifier is a **pure read function plus a declarative evidence contract**. It is not a service, not a queue and not a writer.

```
OutcomeVerifier {
  id:        'ovr:<kind>:v<n>'               // closed, versioned
  kind:      'discovery_evidence' | 'specialist_deliverable' | 'internal_mutation'
           | 'provider_acceptance' | 'inbound_effect'
  contract:  { evidenceSources[], requiredLevel, freshnessMs(<= contract's), maxItems, timeoutMs(<= cap) }
  verify(ctx) -> PredicateResult[]            // never throws authority; throws = 'error'
}
ctx (frozen) {
  db            // READ ONLY transaction or savepoint only (runReadOnly)
  now           // single database-clock instant, supplied by the store
  tenantId, objectiveId, rootTaskId, taskId
  predicate     // one contract predicate id
  effectiveSteps[]  // [{ stepId, taskId, resultFingerprint, role }] computed by the STORE, never by the source
  freshnessMs   // from the contract, which a verifier may only tighten
}
```

`PredicateResult` is `{ predicateId, outcome, level, evidence: [{ ref, source, observedAt, provenance, tenantId }], reasonCode, nextCheckAt? }`.

**What the store accepts:** a single closed verdict, assembled by the store's own aggregation (§3.3) from the results the verifier returns. A source cannot emit authority fields. The verdict key set stays closed. Package D extends it with `predicateResults` (bounded, redacted) and `nextCheckAt`, and with the outcome `pending`.

**Hard rules, each enforced by a structural test:**

1. No write, no DDL, no advisory lock, and no import of a dispatcher, provider, outbound or mission-write module in any verifier file.
2. No `ANTHROPIC_API_KEY`, no Anthropic client, no metered model or Gemini call, and no network.
3. Evidence from `synthetic_fixture` provenance counts as `unverifiable: synthetic_evidence` and is never `verified`.
4. A specialist's own result is a **claim to be checked** and never evidence. `resultRef` and `evidence_refs` are used only to locate what to reread.
5. Every evidence item is tenant-checked twice: the query is scoped, and the returned row is checked again.

### 3.2 Registry and authority wiring

- New `OutcomeVerifierRegistry`: a frozen map built at module load from a static list. There is **no runtime registration API**.
- `objectiveProgressionAuthority.resolveVerdictSource(sourceId)` delegates to it and still returns `null` unless **both** of these hold:
  - `MAX_OBJECTIVE_VERIFIERS=true` (new, default off), and
  - the id is in a code-level production allowlist, which initially holds only the kinds approved in §9 (D-4).
- Package C's patch-and-restore test seam is preserved. Production remains default-deny with the flag off.
- The canonical verifier task uses one **composite source**, `ovr:composite:v1`. For each contract predicate it looks up the predicate catalog and dispatches to the right kind.

**Predicate catalog.** A closed table in code: `predicateId → { kind, requiredLevel, subject }`. An unknown predicate yields `unverifiable: predicate_not_in_catalog` and never `verified`. The catalog is explicit because contract predicates are opaque strings today.

### 3.3 Aggregation, with every required predicate verified independently

Required predicates are the contract's `successPredicates`. The plan's `completion.requiredPredicates` already equals them exactly.

The composite verifies each predicate separately. Task outcome precedence:

`contradicted` > `unverifiable` > `error` > `pending` > `verified`

`verified` requires **every** required predicate verified and the evidence complete. Contradicting evidence is never reconciled away: one contradicting item against a predicate makes that predicate `contradicted`, whatever else supports it.

### 3.4 Outcome semantics

| Outcome | Meaning | Task effect (existing mapping unless noted) | Attempt accounting |
|---|---|---|---|
| `verified` | All predicates have complete, fresh, relevant, non-synthetic, tenant-bound evidence at or above the required level | `awaiting_verification` to `completed` (only here) | none |
| `pending` **(new)** | Evidence not yet present (e.g. awaiting an inbound observation) or stale but re-observable | no state change; event `objective_verification_pending` with `nextCheckAt` | counts toward `verification.maxAttempts`; a re-run before `nextCheckAt` is refused (`objective_verification_not_due`) |
| `contradicted` | Authoritative evidence conflicts with the claim | to `failed`; the Package C trusted classifier and correction gate decide the rest (default-deny) | terminal for the task |
| `unverifiable` | No available evidence can establish it: unknown predicate, synthetic only, unreadable effect, or `outcome_unknown` / `dispatch_attempted` | to `escalated`. Never retried. | terminal |
| `error` | The verifier failed to read | no state change; retryable | counts; exhaustion escalates |

A provider claim in `dispatch_attempted` or `outcome_unknown` yields `unverifiable`. A claim in `failed_definitive` yields `contradicted`. This matches spec §3.4: an unreadable external effect is intervention and is never retried.

**Level model: acceptance, delivery and business outcome stay distinct.** Each predicate in the catalog names a required level:

- **L1 accepted:** the claim is `provider_acknowledged` with a `provider_ref`.
- **L2 delivered/confirmed:** the claim is `verified`, with reconcile evidence from an independent source, or a persisted provider delivery event correlated by message id.
- **L3 business outcome:** a persisted inbound observation (reply, booking) correlated to the claim or receipt.

`verified` requires the achieved level to be at least the required level. L1 evidence can never satisfy an L2 or L3 predicate. The achieved level is recorded in the event.

**Provider status lookup ("when authorized", spec §3.4) is excluded** from Package D. It needs a network read behind a provider port and policy, which belongs with E/F. D reads only persisted evidence (D-8).

### 3.5 Freshness, provenance, relevance, completeness

For each predicate the verifier checks:

- **Freshness:** `0 <= now - observedAt <= freshnessMs`, evaluated against the single DB-clock `now`. Missing `observedAt` is not fresh.
- **Provenance:** a non-synthetic source from the verifier's declared source list.
- **Relevance:** the evidence ref is reachable from the **effective step** the predicate covers, as computed by the store. A superseded (failed) tail's result is never evidence.
- **Completeness:** a bounded page returned with `truncated` is `pending` or `unverifiable`, never `verified`. "Unknown" never means "did not happen".

Stale-but-readable evidence is `pending: evidence_stale`. It is bounded by the attempt cap and the deadline, so it cannot loop forever (D-6).

---

## 4. Verification kinds and evidence-source matrix

### 4.1 Matrix

| Kind | Predicate subject | Authoritative read (read-only) | Required checks | Never counts as evidence |
|---|---|---|---|---|
| `discovery_evidence` | Scout discovery persisted real, in-area results | Persisted mission/Scout contribution rows and prospects/companies, via the EvidenceRegistry `scout_execution` and `crm_pipeline` domains **(confirm in D0 which exact tables)** | tenant, non-synthetic, fresh, minimum count and shape per predicate, no contradiction (e.g. DNC conflict) | handler return value, `scoutResult` in `result_ref`, fixture data |
| `specialist_deliverable` | A stored delegation result meets its contract | The delegation row and `result_ref` fingerprint, validated against the step's declared deliverable shape | bound to the effective step's fingerprint, schema-valid | self-reported "success" is not outcome proof (spec §3.4); the verdict says the *deliverable* is valid and nothing more |
| `internal_mutation` | A mission or objective revision committed | Reread the mission or objective revision under tenant scope | expected revision present and committed, tenant-bound | the specialist's claim that it wrote |
| `provider_acceptance` | Provider accepted, or delivered (L1/L2) | `max_external_action_claims` by exact claim key and task/correlation, plus `max_request_receipts` | state mapping in §3.4, `provider_ref` present, correlation matches | the provider response a handler returned |
| `inbound_effect` | Customer outcome (L3) | Persisted webhook / Riley observation correlated by message id or claim `correlation_id` **(confirm in D0)** | tenant, correlation, freshness, no other claim ambiguity | a drafted reply, an inference |

### 4.2 Supported at Package D acceptance

All five kinds get implementations, contracts and real-PostgreSQL tests. **Only the kinds listed in §9 D-4 enter the production allowlist.**

### 4.3 Recommended phasing (this is where I push back)

The spec's acceptance criterion 6 asks for all five. But the only production plan template today is the Scout template, so `provider_acceptance` and `inbound_effect` have no production consumer. I recommend:

- **D-B1** builds `discovery_evidence`, `specialist_deliverable` and `internal_mutation`, which fully serve the shipping Scout plan.
- **D-B2** builds `provider_acceptance` and `inbound_effect` with the level model, tested against real claim and observation rows, and registered in tests only.

You can still have all five in one PR if you want criterion 6 closed in D. The cost is the review surface for code that cannot run in production yet.

---

## 5. Lifecycle and transaction boundaries

### 5.1 `applyVerdict` revised (single `familyTx`, atomic)

1. Lock root, then children by id (unchanged; `lock_timeout` 5s gives `objective_progression_busy`).
2. Load the admitted family, the contract and the effective steps.
3. Replay checks, validated against persisted state, never trusted from the event alone (R1-A style):
   - `objective_verdict_applied`
   - **N-2:** deadline escalation. The task is `escalated` with `escalation_reason='verification_deadline_exceeded'`, reached through **any** path (this call's early path, the post-source path, or `recoverExpired`). It returns `{applied:false, deadlineExceeded:true, replay:true, outcome:'deadline_exceeded', taskState:'escalated'}`. A mismatch returns `objective_verdict_inconsistent`.
   - the same treatment for `verification_attempts_exhausted` (confirm the current behavior in D0)
   - pending/error replay by `attemptKey`: it returns the recorded result and runs no source.
4. State and terminal checks, and the unresolved external action check (unchanged).
5. **Deadline precheck** (unchanged).
6. **Not-due check (new):** if the last pending event's `nextCheckAt` is still in the future, refuse with `objective_verification_not_due`. No attempt is consumed.
7. Ordering check and attempt-bound check (unchanged).
8. **Run the source** in `runReadOnly` with `SET LOCAL statement_timeout = min(sourceTimeoutCap, remaining-to-deadline)`. This bounds how long the family locks are held (G8). The default cap is 5s with a hard maximum of 15s, both configurable and tested. A timeout is handled in step 9.
9. **Deadline recheck, N-1:** after the source returns, or after it times out, check `deadline_at <= clock_timestamp()`. If the deadline has passed, escalate with `objective_verification_deadline_exceeded` and `detail.phase='post_source'`, for **every** outcome including `verified`. A late `contradicted` or `unverifiable` also escalates, because a human decides when the contract's time is up. If the source timed out and the deadline has **not** passed, it is `error`: `objective_verdict_source_failed`, with the attempt consumed.
10. Binding check, then aggregation (§3.3), then the transition.
11. **The completion `UPDATE` carries `AND (deadline_at IS NULL OR deadline_at > clock_timestamp())`.** Zero rows leads to a re-read. If the state is unchanged and the deadline has passed, run the N-1 escalation path. This is the in-statement guard that closes the time-of-check/time-of-use window between step 9 and the write.
12. Append the event (`objective_verdict_applied`, `objective_verification_pending`, or the deadline/exhausted events), then `settle`. Everything commits together or not at all.

### 5.2 Why this closes N-1 and not just narrows it

The deadline is enforced in the same statement that completes the task, using `clock_timestamp()` at statement time. A source that crosses the deadline cannot complete. The DB trigger twin (§7) means a direct SQL path through the verdict GUC cannot do it either. N-1 is **not** redefined as attempt-start authorization.

### 5.3 Stale-verifier recovery (decision D-5)

**Recommended: a bounded, in-band `refreshVerifierReport` store operation.**

- Preconditions: the task is the canonical verifier, `awaiting_verification`, and `verifierOrdering` returns `objective_verifier_stale`, **and every required predecessor is `completed`** (verified). If a predecessor is not verified, the existing refusal stands.
- Effect: it appends one `objective_verifier_report_refreshed` event, bound to the predecessors' current verification event ids, under the family lock. State is unchanged. No queue, claim, dispatch or lease.
- `verifierOrdering` then compares against `max(specialist_completed, objective_verifier_report_refreshed)`. The stale refusal logic is **not weakened**: the refresh only counts when it is newer than every predecessor's verification, and it is checked, not trusted.
- Justification: the internal verifier produces no specialist content (it spends no budget), so its "report" is only a freshness stamp. The real verification is the source reread at apply time.
- Bounded by a durable count, shared with `verification.maxAttempts` (not an unbounded loop). Deadline escalation remains effective, so escape by deadline is unchanged.
- Package E contract: the driver calls `refreshVerifierReport` when `applyVerdict` returns `objective_verifier_stale`, then `applyVerdict` again. It must not loop past the bound, and it does not make the refusal go away.

**Alternative:** supersede the verifier through the Package C correction machinery. It reuses existing code but depends on the correction budget gate (default-deny, Package F), so a stale verifier would stay stranded until F. I do not recommend it.

---

## 6. Failure, ambiguity, deadline and replay semantics (summary)

- **Source throws / read failure:** `error`, attempt consumed, no state change. Exhaustion escalates (`verification_attempts_exhausted`).
- **Ambiguity:** two claims for the same subject, an unresolved claim state, a foreign-tenant row, or a truncated page is `unverifiable` or `pending`, never `verified`. An unresolved external action keeps the existing `durable_task_external_action_unresolved` refusal.
- **Contradiction wins** over any amount of supporting evidence.
- **Deadline:** wins over every outcome at both check points and in the write statement. It is idempotent and replays consistently (N-2).
- **Replay:** every terminal or recorded result (applied, deadline, exhausted, pending, error-by-key) is returned from validated persisted state. A forged or inconsistent event is `objective_verdict_inconsistent`. Replay never re-runs a source.
- **Cancellation of the root or task during a source run:** the family lock excludes concurrent transitions, so the write sees the committed state. The existing `durable_task_state_conflict` / terminal-root checks stay.

---

## 7. Schema changes

Reuse first. The **only** proposed migration is small, additive and operator-applied. It never runs at startup, and it is idempotent and safe to re-run, in the same style as the C1/C2 files: `migrations/2026-12-0x-max-p0-005-package-d-verification.sql`.

1. **Verdict trigger twin of N-1:** extend the existing trigger that guards `completed` through the `max_p005.objective_verdict` GUC so it also rejects the transition when `deadline_at <= clock_timestamp()`. A direct SQL caller then cannot complete a task past its deadline.
2. **Partial unique index** on `max_durable_execution_task_events (tenant_id, task_id)` for `event='objective_verification_deadline_exceeded'`, matching the existing one for `objective_verdict_applied` (C1 line ~91). The DB enforces "at most one deadline escalation per task".
3. **Event names:** if the events table restricts names by CHECK or trigger, add `objective_verification_pending`, `objective_verifier_report_refreshed`, `objective_verification_deadline_exceeded` **(confirm in D0)**. If it does not, nothing is needed.

**Schema inspectors:** extend `assertObjectivePlanInvariant` / the `packageC` block of `scripts/max-reliability/schemaReport.cjs` with a `packageD` block, and add a readiness check so the store fails closed when the D trigger or index is missing and the verifier flag is on.

**Operator note carried over from the closeout:** any environment that applied C2 at guard `r2` must re-apply C2 first. D's preflight refuses to apply over a stale `r2` guard.

---

## 8. Acceptance criteria

IDs are new (`D-n`). Original spec criteria 5 and 6 map to D-1 to D-5.

| ID | Criterion |
|---|---|
| D-1 | A specialist's success report alone leaves its task and the root `awaiting_verification`. Only a registered verifier's verdict, produced in the apply transaction, completes it. A forged event, resultRef field, evidence class or verifier name does not. |
| D-2 | `resolveVerdictSource` returns `null` in production unless `MAX_OBJECTIVE_VERIFIERS=true` **and** the id is in the code allowlist. No runtime registration API exists. |
| D-3 | Every required contract predicate is verified independently. Any unverified predicate prevents `verified`. An unknown predicate is `unverifiable`. |
| D-4 | `synthetic_fixture` evidence never yields `verified`. A specialist-authored assertion never substitutes for authoritative evidence. |
| D-5 | Acceptance, delivery and business outcome are distinct levels. An L1 claim cannot satisfy an L2 or L3 predicate. `dispatch_attempted` and `outcome_unknown` are `unverifiable` and never retried. `failed_definitive` is `contradicted`. |
| D-6 | Tenant isolation: every evidence read is tenant-scoped and re-checked. Foreign-tenant rows are never returned or counted. |
| D-7 | Verifier code performs no write, no dispatch, no network call and no model call, enforced structurally and at the server (READ ONLY transaction). |
| D-8 | Freshness, provenance, relevance (effective step only) and completeness are enforced. Truncation or missing timestamps never yield `verified`. |
| D-9 | `pending` is a distinct outcome with a durable `nextCheckAt`. A re-run before it is refused with no attempt consumed. Attempts are bounded by `verification.maxAttempts`, and exhaustion escalates. |
| D-10 | **N-1:** a task whose deadline passes **during** verification never completes. This holds for a slow source, a source timeout, and a direct SQL attempt through the verdict GUC (trigger twin). |
| D-11 | **N-2:** replaying a deadline escalation (from any path) returns the original outcome, idempotently and consistently, with the same result under concurrency. |
| D-12 | Replay of every recorded outcome is validated against persisted state, and a forged or inconsistent record is `objective_verdict_inconsistent`. |
| D-13 | **N-4:** permanent crash tests for deadline-verdict and verifier-verdict, plus new scenarios, are atomic and convergent at every statement boundary under terminate and sigkill. |
| D-14 | Stale-verifier recovery (D-5 decision) works in-band, is bounded, never weakens `objective_verifier_stale`, and deadline escalation remains effective. |
| D-15 | Package C behaviors unchanged: the C-1 golden log is re-pinned only with D's approved additions enumerated. Effective-step resolution, corrections, supersession, administered roots and cancellation guarantees hold. |
| D-16 | The source runtime is bounded and the lock hold time is tested against `lock_timeout`. |
| D-17 | Default-off preserved: both existing flags plus `MAX_OBJECTIVE_VERIFIERS` are off by default. Default-deny admission and production authority registries stay empty or denying until separately approved. |
| D-18 | Preserved and not waived: D9 (separate Package A remediation), the full D13 register, N-3 (E2/E4/E8), N-5 handling (below), the migration `r2` to `r3` requirement. |
| D-19 | Hosted PostgreSQL 18 evidence on the exact final head (§10). |

---

## 9. Architectural decisions requiring approval

| ID | Decision | Recommendation |
|---|---|---|
| D-1 | **Two PRs or one.** D-A: store hardening (N-1, N-2, N-4, pending outcome, stale-verifier refresh, trigger migration). D-B: registry, catalog and adapters. | Two. N-1 is a mandatory closure and shouldn't wait on adapters. |
| D-2 | **Deadline wins over every outcome**, including a late `contradicted` or `unverifiable` (they escalate instead). | Yes. A human decides after the contract's time expires. |
| D-3 | **Predicate catalog in code** (closed) mapping predicate ids to kinds and required levels. | Yes. Add an admission-time unknown-predicate refusal in a later Package B follow-up. Verification-time `unverifiable` is the safe default in D. |
| D-4 | **Initial production allowlist.** | `discovery_evidence`, `specialist_deliverable`, `internal_mutation`, behind `MAX_OBJECTIVE_VERIFIERS` (default off). `provider_acceptance` and `inbound_effect` registered in tests only until an outbound objective class exists. |
| D-5 | **Stale-verifier recovery:** in-band `refreshVerifierReport` (§5.3), with the Package E contract above. | Yes, instead of supersession. |
| D-6 | **Stale evidence is `pending`**, bounded by attempts and the deadline, rather than `unverifiable`. | Yes. |
| D-7 | **Verdict key set extended** (`pending`, `predicateResults`, `nextCheckAt`) and the context handed to a source extended (contract, effective steps, DB-clock `now`). This is a deliberate Package C module change. | Yes, with the C-1 golden log re-pinned and each addition enumerated. |
| D-8 | **No provider status lookup in D.** Persisted evidence only. | Yes. A provider port is an E/F decision. |
| D-9 | **Migration for the DB-level deadline twin and uniqueness index.** | Yes. Without it a direct SQL path can still bypass the new deadline rule, which is the same class of gap that U1-style DB guards close for Package C. |
| D-10 | **Fix the N-5 sigkill assertion in D.** A test-only change: poll `pg_stat_activity` for termination with a bounded timeout instead of an immediate check, as a shared helper used by every new D sigkill test. | Yes. D adds more sigkill scenarios and would inherit the flake. The closeout assigned N-5 to consolidated acceptance, so this needs your explicit OK. |
| D-11 | **Source timeout cap** (default 5s, maximum 15s). | Yes. |

---

## 10. Tests

All under real disposable PostgreSQL, run inside `npm run test:max:reliability-core`. Names are indicative.

### 10.1 Behavioral (real PG)

- `discovery_evidence`: verified with fresh, tenant-bound, non-synthetic evidence; stale gives `pending`; fixture gives `unverifiable`; a contradicting DNC or area row gives `contradicted`.
- A forged handler record and a forged `objective_verdict_applied` event cannot complete a task or root.
- Aggregation precedence matrix over predicate outcomes. An unknown predicate gives `unverifiable`.
- Level model: L1/L2/L3 versus every required level, across all seven claim states. Acceptance without delivery is not `verified` for an L2 predicate.
- `pending` flow: `nextCheckAt` recorded, early re-run refused with no attempt consumed, cap exhaustion escalates.
- Effective step: verdicts bind to the corrected step's fingerprint. A superseded tail's result never counts.

### 10.2 Deadline and replay (N-1, N-2)

- A source that **crosses** the deadline (sleep inside the source) cannot complete, for each outcome.
- A source timeout before the deadline gives `error` and consumes an attempt. A source timeout after it escalates.
- A direct SQL `UPDATE … completed` with the verdict GUC set after the deadline is rejected by the trigger.
- Replay of deadline escalation, from the early path, the post-source path and `recoverExpired`: the same result every time, including under concurrent replays.

### 10.3 Concurrency (two or more pools plus separate OS processes)

Reuse `maxObjectiveGraphWorker.cjs`.

- Concurrent `applyVerdict` for the same task: one transition, the rest replay.
- `applyVerdict` versus `recoverExpired` near the deadline: exactly one escalation.
- `applyVerdict` versus root cancel, versus correction, and versus `refreshVerifierReport`: each yields one winner and a consistent family.
- Source hold-time versus the 5s `lock_timeout`: contenders get `objective_progression_busy` and never a partial write.
- Seeded matrix extended with verdict and deadline operations (`R1C_SEED_BASE` replay supported).

### 10.4 Crash (N-4, permanent)

Promote the reviewer's scenarios to committed tests, with statement counts derived dynamically and not hard-coded:

- deadline-verdict (early path) and verifier-verdict;
- new: post-source deadline path, pending event, error and exhaustion, stale refresh.

Run each at every statement boundary under `pg_terminate_backend` and `SIGKILL`, asserting atomicity (no half state) and convergence on retry. The N-5 helper (D-10) is used.

### 10.5 Tenant isolation

Cross-tenant: evidence rows, claims, receipts, tasks and events of tenant B are never read or counted for tenant A's objective. A verdict bound to another tenant is refused. Direct SQL negative cases for the new trigger and index.

### 10.6 Structural

- No verifier file imports a writer, dispatcher, provider, mission write path or metered/model client, and none references `ANTHROPIC_API_KEY`.
- Production registry resolves nothing with the flag off. No runtime registration export exists.
- Every caller of `applyVerdict` and the new `refreshVerifierReport` is classified (existing P0-004 ownership structure test).

### 10.7 Mutation set

Continues from the existing harness (`maxP005MutationChallenge.cjs`, M43–M95). New mutants start at **M96**. Targets:

- remove the in-statement deadline predicate;
- remove the post-source recheck;
- remove the trigger deadline;
- skip the replay validation for deadline and exhausted;
- let `pending` consume no attempt;
- skip the not-due check;
- let synthetic provenance pass;
- drop the tenant re-check;
- weaken `objective_verifier_stale`;
- let a refresh count when older than a predecessor's verification;
- let L1 satisfy L2;
- let `unverifiable` retry;
- aggregate precedence swaps.

The target is that every applicable mutant is killed. **N-3's E2/E4/E8** stay recorded as surviving defence-in-depth and are re-run at consolidated acceptance. I will state the final killed/applicable count from the actual run and will not predict one now.

---

## 11. PostgreSQL 18 hosted acceptance

The sandbox has PostgreSQL 16 only, so local runs are supporting evidence. **PG18 acceptance must come from the hosted workflow.**

- Workflow `max-p005-postgres18.yml` on the **exact final head**, with `MAX_P005_EXPECT_PG_MAJOR=18` and `MAX_P005_REQUIRE_EXPECTED_PG=1`. A missing or mismatched major fails the run.
- The observed `server_version` annotation recorded in the PR comment, along with the run id and the other hosted workflows (PR CI, Identity workflow safety, Anchor service portal safety, and the check runs). Run ids go in PR comments, not repo files.
- All new test files included in `test:max:reliability-core` and reported with zero skipped.
- The migration applied twice, to a clean DB and over a C2-r3 DB, with the D schema inspectors reporting ready.
- Crash and seeded matrices pass on PG18 with the N-5 helper in place.

---

## 12. Implementation sequence and dependencies

| Step | Content | Depends on |
|---|---|---|
| **D0** | Read-only confirmation: event name constraints, exhausted replay, evidence tables for discovery and inbound, trigger body, D13 text. Write findings into the traceability doc. | approval of this plan |
| **D1** (PR D-A) | `pending` outcome and verdict key extension, source context extension, N-1 (precheck, post-source recheck, in-statement predicate), N-2 replay, `refreshVerifierReport`, trigger/index migration and schema inspectors | D0 |
| **D1-T** | N-4 crash scenarios, N-5 helper, deadline/concurrency/tenant tests, mutants M96+ for D1 | D1 |
| **D2** (PR D-B) | Registry, authority wiring (flag plus allowlist), predicate catalog, composite verifier, evidence-record contract and checks | D1 merged |
| **D3** | `discovery_evidence`, `specialist_deliverable`, `internal_mutation` adapters with real-PG tests | D2 |
| **D4** | `provider_acceptance`, `inbound_effect` adapters and level model (tests-only registration) | D2 |
| **D5** | Structural tests, mutants for D2–D4, traceability doc (original criteria versus later changes, kept separate) | D3, D4 |
| **D6** | Hosted PG18 run on the exact head, PR comment with run ids, independent review | D5 |

Package E depends on the §5.3 contract and on the `nextCheckAt` and `pending` semantics. No Package E work is included.

---

## 13. Boundaries held

No implementation files, deployment, production migration, worker, scheduler, provider authorization, external dispatch or Anthropic dependency. Package E (driver) and Package F (governance, spend, correction gate) are not started. Default-off flags, default-deny admission and the empty production registries stay as they are until separately approved. D9 and the full D13 register are untouched.
