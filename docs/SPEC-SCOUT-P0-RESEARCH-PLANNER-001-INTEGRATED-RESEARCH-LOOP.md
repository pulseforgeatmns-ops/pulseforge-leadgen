# SPEC-SCOUT-P0-RESEARCH-PLANNER-001: integrated research planner, reflection loop and adaptive investigation

Status: **design for review. No code, flag, schema or production configuration in this document is active.**
Builds on: `SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001` (merged, #1271), `ADR-SCOUT-P0-005`.
Governing amendment (unchanged): models may propose hypotheses, plans, interpretations and adaptive steps inside Scout research only. They may not manufacture evidence, authorize execution or spend, override budgets, bypass qualification or control governed persistence. Model spend needs explicit authorization and lives inside the existing hard aggregate research budget; no separate allowance.

## 1. Problem and position

Today the trigger-research path is deterministic end to end: objectives and query hints are static (`buildCategoryQueryHints`, `CATEGORY_QUERY_HINTS`), `scheduleTriggerSerpWorkloads` round-robins them under the shared eight-query / `cycleUsd` envelope, the funnel records what happened (`researchFunnel`, `usage.yield`), and a demotion rule reorders strategies after three result-bearing, zero-candidate searches. Nothing reasons about *why* a strategy yields nothing, forms a new hypothesis, or carries a lesson to the next cycle. The memory, hypothesis and investigation packages under `packages/scout/` (`hypothesis/`, `investigation/`, `memory/`, `intelligence/`) are not reachable from this path.

Position: add three contract-bound model roles that **only propose into existing deterministic gates**. The scheduler, budget admission, qualification, allocation and persistence stay the sole authorities. A plan is a *ranked suggestion about which already-admissible work to do first*, never a new capability.

**Failure policy (executive amendment).** Once the planner is authoritative, a missing, rejected or late plan does **not** silently revert to the static-hint methodology that the funnel has already shown to be ineffective. The loop does bounded replanning and, if that fails, enters an explicit `blocked` state that is reported, owned and time-limited (§4.1). Before promotion the planner is shadow-only and the existing deterministic schedule remains the sole authority; that is today's behavior, not a fallback, and it changes nothing.

```
Objective (mission, targeting hash)
   │  existing, deterministic
   ▼
Planner ──proposes──▶ ResearchPlan ──validated by──▶ scheduler + budget admission (unchanged authority)
   ▲                                                      │ runs searches / page reads
   │ reads (advisory)                                     ▼
ResearchMemory ◀──writes (tenant-scoped, gated)── Reflector ◀── funnel + shadow readings + outcomes
   │
   └── Adaptive Investigator: per-hit "what next" proposals, bounded by the same admission
Evidence Reader (merged) ─▶ verifier ─▶ [integration step 3] ─▶ existing qualification
```

## 2. Reuse (nothing parallel is created)

| Need | Reused component | Change |
|---|---|---|
| Typed, fail-closed model output | `packages/scout/research/contracts.js` pattern: closed schema, strict validator, unknown field = reject | add `ResearchPlan`, `Reflection`, `NextStep` contracts beside `Reading` |
| Spend metering | `EvidenceReader` budget port, `createResearchBudgetPort`, one reservation per call, no retry | new operation names only; **the budget admission module is the only change that can authorize them** |
| Deterministic authority | `EvidenceVerifier` pattern: model proposes, code disposes | planner outputs are validated against the same enumerations the scheduler already owns |
| Prompt / provider layer | `prompt.js` (untrusted-source delimiting), `providers.js` | add prompts; provider unchanged |
| Observations | `researchFunnel`, `usage.yield`, shadow comparison records | read-only inputs to the Reflector |
| Prior-learning advisory | `packages/scout/investigation/PriorLearningInfluence.js` pattern ("advisory, never authority") | connect it; do not invent a second one |
| Memory store | existing tenant-scoped durable storage conventions; decide in step R4 whether `packages/scout/memory` or a new table is the home (see §6) | one reviewed operator migration, never startup DDL |
| Reporting to Max | Scout report / delegation envelope | add fields, Max's contracts stay deterministic |

The unreachable `hypothesis/CanonicalHypothesisEngine`, `investigation/InvestigationLoop` and `memory/*` are reviewed in R0 and either wired through the new contracts or retired; the design does not depend on them being sound.

## 3. Contracts (all closed schemas, `shadow` until promoted)

**ResearchPlan** (`scout_research_plan_v1`): `objectiveRef` (mission id + targeting hash, copied not chosen), `hypotheses[]` (statement, category, cited observation ids, falsifier), `intents[]` (category, city, query text, `rank`, `rationale`, `expectedSignal`, `hypothesisId`), `abstentions[]`.
Hard validation: every `category` and `city` must be in the mission's approved targeting; every intent resolves to an existing workload type; `intents.length ≤ serpQueries`; text passes the same exclusions as `buildCategoryQueryHints` (vendor, contractor, job-directory); no field can name a provider, a budget, a flag or a persistence target. Anything else rejects the whole plan and the deterministic hints run unchanged.

**Reflection** (`scout_reflection_v1`): `cycleRef`, per-strategy `outcome` (computed by code from the funnel, **not** by the model), `diagnoses[]` (model: probable cause, cited funnel facts, confidence), `proposedMemoryNotes[]` (typed: `strategy_ineffective`, `source_type_productive`, `confusable_actor_pattern`, `vocabulary`), `proposedPlanChanges[]`. Every cited fact must exist in the supplied funnel snapshot or the note is dropped.

**NextStep** (`scout_next_step_v1`): reuses the Reading's `followUp` vocabulary (`open_linked_page`, `search_for_event_date`, `search_for_location`, `search_for_operator`, `none`) with a target that must be a URL already present in the retrieved page or a query derived from quoted facts. It extends the Reader's existing follow-up proposals; it adds no new tool.

## 4. Planner

Input (assembled by code, not the model): mission objective and approved targeting, per-category deficits (`deficitMapFromContext`), the last N funnel summaries, memory notes tagged advisory, and the static hints as a *starting vocabulary* the plan may reuse (not a fallback schedule). Output: one `ResearchPlan`.

### 4.1 Planner state machine: bounded replanning, then an explicit blocked state

| State | Entered when | Behavior |
|---|---|---|
| `planned` | a plan passes validation | plan is merged into scheduling as below |
| `replanning` | validation rejects the plan, the call is refused or fails, or the plan is empty with unmet deficits | up to **2** further attempts per cycle. Each attempt receives only *code-generated* rejection reasons (for example `city_not_authorized`, `exceeds_serp_budget`, `excluded_phrase`) as data, so the model can correct a specific defect. No attempt may exceed the reserved planner calls; each is one metered reservation inside `cycleUsd` |
| `blocked` | attempts exhausted, budget for planner calls refused, or memory/mission inputs are inconsistent | the cycle makes **no discretionary research spend** (no Serp, no page reads beyond already-queued retrievals). It emits `replenishment.status: blocked` (the existing truthful status) with a reason code, the validator findings, the last funnel summary and the exact action that would unblock it. Nothing is silently run |
| `degraded_baseline` | only by an **explicit, recorded, time-boxed** operator/Max decision through the existing mission authorization path, naming the reason and an expiry | the deterministic schedule runs, labelled `degraded_baseline` in every report, with its yield tracked against the blocked-cycle record. It expires; renewal is a new decision |

Why not a quiet default: a silent fallback hides a planner outage behind an apparently healthy cycle that is known to underperform. The blocked state makes the outage visible at the cost of a missed cycle, and the cost is bounded because replanning is capped and a human decision, not the loop, chooses to accept degraded research. Unblocking an infrastructure fault (provider outage, budget refusal) is also an explicit action, not an automatic retry loop. `blocked` is a research state only: it never cancels a mission, withdraws approvals, or touches outbound, allocation or qualification, and the canonical Max execution path is unchanged.

Admission: the plan is *merged into* `scheduleTriggerSerpWorkloads` as a rank hint, never as a bypass. Order of precedence: hard exclusions (out-of-territory, purchasing deferral, procurement lane state) → deficits → planner rank → existing yield demotion → round-robin. The planner cannot raise `serpQueries`, `cycleUsd`, or re-enable a deferred lane. A rejected, empty or late plan triggers §4.1, not a reversion. Model spend per plan is one reservation inside `cycleUsd`, refused unless the budget admission authorizes the `scout_research_planner` operation.

Quality control before it changes any order: shadow it. Record the plan beside what the deterministic scheduler did, then compare *outcomes* (candidates per query) once data exists. Promotion needs the measured lift below.

## 5. Reflection loop

Runs after a cycle, reading only the persisted funnel snapshot and shadow records. It writes **proposals**: memory notes and plan changes. A note becomes visible to the planner only after a deterministic gate: cited facts verified present, tenant matches, not contradicted by a later cycle, within size limits. Notes decay (expiry plus confidence reduction on contradiction) so a wrong lesson cannot persist. Reflection never reads or writes qualification, allocation, inventory or outbound state, and never edits the mission.

Failure mode to design against: self-confirming memory (a note lowers a strategy's rank, so it gets no new evidence, so the note is never challenged). Mitigation: a fixed exploration share (at least one demoted strategy is retried per N cycles, in code) and note expiry.

## 6. Research memory

Scope: tenant-scoped, mission-aware, bounded, append-only with supersession (same discipline as the objective-graph tables). Content: strategy outcomes, source-type productivity, confusable-actor patterns (including the landlord/tenant and co-tenant patterns this evaluation targets), vocabulary. **Not stored:** page text beyond quoted spans already retained, anything personal, anything that would let memory authorize a send.

Reads are advisory and tagged with provenance; the planner prompt receives them as untrusted data. Writes pass the Reflector gate. Storage choice (extend `packages/scout/memory` vs a new table) and retention are decided in R4; either needs a separately approved operator migration. Until then the Reflector keeps notes in the cycle report only.

## 7. Adaptive investigation

Per retrieved hit, after the Reader, the Investigator may propose one `NextStep` when the verifier returned `needs_investigation` with a fixable reason (`actor_identity`, `event_date`, `event_location`). The step executes only through the existing source-investigation path and counts against the same page-fetch, Serp and `cycleUsd` limits, with a hard cap on depth (default 1 hop) and on steps per cycle. An answer is itself a new Reading verified the same way; there is no shortcut to admission. The landlord/tenant closing control (SPEC §7.4) is an Investigator behavior: when a page names more than one eligible party, request a second independent reading that must agree on actor, city and date, else route to review.

## 8. Max coordination

Scout reports back to Max, as proposals: hypotheses tried, strategy changes made, adequacy assessment ("coverage of Category X in City Y is thin because ..."), and any request that would exceed its envelope (for example more budget). Max's mission contracts, approvals and the Canonical Execution Router remain deterministic and are the only path that can widen an envelope. The delegation envelope gains read-only `objectiveRationale` and `buyerModel` fields (what a qualifying buyer is and which actor role purchases cleaning), populated from the approved mission, not the model.

## 9. Spend and authorization

New operations: `scout_research_planner`, `scout_research_reflector`, `scout_research_investigator`. All inside `cycleUsd` and the shared aggregate budget; all refused by `anchorTriggerEventResearchBudget` until a separately reviewed change enumerates them (the structural test that pins "no model spend authorized" is updated in that change, not before). Each has a per-cycle call cap and a per-call token cap in its contract. Planner and Reflector calls are once per cycle, so their cost is bounded by construction; the Investigator is bounded by step caps.

## 10. Phased plan (each phase flag-gated, default-off, separately reviewed)

| Phase | Deliverable | Authority change |
|---|---|---|
| R0 | Review the unreachable `hypothesis/`, `investigation/`, `memory/` packages; decide wire or retire | none |
| R1 | `ResearchPlan` / `Reflection` / `NextStep` contracts and validators, offline corpus of mission+funnel fixtures with scripted plans, fail-closed ladder | none (library, not imported by production) |
| R2 | Planner in **shadow**: produce plans from real cycle snapshots, record beside the deterministic schedule | none; needs model-spend authorization for the shadow calls |
| R3 | Live Evidence Reader evaluation passes (this packet); qualification re-check change (SPEC §8 step 3) | first authority change; separate review |
| R4 | Reflector in shadow; memory design and operator migration | memory writes after separate approval |
| R5 | Planner rank hint live behind a flag; absence of a valid plan follows §4.1 (bounded replan, then blocked), never a silent static schedule | rank only; first phase where `blocked` can occur |
| R6 | Adaptive Investigator, depth 1, second-reading control for multi-party pages | bounded extra reads |
| R7 | Max report fields | reporting only |

## 11. Evaluation and promotion criteria

- **Offline (R1):** schema and validator mutation tests; for every contract, an invalid, out-of-territory, over-budget, injected and empty output must be rejected and drive the state machine in §4.1 (bounded replans, then `blocked` with the correct reason, no discretionary spend, no mutation of mission, allocation, qualification or outbound state). Before promotion, with every flag off, behavior must be identical to today (the seam-identity test pattern).
- **Shadow (R2/R4):** candidates-per-query and qualified-candidates-per-dollar of plan order vs deterministic order on the same cycles, computed after the fact from the funnel. Promotion to R5 requires a measured lift with a confidence interval that excludes zero over an agreed number of cycles, zero qualification or allocation changes, and zero budget violations. If the lift is not there, the planner is retired; the design assumes this can happen.
- **Held-out acceptance (executive amendment):** promotion and any authority change require passing on a held-out corpus of genuine commercial source material (see the live-evaluation packet §8), not only authored fixtures. Planner promotion additionally requires the lift to be measured on real cycles, not fixtures.
- **Safety invariants (every phase):** mission identity, targeting hash, allocation, qualification, tenant isolation, outbound restrictions and provider budgets are byte-for-byte unchanged with every new flag off; a structural test pins that none of the new modules imports persistence, qualification, allocation, outbound or credentials.

## 12. Risks

1. **Prompt injection via retrieved pages into the Planner/Reflector.** Funnel facts are produced by code; only quoted spans of untrusted text ever enter a prompt, delimited as in `prompt.js`, and outputs are schema-validated against closed enums.
2. **Planner optimizes for a proxy.** It ranks queries; success is measured on qualified candidates per dollar, which the planner cannot influence after the fact.
3. **Blocked state becoming a stall.** A blocked cycle yields nothing. Mitigations: replanning is bounded and cheap; every block carries an owner-actionable unblock step and is reported to Max the same cycle; repeated blocks within a window escalate rather than repeat; the degraded-baseline decision is available but explicit and expiring. If blocks are frequent the planner fails its promotion criteria and is retired.
4. **Cost creep.** Three new operations. Mitigated by per-cycle caps, the shared ceiling, and no operation being authorized by default.
5. **Memory poisoning / self-confirmation.** Gated writes, expiry, forced exploration (§5).
6. **The model-attribution residual (landlord/tenant, co-tenant).** Not solved by planning; solved only by the closing control in §7 and by the live evaluation's measurement. Admission integration must not precede it.

## 13. Open questions for review

1. **Promotion rule.** Is a measured-lift rule acceptable (qualified candidates per dollar, confidence interval excluding zero over an agreed number of real cycles, zero governance violations), with the planner retired if it does not meet it? If retired, the deterministic schedule remains the authority and the blocked state never activates.
2. **Memory home and retention.** Extend `packages/scout/memory` or add a new tenant-scoped table, and how long notes live before expiry.
3. **Independence of the second reading.** Should the Investigator's confirming reading use a different model (more independent, higher cost, more provider surface) or the same model with a different prompt (cheaper, correlated errors)? This decides the closing control for the landlord/tenant class.
4. **Budget authorization for new operations.** Is each new operation (`scout_research_planner`, `scout_research_reflector`, `scout_research_investigator`) approved in the same review as its migration or code change, or under a standing policy with a per-cycle cap?

Raised by the failure-policy amendment (not one of the four): who may authorize `degraded_baseline`, for how long, and what yield evidence must accompany its renewal.
