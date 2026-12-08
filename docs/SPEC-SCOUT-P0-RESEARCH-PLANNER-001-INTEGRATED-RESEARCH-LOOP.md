# SPEC-SCOUT-P0-RESEARCH-PLANNER-001: integrated research planner, reflection loop and adaptive investigation

Status: **design for review. No code, flag, schema or production configuration in this document is active.**
Builds on: `SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001` (merged, #1271), `ADR-SCOUT-P0-005`.
Governing amendment (unchanged): models may propose hypotheses, plans, interpretations and adaptive steps inside Scout research only. They may not manufacture evidence, authorize execution or spend, override budgets, bypass qualification or control governed persistence. Model spend needs explicit authorization and lives inside the existing hard aggregate research budget; no separate allowance.

## 1. Problem and position

Today the trigger-research path is deterministic end to end: objectives and query hints are static (`buildCategoryQueryHints`, `CATEGORY_QUERY_HINTS`), `scheduleTriggerSerpWorkloads` round-robins them under the shared eight-query / `cycleUsd` envelope, the funnel records what happened (`researchFunnel`, `usage.yield`), and a demotion rule reorders strategies after three result-bearing, zero-candidate searches. Nothing reasons about *why* a strategy yields nothing, forms a new hypothesis, or carries a lesson to the next cycle. The memory, hypothesis and investigation packages under `packages/scout/` (`hypothesis/`, `investigation/`, `memory/`, `intelligence/`) are not reachable from this path.

Position: add three contract-bound model roles that **only propose into existing deterministic gates**. The scheduler, budget admission, qualification, allocation and persistence stay the sole authorities. A plan is a *ranked suggestion about which already-admissible work to do first*, never a new capability.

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

Input (assembled by code, not the model): mission objective and approved targeting, per-category deficits (`deficitMapFromContext`), the last N funnel summaries, memory notes tagged advisory, the static hints as the fallback list. Output: one `ResearchPlan`.

Admission: the plan is *merged into* `scheduleTriggerSerpWorkloads` as a rank hint, never as a bypass. Order of precedence: hard exclusions (out-of-territory, purchasing deferral, procurement lane state) → deficits → planner rank → existing yield demotion → round-robin. The planner cannot raise `serpQueries`, `cycleUsd`, or re-enable a deferred lane. A rejected, empty or late plan means today's behavior exactly. Model spend per plan is one reservation inside `cycleUsd`, refused unless the budget admission authorizes the `scout_research_planner` operation.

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
| R5 | Planner rank hint live behind a flag, deterministic fallback always on | rank only |
| R6 | Adaptive Investigator, depth 1, second-reading control for multi-party pages | bounded extra reads |
| R7 | Max report fields | reporting only |

## 11. Evaluation and promotion criteria

- **Offline (R1):** schema and validator mutation tests; for every contract, an invalid, out-of-territory, over-budget, injected and empty output must be rejected and fall back to deterministic behavior with identical results (the seam-identity test pattern).
- **Shadow (R2/R4):** candidates-per-query and qualified-candidates-per-dollar of plan order vs deterministic order on the same cycles, computed after the fact from the funnel. Promotion to R5 requires a measured lift with a confidence interval that excludes zero over an agreed number of cycles, zero qualification or allocation changes, and zero budget violations. If the lift is not there, the planner is retired; the design assumes this can happen.
- **Safety invariants (every phase):** mission identity, targeting hash, allocation, qualification, tenant isolation, outbound restrictions and provider budgets are byte-for-byte unchanged with every new flag off; a structural test pins that none of the new modules imports persistence, qualification, allocation, outbound or credentials.

## 12. Risks

1. **Prompt injection via retrieved pages into the Planner/Reflector.** Funnel facts are produced by code; only quoted spans of untrusted text ever enter a prompt, delimited as in `prompt.js`, and outputs are schema-validated against closed enums.
2. **Planner optimizes for a proxy.** It ranks queries; success is measured on qualified candidates per dollar, which the planner cannot influence after the fact.
3. **Cost creep.** Three new operations. Mitigated by per-cycle caps, the shared ceiling, and no operation being authorized by default.
4. **Memory poisoning / self-confirmation.** Gated writes, expiry, forced exploration (§5).
5. **The model-attribution residual (landlord/tenant, co-tenant).** Not solved by planning; solved only by the closing control in §7 and by the live evaluation's measurement. Admission integration must not precede it.

## 13. Open questions for review

1. Is a measured-lift promotion rule for the Planner acceptable, including retirement if it fails?
2. Storage home for memory (`packages/scout/memory` vs new table), and retention period.
3. Should the Investigator's second reading use a different model than the first (independence) or the same model with a different prompt (cost)?
4. Who approves each new operation's budget authorization: the same step as the migration review, or a standing policy?
