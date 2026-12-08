# SPEC-SCOUT-P0-RESEARCH-PLANNER-001 — Executive architectural decisions

Status: approved decisions, library implementation only. **All new production authority is disabled.**
The disabled Max composition point has no router or worker registration. No live model spend is authorized.

| # | Decision | Implementation |
|---|---|---|
| 1 | **Promotion** is staged: offline evaluation → held-out evaluation → bounded production pilot → sustained performance → broader authority. Measure qualified candidates per dollar with commercial relevance, evidence integrity, adaptability and objective fulfillment. Statistical confidence is required only for broader authority. Underperformance is diagnosed, never an automatic abandonment. | `planning/StagedAcceptance.js` (`STAGES`, `canAdvance`, `diagnoseUnderperformance`) |
| 2 | **Memory** extends `packages/scout/memory`. Retention: unsuccessful strategies 30 d, source reliability 90 d, validated hypotheses 180 d with revalidation (weight 0.5 after 90 d, hidden at 180 d). Evidence and audit lifecycles untouched. | `memory/ResearchMemory.js`; memory type `research_note` in the existing `scout_intelligence_memory` table — no new table or migration. Expired notes are hidden, not deleted. Notes are advisory, `authority:'none'`. |
| 3 | **Confirmation**: independent same-model prompts for ordinary confirmation; ownership ambiguity, contradiction and purchasing-responsibility uncertainty escalate to stronger independent verification. Model agreement alone is insufficient; unresolved material facts → investigate or hold. | `planning/ConfirmationPolicy.js` (`decideConfirmation`; verdicts confirmed / escalate / investigate / hold; `admissionEligible` always false) |
| 4 | **Budget**: operation contracts for planner, reflector, investigator and evidence reader, all drawing on one shared mission-bound aggregate budget. No live production model spend authorized. | `planning/OperationContracts.js` (`createMissionResearchBudget`; authorized-operation set empty by default) |
| 5 | **Degraded baseline**: executive operator only, max 72 h, explicit scope, spending ceiling, rationale and expected outcome; renewal requires demonstrated commercial value. Max may recommend, never authorize. | `planning/PlanningLoop.js` (`authorizeDegradedBaseline`) |

Planner failure policy: bounded replanning (at most 2, code-generated feedback only), then an explicit `blocked` state. There is no code path to a silent static schedule.

## Assumptions to confirm
- 90-day retention for `confusable_actor_pattern` and `vocabulary` notes is an assumption.

## R2: the integrated research loop (library, disabled)
`planning/ResearchLoop.js` is one cycle: comprehend → plan (bounded replanning, then blocked) → execute ranked intents through a deterministic port → adaptive investigation → reflect, all on ONE shared mission budget.
- **Comprehension** (`comprehension.js`, `scout_objective_comprehension_v1`): may only narrow the approved categories and cities; ambiguities are returned for the operator, never guessed through.
- **Prompts** (`prompts.js`): planner, reflector, investigator and comprehension; every page, note or fact is delimited untrusted data; rejection feedback is code-generated only. Prompts grant no authority.
- **Shared deterministic admission**: every call is priced by the shared `estimateClaudeReservation`, reserved on the mission budget, then settled; unpriced, unauthorized or over-ceiling requests are refused, and failed calls keep their reservation. The planner is priced at its maximum input bound because its reservation precedes its prompt. The planner operation allows 4 calls per cycle (one comprehension plus three planning attempts). The call limit leaves all monetary ceilings unchanged.
- **Adaptive investigation** inside the single authorized cycle: depth ≤ 2, ≤ 4 followed steps, a step must cite the page. It can follow an existing link or propose a fresh, deduplicated query for the parent intent, within the remaining cycle query allowance. Refused investigations return unresolved work for Max.
- **Max seam** (`MaxResearchRequest.js`): accepts only a router-dispatched request, requires a durable task id when `MAX_DURABLE_TASKS` is on and an operator-authorized cycle budget; `SCOUT_RESEARCH_LOOP` and `SCOUT_RESEARCH_MODEL_EXECUTION` are both off and neither is set anywhere. It reports to Max a bounded `replenishment.status` and never "admitted".
- **PostgreSQL**: `test/scoutResearchMemoryPostgres.test.js` runs the durable memory path on a disposable PostgreSQL (persist/retrieve, idempotence, tenant isolation, 30/90/180-day lifecycle and revalidation, no new tables). CI requires executed tests, zero failures and zero skips.

### Canonical accounting and recovery

`services/maxReliability/scoutResearchCycle.js` binds the loop to a running Max task, verifies the accepted request against the mission budget and gives the loop the smaller of the accepted and canonical cycle ceilings. Provider calls use the existing research budget scope and `api_usage_events`. A stage reference on the canonical reservation ties it to the fenced Max checkpoint. The canonical provider allowlist still refuses Scout model operations, even when both research switches are passed as true. The adapter has no route, scheduler, live transport or deployment registration.

The task checkpoint records a stage before it can call a provider and records the result or refusal before the loop advances. Recovery replays completed stages. A new owner that finds an attempted stage with no result stops the cycle and reports the known reservations and evidence to Max. Reserved calls remain charged. A completed checkpoint can be published to the canonical Max result after takeover without running the loop again. The cycle report surfaces the unresolved objective and allows a subsequent cycle to use the prior report by its accepted task reference.

An expired production research-only grant still cannot be reclaimed with the same cycle ID. Further paid work requires a new authorized claim. The existing Tenant 10 grant authorizes only its metered Google Places path, and this change leaves that provider policy in place. Pilot activation requires a separate approval and registration using the production grant, objective budget and provider policies in force at that time.

CI uses disposable PostgreSQL for memory, canonical reservation and settlement, refusal handoff, and recovery at reservation, settlement and final report boundaries. The database tests execute synthetic transport only.
