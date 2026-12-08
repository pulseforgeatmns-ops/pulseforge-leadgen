# SPEC-SCOUT-P0-RESEARCH-PLANNER-001 — Executive architectural decisions

Status: approved decisions, library implementation only. **All new production authority is disabled.**
Nothing here is imported by production code; no live model spend is authorized.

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
- The durable memory path is tested against a fake pool only, not a real PostgreSQL.
- The planner, reflector and investigator have no model prompts yet; the shared budget is not wired into the production research budget admission.

## R2: the integrated research loop (library, disabled)
`planning/ResearchLoop.js` is one cycle: comprehend → plan (bounded replanning, then blocked) → execute ranked intents through a deterministic port → adaptive investigation → reflect, all on ONE shared mission budget.
- **Comprehension** (`comprehension.js`, `scout_objective_comprehension_v1`): may only narrow the approved categories and cities; ambiguities are returned for the operator, never guessed through.
- **Prompts** (`prompts.js`): planner, reflector, investigator and comprehension; every page, note or fact is delimited untrusted data; rejection feedback is code-generated only. Prompts grant no authority.
- **Shared deterministic admission**: every call is priced by the shared `estimateClaudeReservation`, reserved on the mission budget, then settled; unpriced, unauthorized or over-ceiling requests are refused, and failed calls keep their reservation. The planner is priced at its maximum input bound because its reservation precedes its prompt. The planner operation allows 4 calls per cycle (one comprehension plus three planning attempts).
- **Adaptive investigation** inside the single authorized cycle: depth ≤ 2, ≤ 4 followed steps, a step must quote the page and link only to a link on it, no repeated step, and budget refusal stops it quietly.
- **Max seam** (`MaxResearchRequest.js`): accepts only a router-dispatched request, requires a durable task id when `MAX_DURABLE_TASKS` is on and an operator-authorized cycle budget; `SCOUT_RESEARCH_LOOP` and `SCOUT_RESEARCH_MODEL_EXECUTION` are both off and neither is set anywhere. It reports to Max a bounded `replenishment.status` and never "admitted".
- **PostgreSQL**: `test/scoutResearchMemoryPostgres.test.js` runs the durable memory path on a disposable PostgreSQL (persist/retrieve, idempotence, tenant isolation, 30/90/180-day lifecycle and revalidation, no new tables). It cannot run as root, so it was not run in this container; the CI step fails on a skip.
