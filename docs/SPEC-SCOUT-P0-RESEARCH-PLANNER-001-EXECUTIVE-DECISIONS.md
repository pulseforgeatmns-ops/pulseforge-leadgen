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

## R2: the integrated research loop (library, disabled)
`planning/ResearchLoop.js` is one cycle: comprehend → plan (bounded replanning, then blocked) → execute ranked intents through a deterministic port → adaptive investigation → reflect, all on ONE shared mission budget.
- **Comprehension** (`comprehension.js`, `scout_objective_comprehension_v1`): may only narrow the approved categories and cities; ambiguities are returned for the operator, never guessed through.
- **Prompts** (`prompts.js`): planner, reflector, investigator and comprehension; every page, note or fact is delimited untrusted data; rejection feedback is code-generated only. Prompts grant no authority.
- **Shared deterministic admission**: every call is priced by the shared `estimateClaudeReservation`, reserved on the mission budget, then settled; unpriced, unauthorized or over-ceiling requests are refused, and failed calls keep their reservation. The planner is priced at its maximum input bound because its reservation precedes its prompt. The planner operation allows 4 calls per cycle (one comprehension plus three planning attempts). The call limit leaves all monetary ceilings unchanged.
- **Adaptive investigation** inside the single authorized cycle: depth ≤ 2, ≤ 4 followed steps, a step must cite the page. It can follow an existing link or propose a fresh, deduplicated query for the parent intent, within the remaining cycle query allowance. Refused investigations return unresolved work for Max.
- **Max seam** (`MaxResearchRequest.js`): accepts only a router-dispatched request, requires a durable task id when `MAX_DURABLE_TASKS` is on and an operator-authorized cycle budget; `SCOUT_RESEARCH_LOOP` and `SCOUT_RESEARCH_MODEL_EXECUTION` are both off and neither is set anywhere. It reports to Max a bounded `replenishment.status` and never "admitted".
- **PostgreSQL**: `test/scoutResearchMemoryPostgres.test.js` runs the durable memory path on a disposable PostgreSQL (persist/retrieve, idempotence, tenant isolation, 30/90/180-day lifecycle and revalidation, no new tables). CI requires executed tests, zero failures and zero skips.

### Canonical integration and acceptance

Production remains disabled. The current loop uses injected ports. Its results and refusal reports are in memory, and successful tests of those ports cover the library only.

1. Bind the loop to Max’s durable task owner and the existing Scout cycle claim. Source tenant, mission, targeting, cycle and monetary limits from the verified grant and objective authority. Use `createResearchBudgetAdmission` for the cycle scope and `reserveApiCall` / `settleApiCall` for provider policy and accounting. The production admission currently refuses Scout model operations. Any future allowlist must intersect the same verified grant and operation contracts. Enforce call counts from durable reservations under the existing transaction lock. If the objective-level ceiling also applies, bind the canonical objective reservation to the same provider attempt and reconcile it against the same outcome.
2. Use Max’s fenced `checkpoint` for the accepted objective, plan, cursor, investigation queue, evidence references and report disposition. Give each side-effecting stage a stable attempt key. Bind the canonical reservation ID to that key before dispatch and durably record the outcome before advancing. Resume recorded results. A dispatch with an uncertain outcome stays charged and enters recovery for reconciliation. Takeover, cancellation and stale owners must pass the existing execution fence.
3. Persist budget refusal code, stage, affected intent or source, remaining objective and operator action in the canonical task result. Ensure Max reads the persisted disposition after restart. Test refusal before each provider stage and require a durable record that explains which work can resume.
4. Route query proposals through the existing provider executor and its canonical reservation path. Constrain rendered query scope with the approved city and event category. Demonstrate that a follow-up query can recover missing evidence, that an out-of-scope or duplicate proposal cannot execute, and that refusal leaves a recoverable objective.
5. Carry fact-cited reflection forward as scoped strategy input from the completed cycle. Demonstrate a change in the next validated search order or strategy with the same mission authority. Test altered reflection with the same prior evidence and test stale or uncited reflection. Include interruption tests on real PostgreSQL at reservation, dispatch, settlement and final Max report boundaries.
