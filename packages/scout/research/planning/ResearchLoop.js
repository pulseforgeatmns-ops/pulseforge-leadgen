'use strict';

/**
 * One coherent research cycle: comprehend -> plan -> execute intents -> adaptive
 * investigation -> reflect, inside ONE authorized cycle and ONE shared budget.
 *
 * Every model call goes through `admit()`: a deterministic price (shared
 * `estimateClaudeReservation`) -> `budget.reserve` -> call -> `budget.settle`.
 * An unpriced request, an unauthorized operation or an exhausted ceiling is a
 * refusal, never a retry or a cheaper substitute. Failed or uncertain calls keep
 * their full reservation. Adaptive investigation is bounded (depth, steps,
 * per-cycle investigator cap, visited set) and records unresolved work on refusal.
 *
 * Ports (all injected; this module owns no provider, database or scheduler):
 *   models.{comprehend,plan,reflect,investigate}({system,user,maxTokens}) -> raw object
 *   ports.executeIntent(intent) -> {hits:[Hit], facts:[{id,...}]}   deterministic search+read+verify
 *   ports.followStep(step, hit) -> {hits:[Hit], facts:[...]}        deterministic follow of a validated step
 *   ports.memory.{retrieve(), persist(notes)}                       optional advisory memory
 *   ports.previousReport(scope) -> trusted prior terminal report    optional ranking input
 * Hit = {sourceId, pageText, linkedUrls:Set, outcome:'verified'|'needs_investigation'|'rejected'|'no_event', missing?}
 * Nothing here admits a candidate: `admissionEligible` is always false.
 */

const { estimateClaudeReservation } = require('../../../../utils/apiPricing');
const { OPERATIONS, BudgetRefusal } = require('./OperationContracts');
const { validateComprehension, validateComprehensionAgainstMission } = require('./comprehension');
const { validateReflection, validateNextStep } = require('./contracts');
const { gateReflection, validateNextStepAgainstPage } = require('./PlanValidator');
const { runPlanningCycle } = require('./PlanningLoop');
const P = require('./prompts');

const normalizeQuery = (value) => value.trim().toLowerCase().replace(/\s+/g, ' ');

const DEFAULTS = Object.freeze({ maxDepth: 2, maxFollowSteps: 4 });
const intentKey = (intent) => JSON.stringify([intent.category, normalizeQuery(intent.city), normalizeQuery(intent.queryText)]);

function forInvestigation(hit) {
  const recoverable = hit.verification?.events?.filter((event) => event.recovery?.kind === 'recoverable') || [];
  if (hit.outcome === 'needs_investigation' || !recoverable.length) return hit;
  // A rejected reading remains rejected for admission. Its recoverable evidence
  // gap can still consume one of the existing bounded investigation steps.
  return { ...hit, evidenceOutcome: hit.outcome, outcome: 'needs_investigation',
    missing: recoverable.flatMap((event) => event.recovery.deficiencies).join(', ').slice(0, 300) };
}

function orderIntents(intents, previous, scope) {
  const adjustment = new Map();
  if (previous?.state === 'completed'
    && previous.tenantId === scope.tenantId && previous.missionId === scope.missionId
    && previous.targetingHash === scope.targetingHash && previous.cycleId !== scope.cycleId) {
    for (const signal of previous.reflection?.rankingSignals || []) {
      // Conflicting signals cancel. Each prior strategy can move into at most one priority band.
      const sign = signal.action === 'raise_rank' ? -1 : signal.action === 'lower_rank' ? 1 : 0;
      if (adjustment.has(signal.intentKey) && adjustment.get(signal.intentKey) !== sign) {
        adjustment.set(signal.intentKey, 0);
      } else {
        adjustment.set(signal.intentKey, sign);
      }
    }
  }
  const priority = (intent) => adjustment.get(intentKey(intent)) || 0;
  return [...intents].sort((a, b) => priority(a) - priority(b) || a.rank - b.rank);
}

function reflectionRankingSignals(changes, facts, intentsById) {
  const attribution = new Map();
  for (const fact of facts) {
    attribution.set(fact.id, attribution.has(fact.id) && attribution.get(fact.id) !== fact.intentId ? null : fact.intentId);
  }
  return changes.flatMap((change) => {
    if (!['raise_rank', 'lower_rank'].includes(change.action)) return [];
    const intent = intentsById.get(change.target);
    if (!intent || !change.citedFacts.every((id) => attribution.get(id) === intent.id)) return [];
    return [{ intentKey: intentKey(intent), action: change.action, citedFacts: change.citedFacts }];
  });
}

function priceFor(operation, model, system, user) {
  const spec = OPERATIONS[operation];
  if (!spec) return null;
  const usd = estimateClaudeReservation({ model, max_tokens: spec.maxOutputTokens, system: [{ type: 'text', text: system }], messages: [{ role: 'user', content: [{ type: 'text', text: user.slice(0, spec.maxInputChars) }] }] });
  return typeof usd === 'number' ? usd : null;
}

async function runResearchCycle({ request, mission, models, ports = {}, budget, modelId, limits = {} } = {}) {
  if (!request || !mission || !models || !budget || !modelId) throw new Error('runResearchCycle requires request, mission, models, budget and modelId');
  if (request.missionId !== mission.missionId) throw new Error('Research request does not match the approved mission');
  const lim = { ...DEFAULTS, ...limits };
  const scope = { tenantId: request.tenantId, missionId: mission.missionId, targetingHash: mission.targetingHash, cycleId: request.cycleId };
  const report = {
    ...scope, state: 'planned', replenishmentStatus: null,
    comprehension: null, plan: null, attempts: [], hits: [], investigations: [], reflection: null, notes: [], stoppedBy: null,
    admissionEligible: false, budget: null, unresolved: [],
    admission: null,
  };
  await budget.startCycle();
  const runStage = ports.runStage || ((_stage, _detail, work) => work());

  // Deterministic admission wrapper: price, reserve, call, settle.
  async function admit(operation, build, call) {
    const { system, user } = build;
    const boundedUser = user.slice(0, OPERATIONS[operation].maxInputChars);
    const usd = priceFor(operation, modelId, system, boundedUser);
    const id = await budget.reserve({ operation, missionId: request.missionId, estimatedUsd: usd }); // throws BudgetRefusal
    let out;
    try {
      out = await call({ system, user: boundedUser, maxTokens: OPERATIONS[operation].maxOutputTokens });
    } catch (err) {
      await budget.settle(id, { status: 'uncertain' });
      throw err;
    }
    await budget.settle(id, { status: 'ok', estimatedUsd: usd });
    return out;
  }
  const finish = async (state, replenishmentStatus, stoppedBy = null) => {
    if (state === 'blocked' && !report.unresolved.length) {
      report.unresolved.push({ stage: 'planning', reason: stoppedBy });
    }
    report.state = state; report.replenishmentStatus = replenishmentStatus; report.stoppedBy = stoppedBy || report.stoppedBy; report.budget = await budget.snapshot(); return report;
  };

  // 1. Comprehension (one attempt; ambiguity is reported, not guessed through)
  let comp;
  try {
    const raw = await runStage('comprehension', {}, () => admit('scout_research_planner', { system: P.SYSTEM.comprehension, user: P.comprehensionContent({ mission, objectiveText: request.objectiveText }) }, models.comprehend));
    comp = validateComprehension(raw);
    const v = validateComprehensionAgainstMission(comp, mission);
    if (!v.ok) { report.attempts.push({ stage: 'comprehension', outcome: 'mission_rejected', findings: v.findings }); return finish('blocked', 'blocked', 'objective_not_comprehended'); }
  } catch (err) {
    if (err.code === 'scout_research_interrupted') throw err;
    if (err instanceof BudgetRefusal) report.unresolved.push({ stage: 'comprehension', reason: err.code });
    report.attempts.push({ stage: 'comprehension', outcome: err.code === 'operation_not_authorized' || err.name === 'BudgetRefusal' ? 'budget_refused' : 'failed', findings: [] });
    return finish('blocked', 'blocked', err.name === 'BudgetRefusal' ? 'planner_budget_refused' : 'objective_not_comprehended');
  }
  report.comprehension = comp;
  if (comp.ambiguities.length) return finish('blocked', 'blocked', 'objective_ambiguous');
  const understoodMission = { ...mission, categories: new Set(comp.categories), cities: new Set(comp.cities) };

  // 2. Advisory memory + plan (bounded replanning, then blocked)
  const notes = ports.memory ? await runStage('memory_read', {}, () => ports.memory.retrieve().catch(() => [])) : [];
  // The planner's reservation is taken BEFORE its prompt exists (feedback changes the size), so it is priced at the
  // operation's maximum input bound: deterministic and conservative. Settlement happens after the call.
  let held = null;
  const plannerPrice = priceFor('scout_research_planner', modelId, P.SYSTEM.planner, 'x'.repeat(OPERATIONS.scout_research_planner.maxInputChars));
  const planned = await runStage('plan', {}, () => runPlanningCycle({
    mission: understoodMission, maxReplans: Math.min(2, lim.maxReplans ?? 2),
    reserve: async () => { held = await budget.reserve({ operation: 'scout_research_planner', missionId: request.missionId, estimatedUsd: plannerPrice }); },
    propose: async ({ attempt, feedback }) => {
      const id = held; held = null;
      let out;
      try {
        out = await models.plan({ system: P.SYSTEM.planner, user: P.plannerContent({ mission: understoodMission, comprehension: comp, notes, observations: request.observations || [], attempt, feedback }).slice(0, OPERATIONS.scout_research_planner.maxInputChars), maxTokens: OPERATIONS.scout_research_planner.maxOutputTokens });
      } catch (err) {
        await budget.settle(id, { status: 'uncertain' });
        throw err;
      }
      await budget.settle(id, { status: 'ok', estimatedUsd: plannerPrice });
      return out;
    },
  }));
  report.attempts.push(...planned.attempts.map((a) => ({ stage: 'plan', ...a })));
  if (planned.state !== 'planned') {
    report.unresolved.push({ stage: 'planning', reason: planned.attempts.at(-1)?.refusal || planned.blocked.reasonCode,
      nextAction: planned.blocked.unblockAction });
    return finish('blocked', 'blocked', planned.blocked.reasonCode);
  }
  report.plan = planned.plan;

  // 3. Execute intents in rank order (deterministic path), collecting funnel facts
  const facts = [];
  const hits = [];
  const intentsById = new Map(planned.plan.intents.map((intent) => [intent.id, intent]));
  const queries = new Set(planned.plan.intents.map((intent) => normalizeQuery(intent.queryText)));
  let queryAttempts = planned.plan.intents.length;
  const previous = ports.previousReport && scope.tenantId ? await runStage('previous_report', {}, async () => (await ports.previousReport(scope)) ?? null) : null;
  const ordered = orderIntents(planned.plan.intents, previous, scope);
  for (const [index, intent] of ordered.entries()) {
    let out;
    try {
      out = await runStage('search', { intentId: intent.id }, () => ports.executeIntent(intent));
    } catch (err) {
      if (!(err instanceof BudgetRefusal)) throw err;
      for (const pending of ordered.slice(index)) report.unresolved.push({ stage: 'search', intentId: pending.id, reason: err.code });
      report.stoppedBy = err.code;
      break;
    }
    facts.push(...(out.facts || []).map((fact) => ({ ...fact, intentId: intent.id })));
    for (const h of out.hits || []) hits.push({ ...forInvestigation(h), intentId: intent.id, depth: 0 });
  }

  // 4. Adaptive investigation within this cycle only
  const visited = new Set();
  let steps = 0;
  const queue = hits.filter((h) => h.outcome === 'needs_investigation');
  while (queue.length && steps < lim.maxFollowSteps) {
    const hit = queue.shift();
    if (hit.depth >= lim.maxDepth) { report.investigations.push({ sourceId: hit.sourceId, outcome: 'depth_limit' }); continue; }
    let step;
    try {
      const raw = await runStage('investigate', { intentId: hit.intentId, sourceId: hit.sourceId }, () => admit('scout_research_investigator', { system: P.SYSTEM.investigator, user: P.investigatorContent({ hit }) }, models.investigate));
      step = validateNextStep(raw);
    } catch (err) {
      if (err.name === 'BudgetRefusal') {
        for (const pending of [hit, ...queue.splice(0)]) {
          report.investigations.push({ sourceId: pending.sourceId, outcome: `stopped_${err.code}` });
          report.unresolved.push({ stage: 'investigation', intentId: pending.intentId, sourceId: pending.sourceId, reason: err.code });
        }
        report.stoppedBy = err.code;
        break;
      }
      if (err.code === 'scout_research_interrupted') throw err;
      report.investigations.push({ sourceId: hit.sourceId, outcome: 'step_invalid' }); continue;
    }
    const check = validateNextStepAgainstPage(step, { pageText: hit.pageText, linkedUrls: hit.linkedUrls || new Set() });
    const dedupe = `${step.action}|${step.target}`;
    if (!check.ok || step.hitRef.sourceId !== hit.sourceId || visited.has(dedupe)) {
      report.investigations.push({ sourceId: hit.sourceId, outcome: check.ok ? 'duplicate_or_foreign' : 'step_rejected', findings: check.findings }); continue;
    }
    visited.add(dedupe); steps += 1;
    let out;
    try {
      if (step.action === 'open_linked_page') {
        out = await runStage('follow', { intentId: hit.intentId, sourceId: hit.sourceId }, () => ports.followStep(step, hit));
      } else {
        const parent = intentsById.get(hit.intentId);
        const query = normalizeQuery(step.target);
        if (queries.has(query) || understoodMission.excludedPatterns.some((pattern) => pattern.test(step.target))) {
          report.investigations.push({ sourceId: hit.sourceId, outcome: 'query_rejected' });
          continue;
        }
        if (queryAttempts >= understoodMission.serpQueries) {
          report.unresolved.push({ stage: 'investigation', intentId: hit.intentId, sourceId: hit.sourceId, reason: 'serp_query_ceiling' });
          report.stoppedBy ||= 'serp_query_ceiling';
          continue;
        }
        queries.add(query);
        queryAttempts += 1;
        out = await runStage('follow_search', { intentId: hit.intentId, sourceId: hit.sourceId },
          () => ports.executeIntent({ ...parent, queryText: step.target, rationale: step.reason }));
      }
    } catch (err) {
      if (!(err instanceof BudgetRefusal)) throw err;
      for (const pending of [hit, ...queue]) report.unresolved.push({ stage: 'investigation', intentId: pending.intentId, sourceId: pending.sourceId, reason: err.code });
      report.stoppedBy = err.code;
      break;
    }
    facts.push(...(out.facts || []).map((fact) => ({ ...fact, intentId: hit.intentId })));
    report.investigations.push({ sourceId: hit.sourceId, outcome: 'followed', action: step.action });
    for (const h of out.hits || []) {
      const next = { ...forInvestigation(h), intentId: hit.intentId, depth: hit.depth + 1, parentSourceId: hit.sourceId };
      hits.push(next);
      if (next.outcome === 'needs_investigation') queue.push(next);
    }
  }
  report.hits = hits.map((h) => ({ sourceId: h.sourceId, intentId: h.intentId, depth: h.depth, outcome: h.outcome }));

  // 5. Reflection (one call); only fact-cited output survives the gate
  const verified = hits.filter((h) => h.outcome === 'verified').length;
  try {
    const raw = await runStage('reflect', {}, () => admit('scout_research_reflector', { system: P.SYSTEM.reflector, user: P.reflectorContent({ missionId: request.missionId, cycleId: request.cycleId, facts }) }, models.reflect));
    const gated = gateReflection(validateReflection(raw), new Set(facts.map((f) => f.id)), { missionId: request.missionId, cycleId: request.cycleId });
    report.reflection = {
      diagnoses: gated.diagnoses, changes: gated.changes, dropped: gated.dropped,
      rankingSignals: reflectionRankingSignals(gated.changes, facts, intentsById),
    };
    report.notes = gated.notes;
    if (ports.memory && gated.notes.length) {
      await runStage('memory_write', {}, async () => {
        await ports.memory.persist(gated.notes, { missionId: request.missionId, cycleId: request.cycleId });
        return null;
      });
    }
  } catch (err) {
    if (err.code === 'scout_research_interrupted') throw err;
    report.reflection = { skipped: err.name === 'BudgetRefusal' ? err.code : 'reflection_invalid' };
    if (err.name === 'BudgetRefusal') {
      report.unresolved.push({ stage: 'reflection', reason: err.code });
      report.stoppedBy ||= err.code;
    }
  }
  if (ports.admitVerified) {
    try {
      report.admission = await runStage('admission', { sourceIds: hits.filter((h) => h.outcome === 'verified').map((h) => h.sourceId) },
        () => ports.admitVerified(hits.filter((h) => h.outcome === 'verified')));
    } catch (err) {
      if (err.code === 'scout_research_interrupted') throw err;
      if (!(err instanceof BudgetRefusal)) throw err;
      report.unresolved.push({ stage: 'admission', reason: err.code });
      return finish('blocked', 'blocked', err.code);
    }
  }
  const replenished = ports.admitVerified ? Number(report.admission?.researchQualified || 0) > 0 : verified > 0;
  return finish(report.unresolved.length ? 'partial' : 'completed', replenished ? 'replenished' : 'zero_yield');
}

module.exports = { DEFAULTS, priceFor, runResearchCycle };
