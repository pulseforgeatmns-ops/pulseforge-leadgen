'use strict';

/**
 * SPEC-SCOUT-P0-RESEARCH-PLANNER-001 R1: closed contracts for the research
 * planner, reflector and adaptive investigator.
 *
 * Same discipline as ../contracts.js: closed schemas, unknown field = reject,
 * bounded strings and lists, enums only. A model can fill these in; it cannot
 * express a provider, a budget, a flag, a persistence target or an approval,
 * because no field can carry one. Library only: not imported by production.
 */

const PLAN_VERSION = 'scout_research_plan_v1';
const REFLECTION_VERSION = 'scout_reflection_v1';
const NEXT_STEP_VERSION = 'scout_next_step_v1';

const CATEGORIES = Object.freeze(['opening_or_expansion', 'regulatory_or_compliance', 'construction_turnover_or_occupancy', 'hiring_shortage']);
const PROBABLE_CAUSES = Object.freeze(['query_wording_ineffective', 'source_type_unproductive', 'geography_thin', 'category_saturated', 'results_off_target', 'insufficient_data']);
// Retention is policy (memory/ResearchMemory.js), derived from the kind. The model cannot choose how long a note lives.
const MEMORY_KINDS = Object.freeze(['strategy_ineffective', 'source_type_productive', 'confusable_actor_pattern', 'vocabulary', 'validated_hypothesis']);
const PLAN_CHANGE_ACTIONS = Object.freeze(['raise_rank', 'lower_rank', 'retire_intent', 'add_exploration']);
const NEXT_STEP_ACTIONS = Object.freeze(['open_linked_page', 'search_for_event_date', 'search_for_location', 'search_for_operator']);

const LIMITS = Object.freeze({
  maxHypotheses: 6, maxIntents: 12, maxAbstentions: 12, maxString: 400, maxQuery: 160, maxId: 40, maxScopeId: 200,
  maxDiagnoses: 12, maxNotes: 8, maxChanges: 8, maxFacts: 6,
});

class PlanningContractError extends Error {
  constructor(code, detail) { super(`${code}: ${detail}`); this.name = 'PlanningContractError'; this.code = code; this.detail = detail; }
}
const fail = (code, detail) => { throw new PlanningContractError(code, detail); };

function obj(v, where) { if (!v || typeof v !== 'object' || Array.isArray(v)) fail('planning_bad_type', where); return v; }
function exactKeys(v, allowed, where) {
  obj(v, where);
  for (const k of Object.keys(v)) if (!allowed.includes(k)) fail('planning_unknown_field', `${where}.${k}`);
  for (const k of allowed) if (!(k in v)) fail('planning_missing_field', `${where}.${k}`);
}
function str(v, where, max = LIMITS.maxString) {
  if (typeof v !== 'string') fail('planning_bad_type', where);
  const t = v.trim();
  if (!t) fail('planning_empty_string', where);
  if (t.length > max) fail('planning_string_too_long', where);
  return t;
}
function oneOf(v, list, where) { if (!list.includes(v)) fail('planning_bad_enum', `${where}=${String(v).slice(0, 40)}`); return v; }
function arr(v, where, max) {
  if (!Array.isArray(v)) fail('planning_bad_type', where);
  if (v.length > max) fail('planning_list_too_long', where);
  return v;
}
function int(v, where, min, max) {
  if (!Number.isSafeInteger(v) || v < min || v > max) fail('planning_bad_integer', `${where}=${String(v).slice(0, 20)}`);
  return v;
}
function unit(v, where) {
  if (typeof v !== 'number' || !Number.isFinite(v) || v < 0 || v > 1) fail('planning_bad_number', where);
  return v;
}
const ids = (v, where, max = LIMITS.maxFacts) => arr(v, where, max).map((x, i) => str(x, `${where}[${i}]`, LIMITS.maxId));

function validatePlan(raw) {
  exactKeys(raw, ['version', 'objectiveRef', 'attempt', 'hypotheses', 'intents', 'abstentions'], 'plan');
  if (raw.version !== PLAN_VERSION) fail('planning_bad_version', String(raw.version).slice(0, 40));
  exactKeys(raw.objectiveRef, ['missionId', 'targetingHash'], 'plan.objectiveRef');
  const plan = {
    version: PLAN_VERSION,
    objectiveRef: { missionId: str(raw.objectiveRef.missionId, 'plan.objectiveRef.missionId', LIMITS.maxScopeId), targetingHash: str(raw.objectiveRef.targetingHash, 'plan.objectiveRef.targetingHash', 128) },
    attempt: int(raw.attempt, 'plan.attempt', 1, 10),
    hypotheses: arr(raw.hypotheses, 'plan.hypotheses', LIMITS.maxHypotheses).map((h, i) => {
      const w = `plan.hypotheses[${i}]`;
      exactKeys(h, ['id', 'statement', 'category', 'basisObservationIds', 'falsifier'], w);
      return { id: str(h.id, `${w}.id`, LIMITS.maxId), statement: str(h.statement, `${w}.statement`), category: oneOf(h.category, CATEGORIES, `${w}.category`),
        basisObservationIds: ids(h.basisObservationIds, `${w}.basisObservationIds`), falsifier: str(h.falsifier, `${w}.falsifier`) };
    }),
    intents: arr(raw.intents, 'plan.intents', LIMITS.maxIntents).map((it, i) => {
      const w = `plan.intents[${i}]`;
      exactKeys(it, ['id', 'category', 'city', 'queryText', 'rank', 'rationale', 'expectedSignal', 'hypothesisId'], w);
      return { id: str(it.id, `${w}.id`, LIMITS.maxId), category: oneOf(it.category, CATEGORIES, `${w}.category`), city: str(it.city, `${w}.city`, 80),
        queryText: str(it.queryText, `${w}.queryText`, LIMITS.maxQuery), rank: int(it.rank, `${w}.rank`, 1, 100),
        rationale: str(it.rationale, `${w}.rationale`), expectedSignal: str(it.expectedSignal, `${w}.expectedSignal`), hypothesisId: str(it.hypothesisId, `${w}.hypothesisId`, LIMITS.maxId) };
    }),
    abstentions: arr(raw.abstentions, 'plan.abstentions', LIMITS.maxAbstentions).map((a, i) => {
      const w = `plan.abstentions[${i}]`;
      exactKeys(a, ['category', 'city', 'reason'], w);
      return { category: oneOf(a.category, CATEGORIES, `${w}.category`), city: str(a.city, `${w}.city`, 80), reason: str(a.reason, `${w}.reason`) };
    }),
  };
  return plan;
}

function validateReflection(raw) {
  exactKeys(raw, ['version', 'cycleRef', 'diagnoses', 'proposedMemoryNotes', 'proposedPlanChanges'], 'reflection');
  if (raw.version !== REFLECTION_VERSION) fail('planning_bad_version', String(raw.version).slice(0, 40));
  exactKeys(raw.cycleRef, ['missionId', 'cycleId'], 'reflection.cycleRef');
  return {
    version: REFLECTION_VERSION,
    cycleRef: { missionId: str(raw.cycleRef.missionId, 'reflection.cycleRef.missionId', LIMITS.maxScopeId), cycleId: str(raw.cycleRef.cycleId, 'reflection.cycleRef.cycleId', LIMITS.maxScopeId) },
    diagnoses: arr(raw.diagnoses, 'reflection.diagnoses', LIMITS.maxDiagnoses).map((d, i) => {
      const w = `reflection.diagnoses[${i}]`;
      exactKeys(d, ['strategyKey', 'probableCause', 'citedFacts', 'confidence'], w);
      return { strategyKey: str(d.strategyKey, `${w}.strategyKey`, 160), probableCause: oneOf(d.probableCause, PROBABLE_CAUSES, `${w}.probableCause`),
        citedFacts: ids(d.citedFacts, `${w}.citedFacts`), confidence: unit(d.confidence, `${w}.confidence`) };
    }),
    proposedMemoryNotes: arr(raw.proposedMemoryNotes, 'reflection.proposedMemoryNotes', LIMITS.maxNotes).map((n, i) => {
      const w = `reflection.proposedMemoryNotes[${i}]`;
      exactKeys(n, ['kind', 'text', 'citedFacts'], w);
      return { kind: oneOf(n.kind, MEMORY_KINDS, `${w}.kind`), text: str(n.text, `${w}.text`), citedFacts: ids(n.citedFacts, `${w}.citedFacts`) };
    }),
    proposedPlanChanges: arr(raw.proposedPlanChanges, 'reflection.proposedPlanChanges', LIMITS.maxChanges).map((c, i) => {
      const w = `reflection.proposedPlanChanges[${i}]`;
      exactKeys(c, ['action', 'target', 'reason', 'citedFacts'], w);
      return { action: oneOf(c.action, PLAN_CHANGE_ACTIONS, `${w}.action`), target: str(c.target, `${w}.target`, 160), reason: str(c.reason, `${w}.reason`), citedFacts: ids(c.citedFacts, `${w}.citedFacts`) };
    }),
  };
}

function validateNextStep(raw) {
  exactKeys(raw, ['version', 'hitRef', 'action', 'target', 'derivedFromQuote', 'reason'], 'nextStep');
  if (raw.version !== NEXT_STEP_VERSION) fail('planning_bad_version', String(raw.version).slice(0, 40));
  exactKeys(raw.hitRef, ['sourceId'], 'nextStep.hitRef');
  return {
    version: NEXT_STEP_VERSION,
    hitRef: { sourceId: str(raw.hitRef.sourceId, 'nextStep.hitRef.sourceId', 200) },
    action: oneOf(raw.action, NEXT_STEP_ACTIONS, 'nextStep.action'),
    target: str(raw.target, 'nextStep.target', 300),
    derivedFromQuote: str(raw.derivedFromQuote, 'nextStep.derivedFromQuote', 600),
    reason: str(raw.reason, 'nextStep.reason'),
  };
}

module.exports = {
  PLAN_VERSION, REFLECTION_VERSION, NEXT_STEP_VERSION, CATEGORIES, PROBABLE_CAUSES, MEMORY_KINDS, PLAN_CHANGE_ACTIONS, NEXT_STEP_ACTIONS, LIMITS,
  PlanningContractError, validatePlan, validateReflection, validateNextStep,
};
