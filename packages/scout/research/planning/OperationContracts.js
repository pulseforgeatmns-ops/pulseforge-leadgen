'use strict';

/**
 * Operation contracts for every model-backed Scout research operation, and the
 * shared, mission-bound aggregate research budget they all draw from.
 *
 * Contracts state what an operation MAY do and cost; they authorize nothing.
 * `productionAuthorized` is false on every operation and is pinned by test: live
 * production model spending is not authorized. `createMissionResearchBudget` is a
 * pure in-process model of the budget discipline (one aggregate ceiling per mission
 * across ALL operations, per-operation per-cycle call caps, refusal unless the
 * operation is on an explicit authorized set that is EMPTY by default). It is not the
 * production research budget (`services/anchorTriggerEventResearchBudget`), which is
 * unchanged and still refuses model providers.
 */

const OPERATIONS = Object.freeze({
  scout_evidence_reader: Object.freeze({
    role: 'evidence_reader', modelClass: 'standard', maxCallsPerCycle: 24, maxOutputTokens: 3000, maxInputChars: 12000,
    outputContract: 'scout_evidence_reading_v1', productionAuthorized: false,
  }),
  // one objective-comprehension call plus up to three planning attempts (initial + two replans)
  scout_research_planner: Object.freeze({
    role: 'planner', modelClass: 'standard', maxCallsPerCycle: 4, maxOutputTokens: 4000, maxInputChars: 24000,
    outputContract: 'scout_research_plan_v1', productionAuthorized: false,
  }),
  scout_research_reflector: Object.freeze({
    role: 'reflector', modelClass: 'standard', maxCallsPerCycle: 1, maxOutputTokens: 3000, maxInputChars: 24000,
    outputContract: 'scout_reflection_v1', productionAuthorized: false,
  }),
  scout_research_investigator: Object.freeze({
    role: 'investigator', modelClass: 'standard', maxCallsPerCycle: 6, maxOutputTokens: 1500, maxInputChars: 12000,
    outputContract: 'scout_next_step_v1', productionAuthorized: false,
  }),
});

class BudgetRefusal extends Error {
  constructor(code) { super(code); this.name = 'BudgetRefusal'; this.code = code; }
}

/**
 * @param {object} o
 * @param {string} o.missionId        every reservation must name this mission
 * @param {number} o.ceilingUsd       ONE aggregate ceiling shared by all operations (no separate allowances)
 * @param {Set<string>} [o.authorizedOperations]  empty by default: every reservation is refused
 */
function createMissionResearchBudget({ missionId, ceilingUsd, authorizedOperations = new Set() } = {}) {
  if (!missionId || !(ceilingUsd > 0)) throw new Error('missionId and a positive ceilingUsd are required');
  const open = new Map();
  const callsThisCycle = new Map();
  const state = { settledUsd: 0, refusals: [], seq: 0 };
  const committed = () => state.settledUsd + [...open.values()].reduce((a, b) => a + b.usd, 0);
  const refuse = (code, operation) => { state.refusals.push({ code, operation }); throw new BudgetRefusal(code); };

  return {
    startCycle() { callsThisCycle.clear(); },
    async reserve(meta = {}) {
      const { operation, estimatedUsd } = meta;
      const spec = OPERATIONS[operation];
      if (!spec) return refuse('operation_unknown', operation);
      if (meta.missionId !== undefined && meta.missionId !== missionId) return refuse('mission_mismatch', operation);
      if (!authorizedOperations.has(operation)) return refuse('operation_not_authorized', operation);
      if (typeof estimatedUsd !== 'number' || !Number.isFinite(estimatedUsd) || estimatedUsd < 0) return refuse('unpriced_request', operation);
      if ((callsThisCycle.get(operation) || 0) >= spec.maxCallsPerCycle) return refuse('per_cycle_call_cap', operation);
      if (committed() + estimatedUsd > ceilingUsd) return refuse('mission_aggregate_ceiling', operation);
      state.seq += 1;
      const id = `res_${missionId}_${state.seq}`;
      open.set(id, { usd: estimatedUsd, operation });
      callsThisCycle.set(operation, (callsThisCycle.get(operation) || 0) + 1);
      return id;
    },
    async settle(id, outcome = {}) {
      const r = open.get(id);
      if (!r) return;
      open.delete(id);
      // A failed or uncertain call keeps its full reservation; a settled actual never lowers the bound below 0.
      state.settledUsd += outcome.status === 'ok' && Number.isFinite(outcome.estimatedUsd) ? outcome.estimatedUsd : r.usd;
    },
    snapshot() {
      const byOperation = {};
      for (const [op, n] of callsThisCycle) byOperation[op] = n;
      return { missionId, ceilingUsd, committedUsd: Math.round(committed() * 1e6) / 1e6, openReservations: open.size, callsThisCycle: byOperation, refusals: [...state.refusals] };
    },
  };
}

module.exports = { OPERATIONS, BudgetRefusal, createMissionResearchBudget };
