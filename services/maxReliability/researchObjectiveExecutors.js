'use strict';

/**
 * MAX-P0-006 -- the two plan steps of a research objective. Neither makes a provider call: discovery runs only through the governed
 * research-only grant (see researchObjectiveRunner), so the plan labels stay `deterministic_fixture` (the only approved plan provider) with
 * NO action class and NO budget. Progress is never read from these reports; the verifier re-reads the research ledger.
 */
const declared = (fn, meta) => Object.assign(fn, meta);

const observe = async (ctx) => ({
  resultRef: { researchObjective: true, provenance: 'research_ledger' },
  evidenceRefs: [`research_objective:${String(ctx.objectiveId || ctx.taskId).slice(0, 80)}`],
});
const recommend = async () => ({
  resultRef: { recommendations: [], basis: 'research_ledger', note: 'research-qualified only; no outreach authorization' },
  evidenceRefs: ['research_ledger:qualified'],
});

const researchExecutors = () => ({ scout: {
  observe: declared(observe, { provider: 'deterministic_fixture', actionClasses: [], budget: null }),
  recommend: declared(recommend, { provider: 'deterministic_fixture', actionClasses: [] }),
} });

module.exports = { researchExecutors };
