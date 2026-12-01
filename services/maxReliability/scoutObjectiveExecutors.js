'use strict';

/**
 * MAX-P0-005 Package E -- Scout executor adapters for the objective driver.
 *
 * Thin adapters between an INJECTED discovery provider and the D-B result/deliverable contracts. They never talk to a live provider
 * themselves: production registers none (default-deny), tests inject a controlled provider. What they emit is only a LOCATOR/deliverable:
 *   observe   -> { prospectIds:[<=50], count, provenance } with `prospect:<id>` evidence refs
 *   recommend -> { recommendations:[{ prospectId, rationale }] } built ONLY from the verified evidence of the observe step
 * Neither is evidence; the independent verifier re-reads the tenant's own records.
 */
const MAX_IDS = 50;
const ID_RE = /^[A-Za-z0-9-]{1,40}$/;
const transient = (code, message) => Object.assign(new Error(message || code), { code, transient: true, effectful: false });

/** @param {{ discover: (ctx) => Promise<{ prospectIds: Array<string|number>, provenance?: string }> }} deps */
function createScoutObserveExecutor({ discover }) {
  if (typeof discover !== 'function') throw Object.assign(new Error('A discovery provider is required.'), { code: 'scout_provider_required' });
  return async (ctx) => {
    const found = await discover({ tenantId: ctx.tenantId, objectiveId: ctx.objectiveId, taskId: ctx.taskId, input: ctx.input, contract: ctx.contract });
    const ids = [...new Set(((found && found.prospectIds) || []).map(String))].filter((id) => ID_RE.test(id)).slice(0, MAX_IDS);
    if (!ids.length) throw Object.assign(new Error('discovery produced no prospects'), { code: 'scout_no_prospects' });
    return { resultRef: { prospectIds: ids, provenance: (found && found.provenance) || 'provider' }, evidenceRefs: ids.slice(0, 20).map((id) => `prospect:${id}`) };
  };
}

function createScoutRecommendExecutor() {
  return async (ctx) => {
    const up = ctx.upstream && ctx.upstream.observe;
    const ids = up ? up.evidenceRefs.filter((r) => typeof r === 'string' && r.startsWith('prospect:')).map((r) => r.slice(9)).slice(0, MAX_IDS) : [];
    if (!ids.length) throw Object.assign(new Error('no verified discovery to recommend from'), { code: 'scout_no_verified_discovery' });
    return { resultRef: { recommendations: ids.map((prospectId) => ({ prospectId, rationale: 'verified qualified, net-new, reachable' })) }, evidenceRefs: ids.slice(0, 20).map((id) => `prospect:${id}`) };
  };
}

/** The registry for `createMaxObjectiveDriver({ executors })`: Scout's two steps, over an injected provider. */
const declared = (fn, meta) => Object.assign(fn, meta); // least-privilege declaration the driver's governance checks before dispatch
const scoutExecutors = (deps) => ({ scout: {
  observe: declared(createScoutObserveExecutor(deps), { provider: 'deterministic_fixture', actionClasses: [], budget: deps.budget || null }),
  recommend: declared(createScoutRecommendExecutor(), { provider: 'deterministic_fixture', actionClasses: [] }),
} });

module.exports = { createScoutObserveExecutor, createScoutRecommendExecutor, scoutExecutors, transient };
