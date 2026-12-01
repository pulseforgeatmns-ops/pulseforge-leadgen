'use strict';

/**
 * MAX-P0-005 Package D-B -- the composite verification source. For each required contract predicate it looks the predicate up in the
 * trusted catalog and dispatches to the adapter for that kind, then returns OBSERVATIONS only (binding echo, database observation time,
 * per-predicate outcome/level/evidence). It never decides completion: the store derives authority, level sufficiency and aggregation.
 *
 * Pure reads: the only capability used is `ctx.read` over the closed named reads. No database client, write, lock, dispatch, network
 * or model call exists in this module or its adapters (pinned by a structural test).
 */
const PV = require('../../../packages/max/objectiveOrchestration/ObjectiveVerdict');
const { VERIFIER_SCOPE_ROLE } = require('../../../packages/max/objectiveOrchestration/ObjectivePlan');
const catalog = require('./catalog');
const E = require('./evidence');
const { READS } = require('./reads');
const discovery = require('./discovery');
const researchDiscovery = require('./researchDiscovery');
const deliverable = require('./deliverable');
const internalMutation = require('./internalMutation');
const provider = require('./provider');

const PRODUCTION_ADAPTERS = Object.freeze({
  discovery_evidence: (predicateId, requirement, shared) => (researchDiscovery.PREDICATES.includes(predicateId)
    ? researchDiscovery.verify(predicateId, requirement, shared) : discovery.verify(predicateId, requirement, shared)),
  specialist_deliverable: deliverable.verify,
  internal_mutation: internalMutation.verify,
});
const TEST_ADAPTERS = Object.freeze({ ...PRODUCTION_ADAPTERS, provider_acceptance: provider.verifyAcceptance, inbound_effect: provider.verifyInbound });

/** `testOnly` builds a source that also knows the provider and inbound kinds. It is never reachable from the production registry. */
function createCompositeSource({ id, testOnly = false }) {
  const adapters = testOnly ? TEST_ADAPTERS : PRODUCTION_ADAPTERS;
  const predicates = Object.keys(testOnly ? { ...catalog.PRODUCTION, ...catalog.TEST_ONLY } : catalog.PRODUCTION);
  return Object.freeze({
    id, trusted: true, reads: READS,
    authority: Object.freeze({ kinds: Object.freeze(Object.keys(adapters)), predicates: Object.freeze(predicates) }),
    async verify(ctx) {
      const w = (await ctx.read('root_window', {}))[0];
      const dbNow = w && E.toIso(w.db_now);
      if (!w || !dbNow) throw new Error('verification window unreadable');
      const steps = (ctx.effectiveFamily || []).filter((s) => s.role !== VERIFIER_SCOPE_ROLE);
      const shared = { ctx, memo: {}, window: { startedAt: w.started_at, dbNow }, stepFor: (stepId) => steps.find((s) => s.stepId === stepId) || null };
      const predicateResults = [];
      for (const predicateId of ctx.requiredPredicates) {
        const requirement = catalog.resolve(predicateId, { testOnly });
        const adapter = requirement && Object.prototype.hasOwnProperty.call(adapters, requirement.kind) ? adapters[requirement.kind] : null;
        const obs = adapter ? await adapter(predicateId, requirement, shared) : E.unverifiable(requirement ? requirement.kind : 'discovery_evidence', 'predicate_not_in_catalog');
        predicateResults.push({ predicateId, ...obs });
      }
      return {
        observedAt: dbNow,
        binding: { tenantId: ctx.tenantId, objectiveId: ctx.objectiveId, rootTaskId: ctx.rootTaskId, taskId: ctx.taskId, sourceId: id,
          resultFingerprint: PV.resultFingerprint(ctx.task.resultRef, ctx.task.evidenceRefs), contractFingerprint: ctx.contractFingerprint, effectiveFingerprint: ctx.effectiveFingerprint },
        predicateResults,
      };
    },
  });
}

module.exports = { createCompositeSource };
