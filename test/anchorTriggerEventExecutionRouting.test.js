'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  buildTriggerEventExecutionRouting,
  buildTriggerEventCycleReporting,
  OBJECTIVE_EXECUTION_STATUSES,
  FAILED_OBJECTIVE_STATUSES,
} = require('../services/anchorTriggerEventReporting');

const LEGACY_PROGRESS = { discovered: 93, websiteInvestigations: 20 };
const delegatedDiscovery = (payload = {}, status = 'completed') => ({
  delegated: true,
  kind: 'investigated',
  need: { needed: true, kind: 'investigate' },
  result: { status, errors: [], payload },
});
const scheduledPlan = { discoveryPlan: { serpScheduling: { serpBudget: 8, serpScheduled: 6, serpDeferred: 2 } } };

test('the objective execution taxonomy is the documented closed set', () => {
  assert.deepEqual(OBJECTIVE_EXECUTION_STATUSES, [
    'not_reached', 'delegation_refused', 'research_blocked', 'research_not_executed',
    'executed_no_qualifying_evidence', 'partially_fulfilled', 'completed',
  ]);
  assert.deepEqual(FAILED_OBJECTIVE_STATUSES, ['delegation_refused', 'research_blocked', 'research_not_executed']);
});

test('delegation refused (production moc_10_073d1afad7b9e8c6 shape) is a failure masked by legacy progress', () => {
  const discovery = { delegated: false, kind: 'unrelated', need: { kind: 'unrelated', needed: false } };
  const routing = buildTriggerEventExecutionRouting({
    requestedWorkflow: 'trigger_event_research',
    delegation: discovery,
    discovery,
    discoveryAttempted: true,
    triggerEvent: { admitted: 0 },
    legacyAdmission: LEGACY_PROGRESS,
  });
  assert.equal(routing.resolvedWorkflow, 'unrelated');
  assert.equal(routing.selectedExecutionPath, 'scout_delegation_refused');
  assert.equal(routing.objectiveExecutionStatus, 'delegation_refused');
  assert.equal(routing.objectiveExecutionFailed, true);
  assert.equal(routing.legacyEvidenceProgressWithoutObjective, true);
  assert.equal(routing.objectiveExecuted, false);
});

test('research blocked: discovery blocked, Scout result blocked, budget deferral, or allocation failure', () => {
  const cases = [
    { discovery: { kind: 'blocked', reason: 'anchor_trigger_research_budget_exhausted' }, reason: 'anchor_trigger_research_budget_exhausted' },
    {
      discovery: { ...delegatedDiscovery({}, 'blocked'), result: { status: 'blocked', errors: [{ code: 'provider_error', message: 'anchor_trigger_research_budget_exhausted' }] } },
      reason: 'anchor_trigger_research_budget_exhausted',
    },
    {
      discovery: delegatedDiscovery({ discoveryPlan: { serpScheduling: { serpBudget: 0, serpScheduled: 0, serpDeferred: 7 } } }),
      reason: 'trigger_workloads_deferred_by_cycle_budget',
    },
  ];
  for (const { discovery, reason } of cases) {
    const routing = buildTriggerEventExecutionRouting({
      requestedWorkflow: 'trigger_event_research', delegation: discovery, discovery, discoveryAttempted: true,
      triggerEvent: { admitted: 0 }, legacyAdmission: LEGACY_PROGRESS,
    });
    assert.equal(routing.objectiveExecutionStatus, 'research_blocked', reason);
    assert.equal(routing.providerCallsBlocked[0].reason, reason);
    assert.equal(routing.objectiveExecutionFailed, true);
    assert.equal(routing.legacyEvidenceProgressWithoutObjective, true);
  }
  const allocationFailed = buildTriggerEventExecutionRouting({
    delegation: delegatedDiscovery(scheduledPlan), discovery: delegatedDiscovery(scheduledPlan),
    providerUsage: { byOp: { trigger_event_serp_query: 6 } }, triggerEvent: { blocked: 'anchor_trigger_allocation_schema_missing' },
  });
  assert.equal(allocationFailed.objectiveExecutionStatus, 'research_blocked');
  assert.equal(allocationFailed.allocationFailure, 'anchor_trigger_allocation_schema_missing');
});

test('delegated without any trigger provider call (objective stripped) is research_not_executed, never success', () => {
  const discovery = delegatedDiscovery({ discoveryPlan: { workloads: [{ source: 'company_websites' }] } });
  const routing = buildTriggerEventExecutionRouting({
    requestedWorkflow: 'trigger_event_research', delegation: discovery, discovery, discoveryAttempted: true,
    providerUsage: { byOp: {} }, triggerEvent: { admitted: 0 }, legacyAdmission: LEGACY_PROGRESS,
  });
  assert.equal(routing.objectiveExecutionStatus, 'research_not_executed');
  assert.equal(routing.scheduledTriggerWorkloads, 0);
  assert.equal(routing.objectiveExecutionFailed, true);
  assert.equal(routing.legacyEvidenceProgressWithoutObjective, true);
});

test('provider calls are counted from the trigger budget ledger, never from Places checkpoints', () => {
  const discovery = delegatedDiscovery(scheduledPlan);
  const routing = buildTriggerEventExecutionRouting({
    requestedWorkflow: 'trigger_event_research', delegation: discovery, discovery,
    providerUsage: { byOp: { trigger_event_serp_query: 5, procurement_serp_query: 1, text_search: 9 } },
    triggerEvent: { admitted: 0, rejected: 4 },
    legacyAdmission: { discovered: 5 },
  });
  assert.equal(routing.providerCallsAttempted, 6);
  assert.equal(routing.scheduledTriggerWorkloads, 6);
  assert.equal(routing.objectiveExecutionStatus, 'executed_no_qualifying_evidence');
  assert.equal(routing.objectiveExecutionFailed, false);
  assert.equal(routing.legacyEvidenceProgressWithoutObjective, false);
  assert.equal(routing.objectiveExecuted, true);
});

test('partially fulfilled vs completed', () => {
  const discovery = delegatedDiscovery(scheduledPlan);
  const evidence = { sourceInvestigation: { status: 'retrieved' } };
  const partial = buildTriggerEventExecutionRouting({
    requestedWorkflow: 'trigger_event_research', delegation: discovery, discovery,
    providerUsage: { byOp: { trigger_event_serp_query: 6 } },
    triggerCandidates: [{ triggerEvidence: evidence }, { triggerEvidence: evidence }],
    triggerEvent: { admitted: 2, allocation: { qualifiedTotal: 2, complete: false } },
  });
  assert.equal(partial.objectiveExecutionStatus, 'partially_fulfilled');
  assert.equal(partial.sourceInvestigations, 2);
  assert.equal(partial.durableObjectiveFulfillment.admitted, 2);
  const done = buildTriggerEventExecutionRouting({
    requestedWorkflow: 'trigger_event_research', delegation: discovery, discovery,
    providerUsage: { byOp: { trigger_event_serp_query: 3 } },
    triggerEvent: { admitted: 3, allocation: { qualifiedTotal: 30, complete: true } },
  });
  assert.equal(done.objectiveExecutionStatus, 'completed');
  assert.equal(done.durableObjectiveFulfillment.complete, true);
});

test('not reached when no discovery was attempted', () => {
  const routing = buildTriggerEventExecutionRouting({ requestedWorkflow: 'trigger_event_research' });
  assert.equal(routing.objectiveExecutionStatus, 'not_reached');
  assert.equal(routing.objectiveExecutionFailed, false);
});

test('pending allocation is never reported as delivered; completion requires every counted organization delivered', () => {
  const discovery = delegatedDiscovery(scheduledPlan);
  // Projected batch is complete only because 2 pending rows would be promoted.
  const awaiting = {
    admitted: 0,
    allocation: { qualifiedTotal: 30, complete: true, deficits: {} },
    complete: true,
    fulfillment: { deliveredQualified: 28, pendingAllocation: 3, promotablePending: 2,
      projectedQualifiedTotal: 30, projectedComplete: true, deliveredComplete: false },
  };
  const routing = buildTriggerEventExecutionRouting({
    requestedWorkflow: 'trigger_event_research', delegation: discovery, discovery,
    providerUsage: { byOp: { trigger_event_serp_query: 4 } }, triggerEvent: awaiting,
  });
  assert.equal(routing.objectiveExecutionStatus, 'partially_fulfilled');
  assert.equal(routing.durableObjectiveFulfillment.complete, false);
  assert.equal(routing.durableObjectiveFulfillment.projectedComplete, true);
  assert.equal(routing.durableObjectiveFulfillment.awaitingPromotion, true);
  assert.equal(routing.durableObjectiveFulfillment.deliveredQualified, 28);
  assert.equal(routing.durableObjectiveFulfillment.pendingAllocation, 3);

  const cycle = buildTriggerEventCycleReporting({ triggerEvent: awaiting });
  assert.equal(cycle.deliveredQualifiedOrganizations, 28);
  assert.equal(cycle.pendingAllocation, 3);
  assert.equal(cycle.promotablePending, 2);
  assert.equal(cycle.projectedQualifiedTotal, 30);
  assert.equal(cycle.deliveredComplete, false);

  const delivered = { ...awaiting, fulfillment: { ...awaiting.fulfillment, deliveredQualified: 30, pendingAllocation: 1,
    promotablePending: 0, deliveredComplete: true } };
  const done = buildTriggerEventExecutionRouting({
    requestedWorkflow: 'trigger_event_research', delegation: discovery, discovery,
    providerUsage: { byOp: { trigger_event_serp_query: 4 } }, triggerEvent: delivered,
  });
  assert.equal(done.objectiveExecutionStatus, 'completed');
  assert.equal(done.durableObjectiveFulfillment.pendingAllocation, 1, 'non-promotable overflow stays pending, not delivered');
  assert.equal(buildTriggerEventCycleReporting({ triggerEvent: delivered }).deliveredQualifiedOrganizations, 30);
});
