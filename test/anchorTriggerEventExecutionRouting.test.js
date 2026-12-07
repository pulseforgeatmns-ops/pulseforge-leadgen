'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { buildTriggerEventExecutionRouting } = require('../services/anchorTriggerEventReporting');

test('execution routing marks unrelated scout refusal as objective not executed', () => {
  const routing = buildTriggerEventExecutionRouting({
    requestedWorkflow: 'trigger_event_research',
    delegation: { delegated: false, kind: 'unrelated', need: { kind: 'unrelated', needed: false } },
    discovery: { kind: 'unrelated' },
    triggerEvent: { admitted: 0 },
    triggerEventResearch: { outstandingCount: 30 },
  });
  assert.equal(routing.requestedWorkflow, 'trigger_event_research');
  assert.equal(routing.resolvedWorkflow, 'unrelated');
  assert.equal(routing.selectedExecutionPath, 'scout_delegation_refused');
  assert.equal(routing.objectiveExecutionStatus, 'refused_unrelated');
  assert.equal(routing.objectiveExecuted, false);
});

test('execution routing marks delegated investigation with admissions as partial fulfillment', () => {
  const routing = buildTriggerEventExecutionRouting({
    requestedWorkflow: 'trigger_event_research',
    delegation: { delegated: true, kind: 'investigated' },
    discovery: { kind: 'investigated', delegated: true },
    triggerEvent: { admitted: 2, allocation: { qualifiedTotal: 2 } },
  });
  assert.equal(routing.objectiveExecutionStatus, 'partially_fulfilled');
  assert.equal(routing.objectiveExecuted, true);
  assert.equal(routing.durableObjectiveFulfillment.admitted, 2);
});