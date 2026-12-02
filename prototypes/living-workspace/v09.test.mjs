import test from 'node:test';
import assert from 'node:assert/strict';
import { fixtures } from './fixtures.mjs';
import { createWorkspace } from './store.mjs';
import { planMaxTurn } from './max-sim.mjs';

const storage = () => { const values = new Map(); return { getItem: key => values.get(key) ?? null, setItem: (key, value) => values.set(key, value), removeItem: key => values.delete(key) }; };
const send = (store, type, fields = {}, source = 'human') => store.dispatch({ ...store.scope(), source, type, ...fields });
const select = store => send(store, 'select_entity', { recordId: 'harbor-objective-1' });
function prepare(store) {
  select(store); assert.equal(send(store, 'prepare_objective_action', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1' }, 'max'), true);
  return store.getState().objectiveWorkflows['harbor-objective-1'].proposal;
}
function decide(store, proposal, decision = 'approved') {
  return send(store, 'decide_objective_proposal', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision, decision });
}
const action = (store, type, proposal, extra = {}, source = 'human') => send(store, type, { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision, ...extra }, source);

test('approved action moves through queue, running, completed and verified without completing the objective', () => {
  const store = createWorkspace(fixtures), proposal = prepare(store); decide(store, proposal);
  assert.equal(action(store, 'queue_objective_action', proposal), true);
  assert.equal(action(store, 'start_objective_action', proposal, { scenario: 'sufficient' }), true);
  let current = store.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(current.execution.status, 'running'); assert.equal(current.execution.attempts.length, 1);
  const attempt = current.execution.attempts[0];
  assert.equal(action(store, 'complete_objective_action', proposal, { attemptId: attempt.id }), true);
  current = store.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(current.execution.status, 'completed'); assert.equal(current.verification.status, 'unverified');
  assert.equal(action(store, 'evaluate_objective_result', proposal), true);
  current = store.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(current.verification.status, 'verified'); assert.equal(current.verification.evidenceRetrieved, true);
  assert.equal(current.verification.evidenceVerified, true); assert.equal(current.verification.qualificationRequirementSatisfied, true);
  assert.equal(current.verification.objectiveOutcomeAchieved, false);
  assert.equal(current.execution.result.evidence.every(item => item.verification === 'verified'), true);
});

test('rejection blocks execution and an approved action cannot execute twice', () => {
  const rejectedStore = createWorkspace(fixtures), rejected = prepare(rejectedStore); decide(rejectedStore, rejected, 'rejected');
  assert.equal(action(rejectedStore, 'queue_objective_action', rejected), false);
  const store = createWorkspace(fixtures), proposal = prepare(store); decide(store, proposal);
  action(store, 'queue_objective_action', proposal); action(store, 'start_objective_action', proposal, { scenario: 'sufficient' });
  const attempt = store.getState().objectiveWorkflows['harbor-objective-1'].proposal.execution.attempts[0];
  action(store, 'complete_objective_action', proposal, { attemptId: attempt.id });
  assert.equal(action(store, 'start_objective_action', proposal, { scenario: 'sufficient' }), false);
  assert.equal(action(store, 'complete_objective_action', proposal, { attemptId: attempt.id }), false);
  assert.equal(store.getState().objectiveWorkflows['harbor-objective-1'].proposal.execution.attempts.length, 1);
});

test('insufficient evidence fails verification while specialist failure remains unverified', () => {
  const insufficient = createWorkspace(fixtures); let proposal = prepare(insufficient);
  send(insufficient, 'configure_objective_diagnostic', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision, scenario: 'insufficient', pauseAt: null });
  proposal = insufficient.getState().objectiveWorkflows['harbor-objective-1'].proposal; decide(insufficient, proposal); action(insufficient, 'queue_objective_action', proposal);
  action(insufficient, 'start_objective_action', proposal, { scenario: 'insufficient' });
  let attempt = insufficient.getState().objectiveWorkflows['harbor-objective-1'].proposal.execution.attempts[0];
  action(insufficient, 'complete_objective_action', proposal, { attemptId: attempt.id }); action(insufficient, 'evaluate_objective_result', proposal);
  let current = insufficient.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(current.verification.status, 'verification_failed'); assert.equal(current.verification.evidenceRetrieved, true);
  assert.equal(current.verification.evidenceVerified, false); assert.equal(current.verification.qualificationRequirementSatisfied, false);

  const failed = createWorkspace(fixtures); let failedProposal = prepare(failed);
  send(failed, 'configure_objective_diagnostic', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: failedProposal.id, proposalRevision: failedProposal.revision, scenario: 'failure', pauseAt: null });
  failedProposal = failed.getState().objectiveWorkflows['harbor-objective-1'].proposal; decide(failed, failedProposal); action(failed, 'queue_objective_action', failedProposal);
  action(failed, 'start_objective_action', failedProposal, { scenario: 'failure' });
  attempt = failed.getState().objectiveWorkflows['harbor-objective-1'].proposal.execution.attempts[0]; action(failed, 'complete_objective_action', failedProposal, { attemptId: attempt.id });
  current = failed.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(current.execution.status, 'failed'); assert.equal(current.verification.status, 'unverified');
  assert.equal(action(failed, 'evaluate_objective_result', failedProposal), false);
});

test('reload marks running work interrupted without restarting or duplicating the attempt', () => {
  const memory = storage(), store = createWorkspace(fixtures, 'harbor', { storage: memory }), proposal = prepare(store); decide(store, proposal);
  action(store, 'queue_objective_action', proposal); action(store, 'start_objective_action', proposal, { scenario: 'sufficient' });
  const reloaded = createWorkspace(fixtures, 'harbor', { storage: memory });
  const restored = reloaded.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(restored.execution.status, 'interrupted'); assert.equal(restored.execution.attempts.length, 1); assert.equal(restored.execution.attempts[0].status, 'interrupted');
  select(reloaded); assert.equal(action(reloaded, 'start_objective_action', restored, { scenario: 'sufficient' }), false);
  assert.equal(reloaded.getState().objectiveWorkflows['harbor-objective-1'].proposal.verification.status, 'unverified');
  reloaded.switchTenant('cedar'); assert.equal(reloaded.getState().objectiveWorkflows['cedar-objective-1'].proposal, null);
});

test('Max explains and advances only the registered current lifecycle transition', () => {
  const store = createWorkspace(fixtures), proposal = prepare(store); decide(store, proposal);
  let plan = planMaxTurn('What does approval authorize?', store.getState(), fixtures.harbor);
  assert.match(plan.report(store.getState(), true).text, /one fixture-backed attempt/i);
  plan = planMaxTurn('Queue the approved action', store.getState(), fixtures.harbor); assert.equal(plan.steps[0].type, 'queue_objective_action');
  assert.equal(send(store, 'batch', { commands: plan.steps }, 'max'), true);
  assert.equal(store.getState().objectiveWorkflows['harbor-objective-1'].proposal.execution.status, 'queued');
});
