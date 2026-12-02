import test from 'node:test';
import assert from 'node:assert/strict';
import { fixtures } from './fixtures.mjs';
import { createWorkspace } from './store.mjs';
import { createWorkflowCoordinator, nextWorkflowCommand, lifecycleLabel } from './workflow-coordinator.mjs';

const memoryStorage = () => { const values = new Map(), writes = []; return { values, writes, getItem: key => values.get(key) ?? null, setItem(key, value) { values.set(key, value); writes.push([key, value]); }, removeItem: key => values.delete(key) }; };
const send = (store, type, fields = {}, source = 'human') => store.dispatch({ ...store.scope(), source, type, ...fields });
function proposed(store) { send(store, 'select_entity', { recordId: 'harbor-objective-1' }); send(store, 'prepare_objective_action', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1' }, 'max'); return store.getState().objectiveWorkflows['harbor-objective-1'].proposal; }
const decide = (store, proposal, decision = 'approved') => send(store, 'decide_objective_proposal', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision, decision });
const immediate = fn => fn();

test('one durable approval automatically coordinates one bounded attempt through verification', () => {
  const storage = memoryStorage(), store = createWorkspace(fixtures, 'harbor', { storage }); createWorkflowCoordinator(store, fixtures, { schedule: immediate });
  const proposal = proposed(store); assert.equal(decide(store, proposal), true);
  const finished = store.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(finished.execution.attempts.length, 1); assert.equal(finished.execution.status, 'completed'); assert.equal(finished.verification.status, 'verified');
  assert.equal(finished.verification.objectiveOutcomeAchieved, false); assert.equal(lifecycleLabel(finished), 'Research completed — evidence verified');
  const workflowWrites = storage.writes.filter(([key]) => key.includes('.objectives.')).map(([, value]) => JSON.parse(value).objectives['harbor-objective-1'].proposal).filter(Boolean);
  const authorizationWrite = workflowWrites.find(item => item.authorizationStatus === 'approved' && item.execution.status === 'not_started');
  assert.ok(authorizationWrite, 'authorization is persisted before queueing');
  assert.equal(workflowWrites.at(-1).verification.status, 'verified');
});

test('coordinator is idempotent and rejected, stale, or expanded scope never executes', () => {
  const rejectedStore = createWorkspace(fixtures), rejected = proposed(rejectedStore); createWorkflowCoordinator(rejectedStore, fixtures, { schedule: immediate }); decide(rejectedStore, rejected, 'rejected');
  assert.equal(rejectedStore.getState().objectiveWorkflows['harbor-objective-1'].proposal.execution.attempts.length, 0);

  const store = createWorkspace(fixtures), proposal = proposed(store);
  assert.equal(send(store, 'configure_objective_diagnostic', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision, scenario: 'insufficient', pauseAt: null }), true);
  const revised = store.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(decide(store, proposal), false, 'stale approval cannot authorize the revised proposal');
  assert.equal(decide(store, revised), true); assert.equal(decide(store, revised), false, 'duplicate approval is rejected');
  assert.equal(send(store, 'queue_objective_action', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: revised.id, proposalRevision: revised.revision }, 'max'), true);
  assert.equal(send(store, 'start_objective_action', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: revised.id, proposalRevision: revised.revision, scenario: 'sufficient' }, 'max'), false, 'scope cannot change scenario');
  createWorkflowCoordinator(store, fixtures, { schedule: immediate });
  const finished = store.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(finished.execution.attempts.length, 1); assert.equal(finished.execution.result.scenario, 'insufficient'); assert.equal(finished.verification.status, 'verification_failed');
  assert.equal(nextWorkflowCommand(store.getState(), fixtures), null); assert.equal(finished.verification.qualificationRequirementSatisfied, false);
});

test('diagnostic pause survives reload as interrupted with no retry', () => {
  const storage = memoryStorage(), store = createWorkspace(fixtures, 'harbor', { storage }), proposal = proposed(store);
  send(store, 'configure_objective_diagnostic', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision, scenario: 'sufficient', pauseAt: 'running' });
  const revised = store.getState().objectiveWorkflows['harbor-objective-1'].proposal; createWorkflowCoordinator(store, fixtures, { schedule: immediate }); decide(store, revised);
  assert.equal(store.getState().objectiveWorkflows['harbor-objective-1'].proposal.execution.status, 'running');
  const reloaded = createWorkspace(fixtures, 'harbor', { storage }); createWorkflowCoordinator(reloaded, fixtures, { schedule: immediate });
  const interrupted = reloaded.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(interrupted.execution.status, 'interrupted'); assert.equal(interrupted.execution.attempts.length, 1); assert.equal(interrupted.verification.status, 'unverified');
  assert.equal(nextWorkflowCommand(reloaded.getState(), fixtures), null); assert.match(reloaded.getState().objectiveWorkflows['harbor-objective-1'].checkpoint, /not restarted/i);
});

test('execution failure stops orchestration without false success', () => {
  const store = createWorkspace(fixtures), proposal = proposed(store);
  send(store, 'configure_objective_diagnostic', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision, scenario: 'failure', pauseAt: null });
  const revised = store.getState().objectiveWorkflows['harbor-objective-1'].proposal; createWorkflowCoordinator(store, fixtures, { schedule: immediate }); decide(store, revised);
  const failed = store.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(failed.execution.status, 'failed'); assert.equal(failed.verification.status, 'unverified'); assert.equal(failed.verification.objectiveOutcomeAchieved, false);
  assert.equal(lifecycleLabel(failed), 'Execution failed — review required'); assert.equal(nextWorkflowCommand(store.getState(), fixtures), null);
});
