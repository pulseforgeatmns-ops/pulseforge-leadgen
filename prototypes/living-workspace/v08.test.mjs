import test from 'node:test';
import assert from 'node:assert/strict';
import { fixtures } from './fixtures.mjs';
import { createWorkspace } from './store.mjs';
import { planMaxTurn } from './max-sim.mjs';

const memoryStorage = () => { const data = new Map(); return { getItem: key => data.get(key) ?? null, setItem: (key, value) => data.set(key, value), removeItem: key => data.delete(key) }; };
const send = (store, type, fields = {}, source = 'human') => store.dispatch({ type, source, ...fields, ...store.scope() });
const selectObjective = store => send(store, 'select_entity', { recordId: 'harbor-objective-1' });

test('objectives are stable records and selection preserves a locked composition', () => {
  const store = createWorkspace(fixtures);
  const objective = fixtures.harbor.records.find(r => r.id === 'harbor-objective-1');
  assert.equal(objective.kind, 'objective'); assert.equal(objective.tenant, 'harbor');
  send(store, 'open_tool', { toolId: 'domain', recordId: objective.id });
  send(store, 'open_tool', { toolId: 'investigation', recordId: objective.id });
  send(store, 'pin_panel', { panelId: `investigation:${objective.id}`, pinned: true });
  send(store, 'lock_layout');
  const panels = store.getState().panels;
  selectObjective(store);
  assert.equal(store.getState().selected, objective.id);
  assert.deepEqual(store.getState().panels, panels);
  assert.equal(store.getState().panels.find(p => p.toolId === 'investigation').follow, false);
});

test('Max prepares a reviewable proposal without execution and approval is revision-bound', () => {
  const store = createWorkspace(fixtures); selectObjective(store);
  const plan = planMaxTurn('Prepare the next action', store.getState(), fixtures.harbor);
  assert.equal(plan.kind, 'objective-prepare');
  assert.equal(send(store, 'batch', { commands: plan.steps }, 'max'), true);
  const proposal = store.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(proposal.status, 'proposed'); assert.equal(proposal.execution.status, 'not_started'); assert.equal(proposal.verification.status, 'unverified');
  assert.equal(send(store, 'decide_objective_proposal', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision, decision: 'approved' }, 'max'), false);
  assert.equal(store.getState().objectiveWorkflows['harbor-objective-1'].proposal.status, 'proposed');
  assert.equal(send(store, 'decide_objective_proposal', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision - 1, decision: 'approved' }), false);
  assert.equal(store.getLastResult().reason, 'stale_proposal');
  assert.equal(send(store, 'decide_objective_proposal', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision, decision: 'approved' }), true);
  const approved = store.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  assert.equal(approved.status, 'approved'); assert.equal(approved.execution.status, 'not_started');
  assert.match(store.getState().objectiveWorkflows['harbor-objective-1'].checkpoint, /not started/i);
});

test('rejection, persistence, tenant isolation and cross-tenant scopes remain explicit', () => {
  const storage = memoryStorage();
  const store = createWorkspace(fixtures, 'harbor', { storage }); selectObjective(store);
  send(store, 'prepare_objective_action', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1' }, 'max');
  const proposal = store.getState().objectiveWorkflows['harbor-objective-1'].proposal;
  send(store, 'decide_objective_proposal', { recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision, decision: 'rejected' });
  const oldScope = store.scope(); store.switchTenant('cedar');
  assert.equal(store.getState().lastObjectiveId, null);
  assert.equal(store.getState().objectiveWorkflows['cedar-objective-1'].proposal, null);
  assert.equal(store.dispatch({ ...oldScope, source: 'human', type: 'decide_objective_proposal', recordId: 'harbor-objective-1', objectiveId: 'harbor-objective-1', proposalId: proposal.id, proposalRevision: proposal.revision, decision: 'approved' }), false);
  assert.equal(store.getLastResult().reason, 'stale_scope');
  const reloaded = createWorkspace(fixtures, 'harbor', { storage });
  assert.equal(reloaded.getState().lastObjectiveId, 'harbor-objective-1');
  assert.equal(reloaded.getState().objectiveWorkflows['harbor-objective-1'].proposal.status, 'rejected');
});

test('objective Max answers are fixture-grounded and related navigation is reversible', () => {
  const store = createWorkspace(fixtures); selectObjective(store);
  assert.match(planMaxTurn("What's blocking this objective?", store.getState(), fixtures.harbor).report(store.getState(), true).text, /decision-maker/i);
  assert.match(planMaxTurn('Show me the evidence', store.getState(), fixtures.harbor).report(store.getState(), true).text, /Investigation/i);
  const plan = planMaxTurn('Open the related prospect', store.getState(), fixtures.harbor);
  send(store, 'batch', { commands: plan.steps }, 'max');
  assert.equal(store.getState().selected, 'harbor-acquisition-1');
  send(store, 'navigate_back');
  assert.equal(store.getState().selected, 'harbor-objective-1');
});
