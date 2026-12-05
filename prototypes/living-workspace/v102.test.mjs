import test from 'node:test';
import assert from 'node:assert/strict';
import { fixtures } from './fixtures.mjs';
import { businessWorkflowNarrative } from './scoring.mjs';
import { createWorkspace } from './store.mjs';
import { planMaxTurn } from './max-sim.mjs';

const memoryStorage = () => { const data = new Map(); return { getItem: key => data.get(key) ?? null, setItem: (key, value) => data.set(key, value), removeItem: key => data.delete(key) }; };
const send = (store, type, fields = {}) => store.dispatch({ ...store.scope(), source: 'human', type, ...fields });

test('Focus context restores on reload but remains isolated across explicit tenant switches', () => {
  const storage = memoryStorage(), first = createWorkspace(fixtures, 'harbor', { storage });
  assert.equal(send(first, 'select_entity', { recordId: 'harbor-acquisition-1' }), true);
  assert.equal(first.getState().workspaceView, 'focus');
  const reloaded = createWorkspace(fixtures, 'harbor', { storage });
  assert.equal(reloaded.getState().selected, 'harbor-acquisition-1');
  assert.equal(reloaded.getState().workspaceView, 'focus');
  reloaded.switchTenant('cedar');
  assert.equal(reloaded.getState().selected, null);
  assert.equal(reloaded.getState().workspaceView, 'explore');
});

test('business workflow stages remain truthful for review, insufficient evidence, and interruption', () => {
  assert.equal(businessWorkflowNarrative().stage, 'Research needed');
  assert.equal(businessWorkflowNarrative({ proposal: { status: 'proposed' } }).stage, 'Waiting for your approval');
  const base = { status: 'approved', execution: { status: 'completed' }, verification: { status: 'verified', qualificationRequirementSatisfied: true } };
  assert.equal(businessWorkflowNarrative({ proposal: base }).stage, 'Ready for your review');
  assert.equal(businessWorkflowNarrative({ proposal: { ...base, verification: { status: 'verification_failed', qualificationRequirementSatisfied: false } } }).stage, 'More information needed');
  assert.match(businessWorkflowNarrative({ proposal: { ...base, execution: { status: 'interrupted' } } }).blocker, /no automatic retry/i);
});

test('Max reveals business evidence without replacing shared selection or changing layout', () => {
  const store = createWorkspace(fixtures); send(store, 'select_entity', { recordId: 'harbor-acquisition-1' });
  const before = store.getState(), plan = planMaxTurn('Show me the evidence', before, fixtures.harbor);
  assert.deepEqual(plan.steps, [{ type: 'set_workspace_view', mode: 'explore' }, { type: 'set_business_section', section: 'research' }]);
  assert.equal(store.dispatch({ ...store.scope(), source: 'max', type: 'batch', commands: plan.steps }), true);
  const after = store.getState();
  assert.equal(after.selected, 'harbor-acquisition-1'); assert.equal(after.workspaceView, 'explore');
  assert.deepEqual(after.panels, before.panels);
});
