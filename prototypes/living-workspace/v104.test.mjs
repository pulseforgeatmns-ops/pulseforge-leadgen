import test from 'node:test';
import assert from 'node:assert/strict';
import { fixtures } from './fixtures.mjs';
import { createWorkspace } from './store.mjs';
import { planMaxTurn } from './max-sim.mjs';
import { workspaceGeometry } from './layout.mjs';

const send = (store, type, fields = {}) => store.dispatch({ ...store.scope(), source: 'human', type, ...fields });

test('Focus, Explore, and Spatial share selection without mutating saved composition', () => {
  const store = createWorkspace(fixtures); send(store, 'select_entity', { recordId: 'harbor-acquisition-1' });
  send(store, 'open_tool', { toolId: 'domain', recordId: 'harbor-acquisition-1' }); send(store, 'dock_panel', { panelId: 'domain:harbor-acquisition-1', dock: 'left' });
  const composition = store.getState().panels;
  for (const mode of ['focus', 'explore', 'spatial']) { assert.equal(send(store, 'set_workspace_view', { mode }), true); assert.equal(store.getState().selected, 'harbor-acquisition-1'); assert.deepEqual(store.getState().panels, composition); }
  assert.equal(send(store, 'set_workspace_view', { mode: 'dashboard' }), false);
  const hidden = workspaceGeometry({ ...store.getState(), fieldMode: 'hidden' }, 900, 600); assert.equal(hidden.field.height, 0); assert.equal(hidden.work.height, 600);
});

test('standard views leave a named custom layout and Layout Lock untouched', () => {
  const store = createWorkspace(fixtures); send(store, 'select_entity', { recordId: 'harbor-acquisition-1' });
  send(store, 'open_tool', { toolId: 'domain', recordId: 'harbor-acquisition-1' });
  send(store, 'set_field_dock', { dock: 'left', ratio: .37 });
  send(store, 'save_layout', { name: 'Operator layout' });
  send(store, 'lock_layout');
  const saved = store.getState().savedLayouts['Operator layout'];
  for (const mode of ['focus', 'spatial', 'explore']) send(store, 'set_workspace_view', { mode });
  assert.deepEqual(store.getState().savedLayouts['Operator layout'], saved);
  assert.equal(store.getState().layoutLocked, true);
  assert.equal(send(store, 'batch', { commands: [{ type: 'set_workspace_view', mode: 'custom' }, { type: 'load_layout', name: 'Operator layout' }] }), false, 'locked compositions reject ordinary layout restore');
  send(store, 'unlock_layout', { revision: store.getState().compositionRevision, confirm: true });
  assert.equal(send(store, 'batch', { commands: [{ type: 'set_workspace_view', mode: 'custom' }, { type: 'load_layout', name: 'Operator layout' }] }), true);
  assert.equal(store.getState().workspaceView, 'custom'); assert.equal(store.getState().fieldDock, 'left'); assert.equal(store.getState().fieldRatio, .37);
});

test('business dossier sections are bounded presentation state', () => {
  const store = createWorkspace(fixtures); send(store, 'select_entity', { recordId: 'harbor-acquisition-1' });
  for (const section of ['overview', 'contacts', 'activity', 'research']) { assert.equal(send(store, 'set_business_section', { section }), true); assert.equal(store.getState().businessSection, section); }
  assert.equal(send(store, 'set_business_section', { section: 'scoring' }), false);
});

test('Max routes business questions to the matching shared view and section', () => {
  const store = createWorkspace(fixtures); send(store, 'select_entity', { recordId: 'harbor-acquisition-1' });
  const cases = [
    ['Show me what matters', 'focus', 'overview'], ['Show me the contacts', 'explore', 'contacts'], ['What happened with this business?', 'explore', 'activity'], ['Show me the evidence', 'explore', 'research'], ['What should we do next?', 'focus', 'overview'],
  ];
  for (const [question, mode, section] of cases) { const plan = planMaxTurn(question, store.getState(), fixtures.harbor); assert.deepEqual(plan.steps, [{ type: 'set_workspace_view', mode }, { type: 'set_business_section', section }]); }
});
