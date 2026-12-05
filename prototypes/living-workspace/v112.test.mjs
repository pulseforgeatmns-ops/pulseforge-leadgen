import test from 'node:test';
import assert from 'node:assert/strict';
import { createWorkspace } from './store.mjs';
import { fixtures } from './fixtures.mjs';
import { planMaxTurn } from './max-sim.mjs';

const send = (store, type, fields = {}, source = 'human') => store.dispatch({ ...store.scope(), source, type, ...fields });
const memory = () => {
  const values = new Map();
  return { getItem: key => values.get(key) ?? null, setItem: (key, value) => values.set(key, value), removeItem: key => values.delete(key) };
};
function openNorthgate(store) {
  send(store, 'select_entity', { recordId: 'harbor-acquisition-1' });
  send(store, 'open_tool', { toolId: 'domain', recordId: 'harbor-acquisition-1' });
  send(store, 'dock_panel', { panelId: 'domain:harbor-acquisition-1', dock: 'left' });
  send(store, 'open_tool', { toolId: 'investigation', recordId: 'harbor-acquisition-1' });
  send(store, 'dock_panel', { panelId: 'investigation:harbor-acquisition-1', dock: 'right' });
  send(store, 'set_workspace_view', { mode: 'focus' });
}

test('nonstandard freeform geometry is authoritative and isolated per standard view', () => {
  const store = createWorkspace(fixtures); openNorthgate(store);
  const id = 'domain:harbor-acquisition-1';
  send(store, 'resize_panel', { panelId: id, x: 173, y: 67, width: 617, height: 493 });
  assert.deepEqual(Object.fromEntries(['x', 'y', 'width', 'height'].map(key => [key, store.getState().panels.find(p => p.id === id)[key]])), { x: 173, y: 67, width: 617, height: 493 });
  assert.equal(store.getState().viewLayouts.focus.customized, true);
  send(store, 'set_workspace_view', { mode: 'explore' });
  send(store, 'resize_panel', { panelId: id, x: 28, y: 31, width: 503, height: 421 });
  send(store, 'set_workspace_view', { mode: 'focus' });
  const focus = store.getState().panels.find(p => p.id === id);
  assert.deepEqual([focus.x, focus.y, focus.width, focus.height], [173, 67, 617, 493]);
  send(store, 'set_workspace_view', { mode: 'explore' });
  const explore = store.getState().panels.find(p => p.id === id);
  assert.deepEqual([explore.x, explore.y, explore.width, explore.height], [28, 31, 503, 421]);
});

test('view geometry persists across reload and explicit reset does not alter named layouts', () => {
  const storage = memory(); let store = createWorkspace(fixtures, 'harbor', { storage }); openNorthgate(store);
  const id = 'domain:harbor-acquisition-1';
  send(store, 'resize_panel', { panelId: id, x: 111, y: 44, width: 631, height: 477 });
  send(store, 'save_layout', { name: 'Reusable review' });
  const named = structuredClone(store.getState().savedLayouts['Reusable review']);
  store = createWorkspace(fixtures, 'harbor', { storage });
  store.initialize([{ type: 'select_entity', recordId: 'harbor-acquisition-1' }, { type: 'open_tool', toolId: 'domain', recordId: 'harbor-acquisition-1' }, { type: 'set_workspace_view', mode: 'focus' }]);
  const restored = store.getState().panels.find(p => p.id === id);
  assert.deepEqual([restored.x, restored.y, restored.width, restored.height], [111, 44, 631, 477]);
  assert.equal(send(store, 'reset_standard_view', { view: 'focus' }), true);
  assert.equal(store.getState().viewLayouts.focus.customized, false);
  assert.deepEqual(store.getState().savedLayouts['Reusable review'], named);
});

test('Layout Lock freezes current geometry and unlocking preserves it', () => {
  const store = createWorkspace(fixtures); openNorthgate(store); const id = 'domain:harbor-acquisition-1';
  send(store, 'resize_panel', { panelId: id, x: 90, y: 50, width: 623, height: 460 });
  const before = structuredClone(store.getState().panels.find(p => p.id === id));
  send(store, 'lock_layout');
  assert.equal(send(store, 'move_panel', { panelId: id, x: 5, y: 5 }), false);
  send(store, 'set_workspace_view', { mode: 'explore' });
  assert.deepEqual(store.getState().panels.find(p => p.id === id), before);
  send(store, 'unlock_layout', { revision: store.getState().compositionRevision, confirm: true });
  assert.deepEqual(store.getState().panels.find(p => p.id === id), before);
});

test('explicit expand restores without destroying the operator geometry', () => {
  const store = createWorkspace(fixtures); openNorthgate(store); const id = 'domain:harbor-acquisition-1';
  send(store, 'resize_panel', { panelId: id, x: 75, y: 40, width: 607, height: 450 });
  const before = structuredClone(store.getState().panels.find(p => p.id === id));
  send(store, 'maximize_panel', { panelId: id }); assert.equal(store.getState().panels.find(p => p.id === id).maximized, true);
  send(store, 'maximize_panel', { panelId: id });
  const after = store.getState().panels.find(p => p.id === id);
  assert.deepEqual([after.x, after.y, after.width, after.height, after.maximized], [before.x, before.y, before.width, before.height, false]);
});

test('Working Cell reveal and artifact-aware Max preserve the operator arrangement', () => {
  const store = createWorkspace(fixtures); openNorthgate(store); send(store, 'set_workspace_view', { mode: 'explore' });
  const investigationId = 'investigation:harbor-acquisition-1';
  send(store, 'resize_panel', { panelId: investigationId, x: 521, y: 33, width: 447, height: 516 });
  const arranged = structuredClone(store.getState().panels.find(p => p.id === investigationId));
  send(store, 'create_email_cell', { recordId: 'harbor-acquisition-1' }, 'max');
  send(store, 'open_tool', { toolId: 'email', recordId: 'harbor-acquisition-1' });
  assert.deepEqual(store.getState().panels.find(p => p.id === investigationId), arranged);
  send(store, 'edit_email_draft', { cellId: 'email:harbor-acquisition-1', field: 'body', value: 'Current operator draft.' });
  send(store, 'set_active_working_cell', { cellId: 'email:harbor-acquisition-1' });
  const before = store.getState().panels.map(({ id, dock, x, y, width, height }) => ({ id, dock, x, y, width, height }));
  const plan = planMaxTurn('Make the email longer please', store.getState(), fixtures.harbor);
  for (const step of plan.steps) send(store, step.type, step, 'max');
  assert.deepEqual(store.getState().panels.map(({ id, dock, x, y, width, height }) => ({ id, dock, x, y, width, height })), before);
  assert.match(store.getState().workingCells['email:harbor-acquisition-1'].body, /Current operator draft/);
});
