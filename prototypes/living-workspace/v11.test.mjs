import test from 'node:test';
import assert from 'node:assert/strict';
import { fixtures } from './fixtures.mjs';
import { createWorkspace } from './store.mjs';
import { planMaxTurn } from './max-sim.mjs';

const memory = () => { const data = new Map(); return { getItem: key => data.get(key) ?? null, setItem: (key, value) => data.set(key, value), removeItem: key => data.delete(key) }; };
const send = (store, type, fields = {}, source = 'human') => store.dispatch({ ...store.scope(), source, type, ...fields });

test('email working cell persists current shared draft, prevents duplicates, and remains tenant isolated', () => {
  const storage = memory(), store = createWorkspace(fixtures, 'harbor', { storage });
  send(store, 'select_entity', { recordId: 'harbor-acquisition-1' });
  assert.equal(send(store, 'create_email_cell', { recordId: 'harbor-acquisition-1' }, 'max'), true);
  assert.equal(send(store, 'create_email_cell', { recordId: 'harbor-acquisition-1' }, 'max'), true);
  assert.equal(Object.keys(store.getState().workingCells).length, 1);
  const id = 'email:harbor-acquisition-1';
  send(store, 'edit_email_draft', { cellId: id, field: 'body', value: 'Operator opening.\n\nKeep this important sentence.' });
  send(store, 'revise_email_draft', { cellId: id, transformation: 'shorter' }, 'max');
  assert.match(store.getState().workingCells[id].body, /Operator opening/);
  send(store, 'undo_email_revision', { cellId: id });
  assert.match(store.getState().workingCells[id].body, /Operator opening\.\n\nKeep this important sentence\./);
  const reloaded = createWorkspace(fixtures, 'harbor', { storage });
  assert.match(reloaded.getState().workingCells[id].body, /Operator opening\.\n\nKeep this important sentence\./);
  reloaded.switchTenant('cedar'); assert.deepEqual(reloaded.getState().workingCells, {});
  reloaded.switchTenant('harbor'); assert.equal(reloaded.getState().workingCells[id].tenantId, 'harbor');
});

test('Max creates and revises the one current email artifact through registered commands', () => {
  const store = createWorkspace(fixtures); send(store, 'select_entity', { recordId: 'harbor-acquisition-1' });
  let plan = planMaxTurn('Write an email to Northgate Bakery', store.getState(), fixtures.harbor);
  assert.equal(plan.kind, 'email-create'); assert.equal(plan.explicitLayout, true);
  for (const step of plan.steps) send(store, step.type, step, 'max');
  plan = planMaxTurn('Make this email shorter', store.getState(), fixtures.harbor);
  assert.deepEqual(plan.steps, [{ type: 'revise_email_draft', cellId: 'email:harbor-acquisition-1', transformation: 'shorter' }]);
});
