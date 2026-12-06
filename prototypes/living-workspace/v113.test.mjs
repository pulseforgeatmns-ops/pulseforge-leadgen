import test from 'node:test';
import assert from 'node:assert/strict';
import { createWorkspace } from './store.mjs';
import { fixtures } from './fixtures.mjs';
import { planMaxTurn, resolveMaxIntent } from './max-sim.mjs';

const send = (store, type, fields = {}, source = 'human') => store.dispatch({ ...store.scope(), source, type, ...fields });
const panel = (store, tool) => store.getState().panels.find(item => item.toolId === tool && item.recordId === 'harbor-acquisition-1');
const shown = (item, view) => item.presence?.mode !== 'views' || item.presence.views.includes(view);
const memory = () => { const values = new Map(); return { getItem: key => values.get(key) ?? null, setItem: (key, value) => values.set(key, value), removeItem: key => values.delete(key) }; };
function setup() {
  const store = createWorkspace(fixtures);
  send(store, 'select_entity', { recordId: 'harbor-acquisition-1' }); send(store, 'set_workspace_view', { mode: 'explore' });
  send(store, 'create_email_cell', { recordId: 'harbor-acquisition-1' }, 'max'); send(store, 'open_tool', { toolId: 'email', recordId: 'harbor-acquisition-1' });
  send(store, 'open_tool', { toolId: 'investigation', recordId: 'harbor-acquisition-1' });
  return store;
}
function run(store, utterance) {
  const before = store.getState(), plan = planMaxTurn(utterance, before, fixtures.harbor);
  const authorization = plan.explicitLayout ? store.authorizeMaxLayout(plan.steps) : undefined;
  const ok = plan.steps.length ? send(store, 'batch', { commands: plan.steps, authorization }, 'max') : true;
  return { plan, ok, reply: plan.report(store.getState(), ok).text };
}

test('Email defaults to Explore presence without coupling artifact persistence to visibility', () => {
  const store = setup(), email = panel(store, 'email');
  assert.deepEqual(email.presence, { mode: 'views', views: ['explore'] }); assert.equal(shown(email, 'focus'), false);
  send(store, 'resize_panel', { panelId: email.id, x: 511, y: 42, width: 443, height: 501 });
  const artifact = structuredClone(store.getState().workingCells[email.id]);
  send(store, 'set_workspace_view', { mode: 'focus' }); assert.equal(shown(panel(store, 'email'), 'focus'), false);
  send(store, 'set_workspace_view', { mode: 'explore' });
  assert.deepEqual([panel(store, 'email').x, panel(store, 'email').width], [511, 443]); assert.deepEqual(store.getState().workingCells[email.id], artifact);
});

test('multi-view and follow presence retain independent geometry', () => {
  const store = setup(), id = panel(store, 'email').id;
  send(store, 'resize_panel', { panelId: id, x: 500, y: 35, width: 452, height: 510 });
  send(store, 'set_panel_presence', { panelId: id, mode: 'views', views: ['explore', 'focus'] }); send(store, 'set_workspace_view', { mode: 'focus' });
  send(store, 'resize_panel', { panelId: id, x: 90, y: 75, width: 620, height: 430 });
  send(store, 'set_workspace_view', { mode: 'explore' }); assert.deepEqual([panel(store, 'email').x, panel(store, 'email').width], [500, 452]);
  send(store, 'set_workspace_view', { mode: 'focus' }); assert.deepEqual([panel(store, 'email').x, panel(store, 'email').width], [90, 620]);
  send(store, 'set_panel_presence', { panelId: id, mode: 'follow', views: [] });
  for (const view of ['explore', 'spatial', 'focus']) { send(store, 'set_workspace_view', { mode: view }); assert.equal(shown(panel(store, 'email'), view), true); }
});

test('normalized intent distinguishes artifact, geometry, arrangement and presence paraphrases', () => {
  const store = setup(), state = store.getState();
  for (const phrase of ['please lengthen the northgate email draft', 'please lengthen the email', 'make this email longer', 'add a little more detail to this email'])
    assert.deepEqual(resolveMaxIntent(phrase, state, fixtures.harbor).family, 'artifact_edit');
  for (const phrase of ['make the email bigger', 'give the email more room']) {
    const intent = resolveMaxIntent(phrase, state, fixtures.harbor); assert.equal(intent.family, 'workspace_manipulation'); assert.equal(intent.operation, 'resize_larger');
  }
  assert.equal(resolveMaxIntent('put the email beside the research', state, fixtures.harbor).operation, 'arrange_side_by_side');
  assert.equal(resolveMaxIntent('show this email in Focus too', state, fixtures.harbor).operation, 'add_to_view');
  assert.equal(resolveMaxIntent('leave this email in Explore', state, fixtures.harbor).operation, 'set_views');
  const open = resolveMaxIntent('open the Northgate email', state, fixtures.harbor); assert.equal(open.family, 'navigation'); assert.equal(open.operation, 'reveal');
});

test('directional geometry remains distinct from artifact length', () => {
  const store = setup(), state = store.getState();
  for (const [phrase, operation] of [['make the email wider', 'resize_wider'], ['make it narrower', 'resize_narrower'], ['make it taller', 'resize_taller'], ['make this panel shorter', 'resize_shorter']]) {
    const intent = resolveMaxIntent(phrase, state, fixtures.harbor);
    assert.equal(intent.family, 'workspace_manipulation'); assert.equal(intent.operation, operation);
  }
  assert.equal(resolveMaxIntent('make the email longer', state, fixtures.harbor).operation, 'increase_length');
});

test('explicitly named Northgate lengthening mutates the current draft exactly once', () => {
  for (const phrase of ['please lengthen the northgate email draft', 'please lengthen the email', 'make this email longer', 'add a little more detail to this email']) {
    const store = setup(), id = panel(store, 'email').id;
    send(store, 'edit_email_draft', { cellId: id, field: 'body', value: 'Operator-authored Northgate context.' });
    const before = structuredClone(store.getState().workingCells[id]), geometry = structuredClone(panel(store, 'email'));
    const result = run(store, phrase); const after = store.getState().workingCells[id];
    assert.equal(result.ok, true); assert.equal(after.revision, before.revision + 1); assert.equal(after.subject, before.subject); assert.equal(after.recipient, before.recipient);
    assert.match(after.body, /Operator-authored Northgate context/); assert.ok(after.body.length > before.body.length); assert.deepEqual(panel(store, 'email'), geometry);
  }
});

test('email transformations retain greeting, body and sign-off structure', () => {
  const store = setup(), id = panel(store, 'email').id;
  const original = structuredClone(store.getState().workingCells[id]);
  assert.equal(run(store, 'make the email longer').ok, true);
  const longer = structuredClone(store.getState().workingCells[id]);
  const paragraphs = longer.body.split(/\n\s*\n/);
  assert.equal(paragraphs[0], 'Hello Northgate Bakery team,');
  assert.equal(paragraphs.at(-1), 'Best,\nHarbor Works');
  assert.match(paragraphs.at(-2), /practical next step/i);
  assert.equal(longer.body.match(/Northgate Bakery team,/g)?.length, 1);
  assert.equal(longer.body.match(/Best,\nHarbor Works/g)?.length, 1);
  assert.equal(longer.revision, original.revision + 1);
  assert.equal(longer.subject, original.subject); assert.equal(longer.recipient, original.recipient);
  const geometry = structuredClone(panel(store, 'email'));
  assert.equal(run(store, 'make it warmer').ok, true);
  const warmer = store.getState().workingCells[id];
  assert.notEqual(warmer.body, longer.body); assert.match(warmer.body, /^Hi Northgate Bakery team,/);
  assert.match(warmer.body, /Best,\nHarbor Works$/); assert.equal(warmer.revision, longer.revision + 1);
  assert.deepEqual(panel(store, 'email'), geometry);
});

test('email transformations normalize a legacy signature followed by body content', () => {
  const store = setup(), id = panel(store, 'email').id;
  const malformed = `Hello Northgate Bakery team,\n\nOriginal operator paragraph.\n\nBest,\nHarbor Works\n\nPreviously generated detail.\n\nOperator-authored follow-up.`;
  send(store, 'edit_email_draft', { cellId: id, field: 'body', value: malformed });
  const before = store.getState().workingCells[id].revision;
  assert.equal(run(store, 'lengthen the northgate email').ok, true);
  let cell = store.getState().workingCells[id];
  assert.equal(cell.revision, before + 1);
  assert.match(cell.body, /Original operator paragraph/); assert.match(cell.body, /Previously generated detail/); assert.match(cell.body, /Operator-authored follow-up/);
  assert.match(cell.body, /practical next step/); assert.equal(cell.body.match(/Best,\nHarbor Works/g)?.length, 1);
  assert.match(cell.body, /Best,\nHarbor Works$/); assert.doesNotMatch(cell.body.split('Best,\nHarbor Works')[1], /\S/);
  const afterLengthen = cell.revision;
  assert.equal(run(store, 'make it warmer').ok, true);
  cell = store.getState().workingCells[id];
  assert.equal(cell.revision, afterLengthen + 1); assert.match(cell.body, /^Hi Northgate Bakery team,/);
  assert.equal(cell.body.match(/Best,\nHarbor Works/g)?.length, 1); assert.match(cell.body, /Best,\nHarbor Works$/);
});

test('every supported Max body transformation leaves one terminal signature', () => {
  for (const phrase of ['make the email longer', 'make the email shorter', 'make it warmer', 'make it more direct', 'make it more conversational']) {
    const store = setup(), id = panel(store, 'email').id;
    send(store, 'edit_email_draft', { cellId: id, field: 'body', value: `Hello Northgate Bakery team,\n\nCore message.\n\nBest,\nHarbor Works\n\nLegacy trailing detail.` });
    assert.equal(run(store, phrase).ok, true, phrase);
    const body = store.getState().workingCells[id].body;
    assert.match(body, /^(Hello|Hi) Northgate Bakery team,/, phrase);
    assert.equal(body.match(/Best,\nHarbor Works/g)?.length, 1, phrase);
    assert.match(body, /Best,\nHarbor Works$/, phrase);
    assert.doesNotMatch(body.split('Best,\nHarbor Works')[1], /\S/, phrase);
  }
});

test('active email target survives artifact, geometry and arrangement intent families', () => {
  const store = setup(), id = panel(store, 'email').id;
  const start = structuredClone(store.getState().workingCells[id]);
  run(store, 'please lengthen the northgate email');
  run(store, 'make it warmer');
  const afterEdits = structuredClone(store.getState().workingCells[id]);
  assert.equal(afterEdits.revision, start.revision + 2); assert.equal(store.getState().activeWorkingCellId, id);
  const beforeWide = structuredClone(panel(store, 'email'));
  run(store, 'make it wider');
  assert.ok(panel(store, 'email').width > beforeWide.width); assert.equal(panel(store, 'email').height, beforeWide.height);
  assert.deepEqual(store.getState().workingCells[id], afterEdits); assert.equal(store.getState().activeWorkingCellId, id);
  run(store, 'put it beside research');
  assert.equal(panel(store, 'email').dock, 'right'); assert.equal(panel(store, 'investigation').dock, 'left');
  assert.deepEqual(store.getState().workingCells[id], afterEdits); assert.equal(store.getState().activeWorkingCellId, id);
  run(store, 'make it warmer');
  assert.equal(store.getState().workingCells[id].revision, afterEdits.revision + 1);
});

test('artifact edits preserve geometry while cell resizing preserves content and revision', () => {
  const store = setup(), id = panel(store, 'email').id;
  send(store, 'edit_email_draft', { cellId: id, field: 'body', value: 'Operator sentence that must survive.' });
  const geometry = structuredClone(panel(store, 'email'));
  const edited = run(store, 'please lengthen the email'); assert.equal(edited.ok, true);
  assert.match(store.getState().workingCells[id].body, /Operator sentence that must survive/); assert.deepEqual(panel(store, 'email'), geometry);
  const artifact = structuredClone(store.getState().workingCells[id]); const beforeWidth = panel(store, 'email').width;
  const resized = run(store, 'make the email bigger'); assert.equal(resized.ok, true); assert.ok(panel(store, 'email').width > beforeWidth);
  assert.deepEqual(store.getState().workingCells[id], artifact);
});

test('Max arranges cells and changes presence without changing artifacts', () => {
  const store = setup(), id = panel(store, 'email').id, artifact = structuredClone(store.getState().workingCells[id]);
  assert.equal(run(store, 'put the email beside the research').ok, true);
  assert.equal(panel(store, 'email').dock, 'right'); assert.equal(panel(store, 'investigation').dock, 'left');
  assert.deepEqual(store.getState().workingCells[id], artifact);
  run(store, 'show this email in Focus too'); assert.deepEqual(panel(store, 'email').presence.views.sort(), ['explore', 'focus']);
  run(store, 'leave this email in Explore'); assert.deepEqual(panel(store, 'email').presence, { mode: 'views', views: ['explore'] });
  assert.deepEqual(store.getState().workingCells[id], artifact);
});

test('Layout Lock blocks Max geometry and presence but permits artifact edits', () => {
  const store = setup(), id = panel(store, 'email').id; send(store, 'lock_layout');
  const before = structuredClone(panel(store, 'email')); const blocked = run(store, 'make the email bigger');
  assert.match(blocked.reply, /layout is locked/i); assert.deepEqual(panel(store, 'email'), before);
  const presence = run(store, 'show this email in Focus too'); assert.match(presence.reply, /layout is locked/i); assert.deepEqual(panel(store, 'email').presence, before.presence);
  const revision = store.getState().workingCells[id].revision; assert.equal(run(store, 'please lengthen the email').ok, true);
  assert.equal(store.getState().workingCells[id].revision, revision + 1);
  for (const phrase of ['make it wider', 'make it taller', 'make this panel shorter']) {
    const geometry = structuredClone(panel(store, 'email')); const result = run(store, phrase);
    assert.match(result.reply, /layout is locked/i); assert.deepEqual(panel(store, 'email'), geometry);
  }
});

test('resolved unsupported email requests use artifact-aware language without state dumps', () => {
  const store = setup(), result = run(store, 'translate the email into French');
  assert.match(result.reply, /can see the Northgate Bakery email.*don't support that edit yet/i);
  assert.doesNotMatch(result.reply, /floating|panel counts?|docked top|\d+%/i);
});

test('presence and artifact survive reload while legacy layouts migrate to follow mode', () => {
  const storage = memory(); let store = createWorkspace(fixtures, 'harbor', { storage });
  send(store, 'select_entity', { recordId: 'harbor-acquisition-1' }); send(store, 'set_workspace_view', { mode: 'explore' });
  send(store, 'create_email_cell', { recordId: 'harbor-acquisition-1' }, 'max'); send(store, 'open_tool', { toolId: 'email', recordId: 'harbor-acquisition-1' });
  send(store, 'set_panel_presence', { panelId: 'email:harbor-acquisition-1', mode: 'views', views: ['explore', 'focus'] });
  const body = store.getState().workingCells['email:harbor-acquisition-1'].body;
  store = createWorkspace(fixtures, 'harbor', { storage });
  store.initialize([{ type: 'select_entity', recordId: 'harbor-acquisition-1' }, { type: 'open_tool', toolId: 'email', recordId: 'harbor-acquisition-1' }]);
  assert.deepEqual(panel(store, 'email').presence, { mode: 'views', views: ['explore', 'focus'] });
  assert.equal(store.getState().workingCells['email:harbor-acquisition-1'].body, body);

  const saved = JSON.parse(storage.getItem('pulseforge.fixture.workspace.v1.harbor'));
  delete saved.template.panels.find(item => item.toolId === 'email').presence;
  for (const entry of Object.values(saved.viewLayouts)) for (const slot of entry.template.panels.filter(item => item.toolId === 'email')) delete slot.presence;
  storage.setItem('pulseforge.fixture.workspace.v1.harbor', JSON.stringify(saved));
  store = createWorkspace(fixtures, 'harbor', { storage });
  store.initialize([{ type: 'select_entity', recordId: 'harbor-acquisition-1' }, { type: 'open_tool', toolId: 'email', recordId: 'harbor-acquisition-1' }]);
  assert.deepEqual(panel(store, 'email').presence, { mode: 'follow', views: [] });
});
