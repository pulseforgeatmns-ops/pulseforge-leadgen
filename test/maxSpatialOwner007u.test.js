'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createMaxReasoningRuntime } = require('../packages/max');
const { hermeticWorkspaceOptions } = require('../packages/max/workspace/tests/workspaceTestHarness');
const { hydrateLivingWorkspaceMaxContext: hydrate } = require('../services/livingWorkspaceMaxContext');

test('007U existing Max runtime keeps one session while refreshing spatial selection and pins', async () => {
  const max = createMaxReasoningRuntime(hermeticWorkspaceOptions({ disableLlm: true }));
  const objects = ['one', 'two'].map(id => ({ id: '1:strategic_objective:' + id, tenantId: '1',
    type: 'strategic_objective', title: 'Stored objective ' + id, state: 'active',
    source: { system: 'operator_objectives', recordId: id, provenance: 'stored_record' },
    lifecycle: { status: 'active', stage: null }, verification: 'unsupported', uncertainty: [], missing: ['execution_state'], related: [] }));
  const req = { session: { user: { id: 73, role: 'manager', client_id: 1 }, active_client_id: 1 } };
  const selection = id => ({ version: 'living_workspace_selection.v1', tenantId: '1', selectedId: objects[id].id,
    mode: 'explore', fieldDomain: 'clients', lens: 'objectives', layoutLocked: false,
    panels: [{ id: 'details', recordId: objects[0].id, pinned: true, visible: true, dock: 'left' },
      { id: 'investigation', recordId: objects[id].id, pinned: false, visible: true, dock: 'right' }] });
  const context = async id => hydrate(req, { page: 'command-deck', tenantId: '1', livingWorkspaceSelection: selection(id) }, 1,
    { pool: {}, buildProjection: async () => ({ version: 'living_workspace_projection.v1', tenantId: '1', objects,
      sources: { objectives: { status: 'available' } } }) });
  const opened = await max.openWorkspace(await context(0), { loadOperatorContext: false });
  assert.match(opened.opening.fullText, /Stored objective one/);
  const answered = await max.askWorkspace({ sessionId: opened.sessionId, question: 'Hello', context: await context(1) });
  assert.equal(answered.sessionId, opened.sessionId);
  const current = max.workspace.sessions.get(opened.sessionId).context;
  assert.equal(current.spatialWorkspace.selected.id, objects[1].id);
  assert.equal(current.spatialWorkspace.panels[0].record.id, objects[0].id);
  assert.equal(current.spatialWorkspace.panels[1].record.id, objects[1].id);
});
