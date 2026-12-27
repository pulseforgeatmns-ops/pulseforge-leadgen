'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createMaxReasoningRuntime } = require('../packages/max');
const { hermeticWorkspaceOptions } = require('../packages/max/workspace/tests/workspaceTestHarness');
const { hydrateLivingWorkspaceMaxContext: hydrate } = require('../services/livingWorkspaceMaxContext');
const { parseSpatialNavigation } = require('../packages/max/workspace/SpatialNavigationLanguage');

function fixture() {
  let providerCalls = 0;
  const max = createMaxReasoningRuntime(hermeticWorkspaceOptions({ disableLlm: false,
    gemini: { generateContent() { providerCalls++; throw new Error('No provider call authorized'); } } }));
  const record = (id, type, system, title) => ({ id: `1:${type}:${id}`, tenantId: '1', type, title,
    state: 'active', lifecycle: { status: 'active', stage: null }, verification: 'unsupported',
    source: { system, recordId: id, provenance: 'stored_record' }, uncertainty: [], missing: [], related: [] });
  const objects = [record('o1', 'strategic_objective', 'operator_objectives', 'Stored objective'),
    record('p1', 'prospect', 'prospect_workspace', 'Same name'), record('p2', 'prospect', 'prospect_workspace', 'Same name'),
    record('m1', 'executable_mission', 'acquisition_mission', 'Stored mission')];
  objects[0].related = [{ id: objects[3].id, type: 'executable_mission' }];
  objects[1].related = [{ id: '1:company:c1', type: 'company' }];
  const projection = { version: 'living_workspace_projection.v1', tenantId: '1', objects,
    sources: { objectives: { status: 'available' }, prospects: { status: 'available' }, missions: { status: 'available' } },
    relatedCompanies: [{ id: '1:company:c1', type: 'company', tenantId: '1', name: 'Stored company',
      source: { system: 'prospect_workspace', recordId: 'c1', provenance: 'stored_record' } }] };
  const selection = { version: 'living_workspace_selection.v1', tenantId: '1', selectedId: objects[0].id,
    mode: 'explore', fieldDomain: 'acquisition', lens: 'objectives', layoutLocked: true,
    panels: [{ id: 'details', recordId: objects[1].id, pinned: true, visible: true, dock: 'left' },
      { id: 'investigation', recordId: objects[2].id, pinned: true, visible: true, dock: 'right' }] };
  const req = { session: { active_client_id: 1, user: { id: 73, client_id: 1, role: 'manager' } } };
  let reads = 0;
  async function context(extra = {}) {
    return hydrate(req, { page: 'command-deck', tenantId: '1', livingWorkspaceSelection: selection,
      livingWorkspaceNavigation: { requestGeneration: 3, sessionGeneration: 2 },
      spatialWorkspace: { actorId: 'forged', navigationScope: { role: 'admin' } },
      deck: { livingWorkspace: { tenantId: 'wrong' } }, ...extra }, 1,
    { pool: {}, buildProjection: async () => { reads++; return structuredClone(projection); } });
  }
  return { max, projection, objects, selection, req, context, reads: () => reads, calls: () => providerCalls };
}
async function ask(f, question, sessionId) { return f.max.askWorkspace({ sessionId, question, context: await f.context() }); }

test('007W real owner requests selected Focus through the existing validated contract, not completion', async () => {
  const f = fixture(); const before = JSON.stringify(f.projection);
  const r = await ask(f, 'Reveal the selected record in Focus.');
  assert.equal(r.workspaceOwnership.owner, 'spatial_navigation');
  assert.equal(r.uiAction.type, 'reveal_canonical_object'); assert.equal(r.uiAction.targetId, f.objects[0].id);
  assert.equal(r.uiAction.mode, 'focus'); assert.equal(r.uiAction.actorId, '73');
  assert.equal(r.uiAction.requestGeneration, 3); assert.equal(r.uiAction.sessionGeneration, 2);
  assert.equal(r.uiAction.conversationId, r.sessionId);
  assert.equal(r.metadata.navigationStatus, 'requested'); assert.match(r.prose, /must render/);
  assert.equal(r.presentation, 'spatial_navigation_requested');
  assert.equal(r.mission, null); assert.deepEqual(r.recommendedActions, []);
  assert.equal(JSON.stringify(f.projection), before);
  assert.equal(f.calls(), 0);
});
test('007W differently pinned panels and duplicate names require exact canonical identity', async () => {
  const f = fixture();
  const ambiguous = await ask(f, 'Reveal pinned Same name.');
  assert.equal(ambiguous.uiAction, null); assert.equal(ambiguous.metadata.navigationStatus, 'clarification_required');
  for (const [name, id] of [['Details', f.objects[1].id], ['Investigation', f.objects[2].id], [f.objects[2].id, f.objects[2].id]]) {
    const r = await ask(f, 'Reveal pinned ' + name + '.', ambiguous.sessionId);
    assert.equal(r.uiAction.targetId, id); assert.equal(r.uiAction.mode, 'explore');
    assert.equal(r.context.spatialWorkspace.selected.id, f.objects[0].id, 'requesting a reveal has not changed selection');
  }
  assert.equal((await ask(f, 'Reveal pinned Similar name.')).uiAction, null);
  f.objects[2].title = 'Details';
  assert.equal((await ask(f, 'Reveal pinned Details.')).uiAction.targetId, f.objects[1].id, 'panel identity is not replaced by another record name');
});
test('007W follows a uniquely available canonical relationship and preserves its company anchor', async () => {
  const f = fixture();
  const mission = await ask(f, 'Follow related executable_mission in Focus.');
  assert.equal(mission.uiAction.targetId, f.objects[3].id);
  f.selection.selectedId = f.objects[1].id;
  const company = await ask(f, 'Follow related company in Focus.', mission.sessionId);
  assert.equal(company.uiAction.targetId, '1:company:c1'); assert.equal(company.uiAction.anchorId, f.objects[1].id);
  f.projection.relatedCompanies = [];
  assert.equal((await ask(f, 'Follow related company.', mission.sessionId)).uiAction, null);
  assert.equal((await ask(f, 'Follow related Stored objective.', mission.sessionId)).uiAction, null, 'unrelated similarly named records are not substitutes');
});
test('007W all existing presentation modes remain selection-bound UI-only requests', async () => {
  const f = fixture(); let sessionId;
  for (const mode of ['Explore', 'Focus', 'Spatial']) {
    const r = await ask(f, 'Switch to ' + mode + ' mode.', sessionId); sessionId = r.sessionId;
    assert.equal(r.uiAction.mode, mode.toLowerCase()); assert.equal(r.uiAction.presentationOnly, true);
    assert.equal(r.uiAction.targetId, f.objects[0].id); assert.equal(r.metadata.mutatesMissionState, false);
  }
  f.selection.selectedId = null;
  assert.equal((await ask(f, 'Switch to Spatial.')).uiAction, null, 'retain existing no-selection refusal');
});
test('007W requests refresh canonical state and never adopt earlier selection or forged scope', async () => {
  const f = fixture(); const first = await ask(f, 'Reveal selected record in Focus.');
  f.selection.selectedId = f.objects[1].id;
  const next = await ask(f, 'Reveal selected record in Focus.', first.sessionId);
  assert.equal(next.sessionId, first.sessionId); assert.equal(next.uiAction.targetId, f.objects[1].id); assert.equal(f.reads(), 2);
  const missing = await f.max.askWorkspace({ sessionId: first.sessionId, question: 'Reveal selected record in Focus.' });
  assert.equal(missing.uiAction, null); assert.match(missing.prose, /Fresh authenticated/);
  await assert.rejects(f.context({ livingWorkspaceNavigation: { requestGeneration: 3, sessionGeneration: 2, actorId: 'forged' } }), { statusCode: 400 });
  await assert.rejects(f.context({ livingWorkspaceNavigation: { requestGeneration: -1, sessionGeneration: 2 } }), { statusCode: 400 });
});
test('007W unavailable, restricted and foreign canonical references fail closed', async () => {
  const f = fixture();
  f.selection.selectedId = '10:prospect:foreign'; await assert.rejects(f.context(), { statusCode: 403 });
  f.selection.selectedId = '1:prospect:absent'; await assert.rejects(f.context(), { statusCode: 409 });
  f.selection.selectedId = f.objects[1].id; f.req.session.user.role = 'client'; await assert.rejects(f.context(), { statusCode: 403 });
  f.req.session.user.role = 'manager'; f.projection.relatedCompanies[0].tenantId = '10';
  assert.equal((await ask(f, 'Follow related company.')).uiAction, null);
});
test('007W negated and unsupported navigation cannot become affirmative actions', async () => {
  const f = fixture();
  for (const q of ["Don't reveal selected record in Focus.", 'Never reveal pinned Details.',
    'Reveal pinned Details without changing anything.', 'Switch to hyper mode.', 'Follow related unavailable.']) {
    const r = await ask(f, q); assert.equal(r.uiAction, null, q); assert.notEqual(r.metadata.navigationStatus, 'requested', q);
  }
});
test('007W investigations, reviews and operational requests retain their existing owners', async () => {
  const f = fixture(); const investigation = await ask(f, 'Summarize selected record.');
  assert.equal(investigation.workspaceOwnership.owner, 'spatial_investigation');
  const focusedQuestion = await ask(f, 'Explain missing information for selected record in Focus.', investigation.sessionId);
  assert.equal(focusedQuestion.workspaceOwnership.owner, 'spatial_investigation');
  assert.equal((await ask(f, 'Show selected record.', investigation.sessionId)).workspaceOwnership.owner, 'spatial_investigation');
  const review = await ask(f, 'Open drafts for review.', investigation.sessionId);
  assert.notEqual(review.workspaceOwnership?.owner, 'spatial_navigation');
  for (const q of ['Reveal selected record and run it.', 'Reveal selected record then send email.',
    'Create a mission for selected record.', 'Approve selected record.', 'Execute selected mission.', 'Review pinned Details.']) {
    assert.equal(parseSpatialNavigation(q), null, q);
  }
});
