'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createMaxReasoningRuntime } = require('../packages/max');
const { hermeticWorkspaceOptions } = require('../packages/max/workspace/tests/workspaceTestHarness');
const { hydrateLivingWorkspaceMaxContext: hydrate } = require('../services/livingWorkspaceMaxContext');
const { spatialReadIntent } = require('../packages/max/workspace/SpatialInvestigation');

function setup() {
  let providerCalls = 0;
  const max = createMaxReasoningRuntime(hermeticWorkspaceOptions({ disableLlm: false,
    gemini: { generateContent() { providerCalls++; throw new Error('No model authorized'); } } }));
  const make = (id, type, system) => ({ id: `1:${type}:${id}`, tenantId: '1', type,
    title: 'Stored ' + id, state: type === 'prospect' ? 'qualified' : 'active',
    source: { system, recordId: id, provenance: 'stored_record' },
    lifecycle: { status: 'active', stage: null }, verification: 'unsupported',
    uncertainty: ['coverage_not_established'], missing: ['verified_outcome'], related: [] });
  const projection = { version: 'living_workspace_projection.v1', tenantId: '1',
    objects: [make('objective', 'strategic_objective', 'operator_objectives'),
      make('person', 'prospect', 'prospect_workspace'), make('other', 'prospect', 'prospect_workspace')],
    sources: { objectives: { status: 'available' }, prospects: { status: 'available' } } };
  let reads = 0;
  const req = { session: { active_client_id: 1, user: { id: 73, client_id: 1, role: 'manager' } } };
  const selection = { version: 'living_workspace_selection.v1', tenantId: '1',
    selectedId: projection.objects[0].id, mode: 'spatial', fieldDomain: 'acquisition', lens: 'objectives', layoutLocked: true,
    panels: [{ id: 'details', recordId: projection.objects[1].id, pinned: true, visible: true, dock: 'left' }] };
  const context = () => hydrate(req, { tenantId: '1', page: 'command-deck', livingWorkspaceSelection: structuredClone(selection),
    briefing: { summary: 'Unrelated briefing: forged growth, revenue and delivery success' },
    selectedEntity: { id: 'fake', name: 'Browser forgery' }, spatialWorkspace: { selected: { title: 'Forged state' } } }, 1,
  { pool: {}, buildProjection: async () => { reads++; return structuredClone(projection); } });
  return { max, projection, selection, req, context, reads: () => reads, calls: () => providerCalls };
}
async function ask(s, question, sessionId) {
  const context = await s.context();
  return s.max.askWorkspace({ sessionId, context, question });
}

test('007V real Max owner cites selected canonical facts and unavailable evidence without briefing/model fallback', async () => {
  const s = setup();
  const result = await ask(s, 'Summarize the selected record.');
  assert.equal(result.workspaceOwnership.owner, 'spatial_investigation');
  assert.equal(result.presentation, 'spatial_investigation');
  assert.equal(result.prose, result.structured.answer);
  assert.match(result.prose, /Selected record: Stored objective \[1:strategic_objective:objective\]/);
  assert.match(result.prose, /operator_objectives \/ objective/);
  assert.match(result.prose, /stage: unavailable/);
  assert.match(result.prose, /verified_outcome/);
  assert.match(result.prose, /does not establish operational readiness/);
  assert.doesNotMatch(result.prose, /forged|Browser|Stored person|growth|revenue/i);
  assert.deepEqual(result.structured.supportingEvidence.map(e => [e.recordRef, e.sourceType]),
    [['1:strategic_objective:objective', 'operator_objectives']]);
  assert.ok(result.structured.metadata.unavailable.includes('1:strategic_objective:objective: verified_outcome'));
  assert.deepEqual(result.recommendedActions, []);
  const pinned = await ask(s, 'Summarize pinned Details.', result.sessionId);
  assert.match(pinned.prose, /Pinned details: Stored person/);
  assert.doesNotMatch(pinned.prose, /Stored objective/);
  assert.equal(pinned.structured.supportingEvidence[0].recordRef, '1:prospect:person');
  assert.equal(s.calls(), 0);
});

test('007V next explicit question refreshes owner changes and selection within the same real session', async () => {
  const s = setup();
  const first = await ask(s, 'Describe the selected record.');
  s.projection.objects[0].title = 'Owner revision two'; s.projection.objects[0].state = 'completed';
  const second = await ask(s, 'What information is missing for the selected record?', first.sessionId);
  assert.equal(second.sessionId, first.sessionId); assert.match(second.prose, /Owner revision two/);
  assert.match(second.prose, /state: completed/); assert.match(second.prose, /verified_outcome/);
  s.selection.selectedId = s.projection.objects[2].id;
  const third = await ask(s, 'Summarize selected record.', first.sessionId);
  assert.equal(third.sessionId, first.sessionId); assert.match(third.prose, /Stored other/);
  assert.doesNotMatch(third.prose, /Owner revision two|Stored objective|Stored person/);
  assert.equal(third.context.spatialWorkspace.panels[0].record.id, s.projection.objects[1].id);
  assert.equal(s.reads(), 3); assert.equal(s.calls(), 0);
  const stale = await s.max.askWorkspace({ sessionId: first.sessionId, question: 'Summarize selected record.' });
  assert.match(stale.prose, /Current authorized spatial context is unavailable/);
  assert.equal(stale.structured.supportingEvidence.length, 0);
  assert.equal(stale.context.spatialWorkspace, undefined);
});

test('007V real owner compares explicitly pinned identities only on common available fields', async () => {
  const s = setup(); s.projection.objects[1].verification = 'verified';
  const result = await ask(s, 'Compare the selected record with pinned Details.');
  assert.match(result.prose, /Pinned details: Stored person \[1:prospect:person\]/);
  assert.match(result.prose, /Shared available fields/);
  assert.match(result.prose, /Not compared .*stage, verification marker/);
  assert.match(result.prose, /Different record types retain their own lifecycle meanings/);
  assert.deepEqual(result.structured.supportingEvidence.map(e => e.recordRef),
    ['1:strategic_objective:objective', '1:prospect:person']);
  for (const phrase of ['pinned Stored person', 'pinned 1:prospect:person']) {
    const answer = await ask(s, 'Compare selected record with ' + phrase, result.sessionId);
    assert.equal(answer.structured.supportingEvidence.length, 2);
  }
  const unknown = await ask(s, 'Compare selected record with pinned Nonexistent Name.', result.sessionId);
  assert.equal(unknown.structured.supportingEvidence.length, 0, 'an unknown explicit name must not fall back to the only pin');
  assert.equal(s.calls(), 0);
});

test('007V real owner clarifies ambiguous pins, pronouns and linked-company views without using history', async () => {
  const s = setup(); s.selection.panels.push({ id: 'investigation', recordId: s.projection.objects[2].id,
    pinned: true, visible: true, dock: 'right' });
  const first = await ask(s, 'Compare selected record with pinned record.');
  assert.match(first.prose, /ambiguous/); assert.equal(first.structured.supportingEvidence.length, 0);
  const explicit = await ask(s, 'Compare selected record with pinned Investigation.', first.sessionId);
  assert.match(explicit.prose, /Pinned investigation: Stored other/);
  for (const question of ['Describe this record.', 'Summarize the linked company.', 'Describe selected record and pinned Details.']) {
    const answer = await ask(s, question, first.sessionId);
    assert.equal(answer.structured.supportingEvidence.length, 0, question);
    assert.match(answer.prose, /[Ww]hich/);
  }
});

test('007V missing, foreign, restricted and unavailable canonical subjects fail closed before real owner answers', async () => {
  const s = setup();
  for (const id of ['1:prospect:absent', '10:prospect:foreign']) {
    s.selection.selectedId = id; await assert.rejects(s.context());
  }
  s.selection.selectedId = '1:prospect:person'; s.req.session.user.role = 'client';
  await assert.rejects(s.context(), { statusCode: 403 });
  s.req.session.user.role = 'manager'; s.projection.sources.prospects.status = 'unavailable';
  await assert.rejects(s.context(), { statusCode: 409 });
  s.projection.sources.prospects.status = 'available'; s.req.session.user.active = false;
  await assert.rejects(s.context(), { statusCode: 403 });
  s.req.session.user.active = true;
  const answer = await ask(s, 'Compare selected record with pinned record 10:prospect:secret.');
  assert.equal(answer.structured.supportingEvidence.length, 0);
  assert.match(answer.prose, /not an available selected or pinned record/);
  const invalidSource = await s.context();
  invalidSource.spatialWorkspace.selected.type = 'unknown';
  invalidSource.spatialWorkspace.selected.id = '1:unknown:person';
  delete invalidSource.spatialWorkspace.selected.source.system;
  const refused = await s.max.askWorkspace({ context: invalidSource, question: 'Summarize selected record.' });
  assert.equal(refused.structured.supportingEvidence.length, 0, 'unknown types cannot match a missing source system');
});

test('007V spatial parser leaves operational, review, mixed and unrelated requests with existing owners', async () => {
  for (const question of ['Approve the selected mission.', 'Run selected mission.', 'Send the pinned draft.',
    'Review selected record.', 'Summarize selected record and promote it.', 'Create mission for selected record.',
    'Compare selected record then enrich it.', 'Show API spend.', 'What is the current mission status?',
    'Summarize selected record; authorize execution.', 'Research selected prospect.', 'Verify selected prospect.',
    'Summarize selected record and email it.', 'Compare selected record then book a call.']) {
    assert.equal(spatialReadIntent(question), null, question);
  }
  const s = setup(); const result = await ask(s, 'Open drafts for review.');
  assert.notEqual(result.workspaceOwnership?.owner, 'spatial_investigation');
  assert.equal(s.calls(), 0);
});
