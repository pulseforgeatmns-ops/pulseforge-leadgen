'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { hydrateLivingWorkspaceMaxContext: hydrate } = require('../services/livingWorkspaceMaxContext');
const { normalizeContext } = require('../packages/max/workspace/ContextEnvelope');
const { buildOpeningState } = require('../packages/max/workspace/OpeningStateBuilder');
const request = { session: { user: { id: 73, role: 'manager', client_id: 1, active: true }, active_client_id: 1 } };
const item = (id, type, title, system) => ({ id: `1:${type}:${id}`, tenantId: '1', type, title,
  source: { system, recordId: id, provenance: 'stored_record' }, state: 'active',
  lifecycle: { status: 'active', stage: null }, verification: 'unsupported', uncertainty: ['outcome_unverified'], missing: ['verified_outcome'], related: [] });
const projection = { version: 'living_workspace_projection.v1', tenantId: '1',
  objects: [item('p1', 'prospect', 'Stored person', 'prospect_workspace'), item('o1', 'strategic_objective', 'Stored objective', 'operator_objectives')],
  sources: { prospects: { status: 'available' }, objectives: { status: 'available' }, missions: { status: 'available' } } };
const selection = () => ({ version: 'living_workspace_selection.v1', tenantId: '1', selectedId: '1:strategic_objective:o1',
  mode: 'explore', fieldDomain: 'clients', lens: 'objectives', layoutLocked: true,
  panels: [{ id: 'details', recordId: '1:prospect:p1', pinned: true, visible: true, dock: 'left' },
    { id: 'investigation', recordId: '1:strategic_objective:o1', pinned: false, visible: true, dock: 'right' }] });
const options = { pool: {}, buildProjection: async () => structuredClone(projection) };

test('007U resolves selected and pinned records from canonical source, never browser contents', async () => {
  const raw = { page: 'command-deck', tenantId: '1', selectedEntity: { name: 'Forged name', id: 'wrong' },
    spatialWorkspace: { selected: { title: 'Forged source' } }, livingWorkspaceSelection: selection(), deck: { livingWorkspace: { forged: true } } };
  const before = JSON.stringify(raw);
  const result = await hydrate(request, raw, 1, options);
  assert.equal(result.selectedEntity.name, 'Stored objective');
  assert.equal(result.spatialWorkspace.actorId, '73');
  assert.equal(result.spatialWorkspace.panels[0].record.title, 'Stored person');
  assert.equal(result.spatialWorkspace.panels[1].record.id, '1:strategic_objective:o1');
  assert.equal(result.spatialWorkspace.selected.verification, 'unsupported');
  assert.equal(result.deck.livingWorkspace.objects[0].title, 'Stored person');
  assert.equal(JSON.stringify(raw), before);
  const context = normalizeContext(result);
  assert.equal(context.spatialWorkspace, result.spatialWorkspace);
  const opening = buildOpeningState(context).fullText;
  assert.match(opening, /Stored objective/); assert.match(opening, /Details remains pinned to Stored person/);
  assert.match(opening, /Verification is not established/); assert.match(opening, /verified outcome/);
  assert.doesNotMatch(opening, /Forged/);
});

test('007U refreshes durable source state on every turn and strips unsolicited server context', async () => {
  let reads = 0;
  const raw = { tenantId: '1', livingWorkspaceSelection: selection() };
  const opts = { pool: {}, buildProjection: async () => { reads++; const value = structuredClone(projection); value.objects[1].title = 'Revision ' + reads; return value; } };
  assert.equal((await hydrate(request, raw, 1, opts)).selectedEntity.name, 'Revision 1');
  assert.equal((await hydrate(request, raw, 1, opts)).selectedEntity.name, 'Revision 2');
  assert.deepEqual(await hydrate(request, { page: 'company', spatialWorkspace: { forged: true } }, 1), { page: 'company' });
});

test('007U keeps a linked company view separate from canonical selection and clears overview context', async () => {
  const value = structuredClone(projection);
  value.objects[0].related = [{ id: '1:company:c1', type: 'company' }];
  value.relatedCompanies = [{ id: '1:company:c1', type: 'company', tenantId: '1', name: 'Stored company',
    source: { system: 'prospect_workspace', recordId: 'c1', provenance: 'stored_record' } }];
  const reference = selection(); reference.panels[0].relatedCompanyId = '1:company:c1';
  const opts = { pool: {}, buildProjection: async () => value };
  const run = input => hydrate(request, { tenantId: '1', livingWorkspaceSelection: input }, 1, opts);
  const context = await run(reference);
  assert.equal(context.spatialWorkspace.selected.id, '1:strategic_objective:o1');
  assert.equal(context.spatialWorkspace.panels[0].relatedCompany.name, 'Stored company');
  reference.panels[0].relatedCompanyId = '10:company:c1';
  await assert.rejects(run(reference), { statusCode: 403 });
  reference.panels[0].relatedCompanyId = '1:company:missing';
  await assert.rejects(run(reference), { statusCode: 409 });
  const overview = await run({ ...selection(), selectedId: null, panels: [] });
  assert.equal(overview.selectedEntity, null);
  assert.equal(overview.spatialWorkspace.selected, null);
});

test('007U rejects foreign, forged, stale, role-restricted and unavailable references', async () => {
  const run = (value, opts = options, req = request) => hydrate(req, { tenantId: '1', livingWorkspaceSelection: value }, 1, opts);
  for (const change of [{ tenantId: '10' }, { selectedId: '10:prospect:p1' },
    { panels: [{ id: 'details', recordId: '10:prospect:p1', pinned: true, visible: true, dock: 'left' }] }]) {
    await assert.rejects(run({ ...selection(), ...change }), { statusCode: 403 });
  }
  for (const change of [{ selectedId: '1:prospect:missing' },
    { panels: [{ id: 'details', recordId: '1:prospect:missing', pinned: true, visible: true, dock: 'left' }] }]) {
    await assert.rejects(run({ ...selection(), ...change }), { statusCode: 409 });
  }
  for (const change of [{ execute: true }, { mode: 'execute' }, { panels: new Array(3).fill(selection().panels[0]) },
    { panels: [selection().panels[0], selection().panels[0]] }, { selectedId: {} }]) {
    await assert.rejects(run({ ...selection(), ...change }), { statusCode: 400 });
  }
  const unavailable = structuredClone(projection); unavailable.sources.objectives.status = 'unavailable';
  await assert.rejects(run(selection(), { pool: {}, buildProjection: async () => unavailable }), { statusCode: 409 });
  await assert.rejects(run({ ...selection(), selectedId: '1:prospect:p1' }, options,
    { session: { user: { id: 74, role: 'client', client_id: 1 } } }), { statusCode: 403 });
});
