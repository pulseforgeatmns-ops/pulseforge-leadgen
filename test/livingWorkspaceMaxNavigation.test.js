'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { buildLivingWorkspaceSelectionContext: context } = require('../packages/max/workspace/LivingWorkspaceSelectionContext');
const { resolveLivingWorkspaceNavigation: navigate } = require('../packages/max/workspace/LivingWorkspaceNavigation');

const scope = { tenantId: '1', actorId: 'operator-1', role: 'manager', requestGeneration: 4, sessionGeneration: 8 };
const projection = { version: 'living_workspace_projection.v1', tenantId: '1',
  sources: { objectives: { status: 'available' }, missions: { status: 'available' }, prospects: { status: 'available' } },
  objects: [
    { id: '1:strategic_objective:o1', tenantId: '1', type: 'strategic_objective', title: 'Grow',
      source: { system: 'operator_objectives', recordId: 'o1', provenance: 'stored_record' },
      state: 'completed', lifecycle: { status: 'completed', stage: null }, verification: 'unsupported',
      uncertainty: ['outcome_unverified'], missing: ['execution_state'],
      related: [{ id: '1:executable_mission:m1', type: 'executable_mission' }] },
    { id: '1:executable_mission:m1', tenantId: '1', type: 'executable_mission', title: 'Find leads',
      source: { system: 'acquisition_mission', recordId: 'm1', provenance: 'stored_record' },
      state: 'running', lifecycle: { status: 'running', stage: 'discover' }, verification: 'unsupported',
      uncertainty: [], missing: ['verified_outcome'], related: [] },
    { id: '1:prospect:p1', tenantId: '1', type: 'prospect', title: 'Mara',
      source: { system: 'prospect_workspace', recordId: 'p1', provenance: 'stored_record' },
      state: 'follow_up', lifecycle: { status: 'follow_up' }, verification: 'unsupported',
      uncertainty: [], missing: [], related: [{ id: '1:company:c1', type: 'company' }] },
  ] };
const selectedId = '1:strategic_objective:o1';

test('canonical context carries stored identity and explicit limits without altering source', () => {
  const before = JSON.stringify(projection);
  const result = context({ projection, selectedId, scope });
  assert.equal(result.ok, true);
  assert.deepEqual(result.context.selected.source, projection.objects[0].source);
  assert.deepEqual(result.context.selected.lifecycle, { status: 'completed', stage: null });
  assert.deepEqual(result.context.selected.uncertainty, ['outcome_unverified']);
  assert.deepEqual(result.context.selected.missing, ['execution_state']);
  assert.equal(result.context.selected.relationships[0].availability, 'available');
  assert.equal(context({ projection, selectedId: '1:executable_mission:m1', scope }).context.selected.type, 'executable_mission');
  assert.equal(JSON.stringify(projection), before);
});

test('context rejects wrong tenant, role, absent object, foreign relation and unavailable source', () => {
  const check = (p, id, s = scope) => context({ projection: p, selectedId: id, scope: s });
  assert.equal(check(projection, selectedId, { ...scope, tenantId: '2' }).ok, false);
  assert.equal(check(projection, '1:missing:x').ok, false);
  assert.equal(check(projection, '1:prospect:p1', { ...scope, role: 'client' }).reason, 'source_restricted');
  assert.equal(check({ ...projection, sources: { ...projection.sources, objectives: { status: 'unavailable' } } }, selectedId).reason, 'source_unavailable');
  const foreign = structuredClone(projection);
  foreign.objects[0].related = [{ id: '2:prospect:p2', type: 'prospect' }];
  assert.equal(check(foreign, selectedId).reason, 'foreign_relationship');
  assert.equal(check(projection, selectedId, { ...scope, sessionGeneration: null }).ok, false);
  assert.equal(check(projection, selectedId, { ...scope, requestGeneration: 1.5 }).ok, false);
  assert.equal(check({ ...projection, tenantId: '2' }, selectedId).ok, false);
});

test('structured navigation requests only a UI reveal; absent related records stay unavailable', () => {
  const args = { projection, selectedId, scope };
  const result = navigate({ ...args, intent: { type: 'follow_canonical_relationship', targetId: '1:executable_mission:m1', mode: 'focus' } });
  assert.equal(result.metadata.navigationStatus, 'requested');
  assert.equal(result.metadata.readOnly, true);
  assert.equal(result.metadata.mutatesMissionState, false);
  assert.equal(result.uiAction.targetId, '1:executable_mission:m1');
  assert.equal(result.uiAction.sessionGeneration, 8);
  assert.equal(result.mission, null);
  assert.equal(navigate({ ...args, intent: { type: 'select_canonical_object', targetId: '2:prospect:p2' } }).uiAction, null);
  assert.equal(navigate({ ...args, selectedId: '1:prospect:p1', intent: { type: 'follow_canonical_relationship', targetId: '1:company:c1' } }).metadata.navigationStatus, 'unavailable');
  assert.equal(navigate({ ...args, intent: { type: 'set_workspace_presentation', mode: 'spatial' } }).uiAction.mode, 'spatial');
  assert.equal(navigate({ ...args, intent: { type: 'reveal_canonical_detail', targetId: selectedId } }).uiAction.mode, 'focus');
  assert.equal(navigate({ ...args, intent: { type: 'select_canonical_object', targetId: selectedId, execute: true } }).uiAction, null);
});

test('compound and negated text cannot become navigation or execution', () => {
  for (const question of [
    "Show this prospect, but don't contact them.",
    'Open the objective without starting its mission.',
    "Find the related company; don't change the selected prospect.",
    "Show me the mission, but don't execute anything.",
  ]) {
    const result = navigate({ projection, selectedId, scope, question,
      intent: { type: 'select_canonical_object', targetId: selectedId } });
    assert.equal(result.metadata.navigationStatus, 'not_requested');
    assert.equal(result.uiAction, null);
    assert.equal(result.mission, null);
  }
});
