'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { build, layout } = require('../public/command-deck/workspace-model');

test('007R field projects canonical identities without fixture records or inferred evidence', () => {
  const item = { id: '10:prospect:p1', tenantId: '10', type: 'prospect', title: 'Stored person', state: 'follow_up', related: [] };
  const projection = { tenantId: '10', objects: [item,
    { id: '1:prospect:foreign', tenantId: '1', type: 'prospect', title: 'Foreign person' },
    { ...item }, { id: '10:invented:x', tenantId: '10', type: 'invented' },
    { id: '1:prospect:spoof', tenantId: '10', type: 'prospect' },
    { id: '10:strategic_objective:o1', tenantId: '10', type: 'strategic_objective', title: 'Stored objective', missing: ['execution_state'] }] };
  const original = JSON.stringify(projection);
  const result = build(projection, { domains: [{ id: 'acquisition', priority: 'elevated', label: 'Acquisition', summary: { compressed: 'Source summary' } }] }, 'Tenant ten');
  assert.deepEqual(result.records.filter(record => record.kind === 'object').map(record => record.id), [item.id, '10:strategic_objective:o1']);
  assert.equal(result.overview.domains.length, 4);
  assert.equal(result.overview.domains[0].priority, 'elevated');
  assert.equal(result.overview.domains[1].priority, 'unavailable');
  assert.equal(result.objectives[0].progress, null);
  assert.deepEqual(result.objectives[0].blockers, ['execution state']);
  assert.deepEqual(result.overview.links, []);
  assert.equal(JSON.stringify(projection), original);
  assert.throws(() => build({ tenantId: 'fixture-tenant' }), /tenant_required/);
});

test('007R preference envelope contains bounded geometry only', () => {
  const result = layout({ fieldDock: 'other', fieldMode: 'execute', fieldRatio: Infinity,
    fieldView: { x: -Infinity, y: 900000, zoom: 5 }, record: { email: 'private@example.invalid' },
    panels: [{ id: 'details', width: -4, height: 900000, dock: 'floating', title: 'A private record', approved: true },
      { id: 'unregistered', dock: 'left' }] });
  assert.equal(result.fieldMode, 'docked'); assert.equal(result.fieldDock, 'top');
  assert.deepEqual(result.fieldView, { x: 0, y: 3000, zoom: 1.6 });
  assert.equal(result.panels.length, 2);
  assert.equal(result.panels[0].width, 300); assert.equal(result.panels[0].height, 1200);
  assert.doesNotMatch(JSON.stringify(result), /private|approved|email|title|record|unregistered/);
});
