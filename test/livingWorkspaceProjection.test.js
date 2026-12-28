'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { buildLivingWorkspaceProjection, readOnlyPool } = require('../services/livingWorkspaceProjection');
const { accepts } = require('../public/command-deck/deck-response-guard');
const { buildLivingWorkspaceOutcomeObjects } = require('../packages/outcome-ingestion/LivingWorkspaceContract');

function request(role = 'admin', tenant = 1, query = {}) {
  const user = { id: 7, role, client_id: role === 'client' ? tenant : null, active: true };
  return { user, authenticatedUser: user, session: { user, active_client_id: tenant }, query };
}

function fakePool({ prospects, objectives, missions, unavailable = null, delay = 0 } = {}) {
  const calls = [];
  return {
    calls,
    async query(sql, params) {
      calls.push({ sql, params });
      assert.match(sql, /^\s*SELECT\b/i);
      if (delay) await new Promise(resolve => setTimeout(resolve, delay));
      if (sql.includes('FROM clients')) return { rows: [{ id: params[0] }] };
      if (unavailable && sql.includes(unavailable)) {
        const error = new Error('source table absent'); error.code = '42P01'; throw error;
      }
      if (sql.includes('FROM prospects')) return { rows: prospects || [] };
      if (sql.includes('FROM operator_objectives')) return { rows: objectives || [] };
      if (sql.includes('FROM acquisition_missions')) return { rows: missions || [] };
      throw new Error('Unexpected query');
    },
  };
}

test('authorized source records retain stable identity, provenance and distinct lifecycle', async () => {
  const pool = fakePool({
    prospects: [{ id: 'p1', client_id: 2, company_id: 'c1', related_company_id: 'c1',
      related_company_client_id: 2, status: 'warm', setter_status: 'follow_up', first_name: 'Mara' }],
    objectives: [{ id: 'o1', tenant_id: '2', scope: 'operator', title: 'Increase sales',
      status: 'completed', created_at: new Date(), updated_at: new Date() }],
    missions: [{ id: 'm1', tenant_id: '2', client_id: 2, stage: 'discover', status: 'running',
      title: 'Find leads', payload: { tenantId: '2' } }],
  });
  const req = request('admin', 1, { client_id: '2' });
  const first = await buildLivingWorkspaceProjection({ req, pool });
  const second = await buildLivingWorkspaceProjection({ req, pool });
  assert.deepEqual(first, second);
  assert.deepEqual(first.objects.map(o => [o.id, o.state]), [
    ['2:prospect:p1', 'follow_up'], ['2:strategic_objective:o1', 'completed'],
    ['2:executable_mission:m1', 'running'],
  ]);
  assert.deepEqual(first.objects[0].related, [{ id: '2:company:c1', type: 'company' }]);
  assert.equal(first.objects[1].source.system, 'operator_objectives');
  assert.equal(first.objects[2].verification, 'unsupported');
  assert.equal(first.outcomeContractSpec, buildLivingWorkspaceOutcomeObjects().spec);
  assert.equal(first.sources.outcomes.status, 'unavailable');
  assert.ok(pool.calls.every(call => /^\s*SELECT\b/i.test(call.sql)));
});

test('role and authenticated tenant restrictions reject cross-tenant parameters', async () => {
  const pool = fakePool();
  await assert.rejects(buildLivingWorkspaceProjection({ req: request('client', 1, { client_id: '2' }), pool }), { status: 403 });
  await assert.rejects(buildLivingWorkspaceProjection({ req: request('viewer', 1, { client_id: '2' }), pool }), { status: 403 });
  await assert.rejects(buildLivingWorkspaceProjection({ req: request('setter', 1), pool }), { status: 403 });
  const boundManager = request('manager', 1, { client_id: '2' });
  boundManager.user.client_id = 1;
  await assert.rejects(buildLivingWorkspaceProjection({ req: boundManager, pool }), { status: 403 });
  const client = await buildLivingWorkspaceProjection({ req: request('client', 1), pool });
  assert.equal(client.sources.prospects.status, 'restricted');
  assert.ok(!pool.calls.some(call => call.sql.includes('FROM prospects')));
});

test('Command Deck keeps its existing model route and loads the guard before its consumer', () => {
  const root = path.join(__dirname, '..');
  const route = fs.readFileSync(path.join(root, 'routes/commandDeck.js'), 'utf8');
  const html = fs.readFileSync(path.join(root, 'public/command-deck.html'), 'utf8');
  const browser = fs.readFileSync(path.join(root, 'public/command-deck/command-deck.js'), 'utf8');
  assert.match(route, /router\.get\('\/api\/v1\/command-deck', requireDashboardRead/);
  assert.match(route, /model\.livingWorkspace = livingWorkspace/);
  assert.ok(html.indexOf('/command-deck/deck-response-guard.js') < html.indexOf('/command-deck/command-deck.js'));
  assert.match(browser, /PulseforgeDeckResponseGuard\.accepts/);
  assert.match(browser, /next\.livingWorkspace = currentModel\.livingWorkspace/);
});

test('cross-tenant source relationships fail closed', async () => {
  const pool = fakePool({ prospects: [{ id: 'p1', client_id: 1, company_id: 'c2',
    related_company_id: 'c2', related_company_client_id: 2 }] });
  await assert.rejects(buildLivingWorkspaceProjection({ req: request(), pool }), { status: 403 });
  const missionPool = fakePool({ missions: [{ id: 'm1', tenant_id: '1', client_id: 1,
    payload: { tenantId: '2' } }] });
  await assert.rejects(buildLivingWorkspaceProjection({ req: request(), pool: missionPool }), { status: 403 });
});

test('unavailable source stays explicit and never becomes successful empty data', async () => {
  const pool = fakePool({ unavailable: 'FROM acquisition_missions' });
  const result = await buildLivingWorkspaceProjection({ req: request(), pool });
  assert.deepEqual(result.sources.missions, {
    status: 'unavailable', reason: 'source_schema_unavailable',
  });
  assert.ok(!result.objects.some(o => o.type === 'executable_mission'));
});

test('legacy-only prospect stage is marked as derived and missing company is explicit', async () => {
  const pool = fakePool({ prospects: [{ id: 'p2', client_id: 1, company_id: null,
    setter_status: null, status: 'warm' }] });
  const result = await buildLivingWorkspaceProjection({ req: request(), pool });
  const prospect = result.objects[0];
  assert.equal(prospect.state, 'contacted');
  assert.deepEqual(prospect.uncertainty, ['stage_derived_from_legacy_status']);
  assert.deepEqual(prospect.missing, ['company']);
});

test('read-only dependency boundary denies schema initialization and mutation', async () => {
  const pool = readOnlyPool(fakePool());
  assert.throws(() => pool.query('CREATE TABLE anything (id int)'), /living_workspace_write_denied/);
  assert.throws(() => pool.query('UPDATE prospects SET status = $1', ['sent']), /living_workspace_write_denied/);
});

test('concurrent requests do not share tenant data', async () => {
  const pool = fakePool({ delay: 2, missions: [] });
  const [a, b] = await Promise.all([
    buildLivingWorkspaceProjection({ req: request('admin', 1), pool }),
    buildLivingWorkspaceProjection({ req: request('admin', 2), pool }),
  ]);
  assert.equal(a.tenantId, '1'); assert.equal(b.tenantId, '2');
  assert.notEqual(a, b);
  assert.deepEqual(pool.calls.filter(c => c.sql.includes('FROM acquisition_missions')).map(c => c.params[0]).sort(), ['1', '2']);
});

test('browser guard rejects stale, out-of-order and mismatched tenant responses', () => {
  const valid = { generation: 3, currentGeneration: 3, requestTenant: '2',
    activeTenant: '2', modelTenant: '2', projectionTenant: '2' };
  assert.equal(accepts(valid), true);
  assert.equal(accepts({ ...valid, generation: 2 }), false);
  assert.equal(accepts({ ...valid, requestTenant: '1' }), false);
  assert.equal(accepts({ ...valid, modelTenant: '1' }), false);
  assert.equal(accepts({ ...valid, projectionTenant: '1' }), false);
});

test('late asynchronous response cannot replace a newer tenant projection', async () => {
  let finishOld;
  const old = new Promise(resolve => { finishOld = resolve; });
  let activeTenant = '1'; let generation = 1; let displayed = null;
  const apply = async (pending, requestTenant, requestGeneration) => {
    const model = await pending;
    if (accepts({ generation: requestGeneration, currentGeneration: generation,
      requestTenant, activeTenant, modelTenant: model.tenantId,
      projectionTenant: model.livingWorkspace.tenantId })) displayed = model;
  };
  const oldTask = apply(old, '1', generation);
  activeTenant = '2'; generation += 1;
  await apply(Promise.resolve({ tenantId: '2', livingWorkspace: { tenantId: '2' } }), '2', generation);
  finishOld({ tenantId: '1', livingWorkspace: { tenantId: '1' } });
  await oldTask;
  assert.equal(displayed.tenantId, '2');
});
