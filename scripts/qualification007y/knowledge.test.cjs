'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { fixture, target } = require(process.env.PF_Y_FIXTURE);
const { resolveMaxPromptContext } = target('./packages/max/workspace/TenantContextResolver');
const resolve = knowledge => resolveMaxPromptContext({ tenantId: '10', knowledge });

test('Y-02 | resolved records and trusted summaries agree', () => {
  const records = [{ id: 'a' }, { id: 'b' }];
  const pair = [resolve(records), resolve({ count: 2 })];
  assert.equal(pair[0].knowledge, records);
  assert.deepEqual(pair.map(r => r.reasoning.knowledgeCount), [2, 2]);
  for (const value of [[], { count: 0 }]) assert.equal(resolve(value).reasoning.knowledgeCount, 0);
});

async function login(f, limited = false) {
  const response = await fetch(f.origin + '/login', {
    method: 'POST', redirect: 'manual',
    body: new URLSearchParams({
      email: (limited ? 'limited' : 'admin') + '@synthetic.invalid',
      password: limited ? 'Synthetic-Limited-007x!' : 'Synthetic-Pass-007r!',
    }),
  });
  assert.equal(response.status, 302);
  const cookie = response.headers.get('set-cookie').split(';')[0];
  await response.text();
  async function request(path, body, expected = 200) {
    const res = await fetch(f.origin + path, {
      method: body ? 'POST' : 'GET', redirect: 'manual',
      headers: { cookie, 'content-type': 'application/json', origin: f.origin },
      body: body && JSON.stringify(body),
    });
    assert.equal(res.status, expected, path + ' HTTP ' + res.status);
    return res.json();
  }
  const me = await request('/api/me');
  assert.equal(me.user.id, limited ? 74 : 73);
  return request;
}

const add = (db, id, key) => db.query(`INSERT INTO knowledge_nodes(tenant_id,id,type,created_at,updated_at,body)
  VALUES ($1,$2,'company',now(),now(),'{"name":"PrivateSyntheticGraphBody"}')`, [String(id), key]);

async function seed(db) {
  await add(db, 10, 'shared');
  await add(db, 10, 'other');
  await add(db, 110, 'shared');
  await add(db, 'tenant:10', 'namespace-decoy');
}

// Count identifiers independently, including records outside the active tenant.
async function counts(db) {
  const { rows } = await db.query('SELECT tenant_id, id FROM knowledge_nodes ORDER BY tenant_id, id');
  const byTenant = { 1: 0, 10: 0, 110: 0 };
  for (const { tenant_id } of rows) byTenant[tenant_id] = (byTenant[tenant_id] || 0) + 1;
  return byTenant;
}

const openPath = '/api/v1/max/workspace/open';
const askPath = '/api/v1/max/workspace/ask';
const activePath = '/api/clients/active';
const contextPath = '/api/v1/tenant/context';
const forged = { knowledge: { count: 991 }, knowledgeCount: 992, reasoning: { knowledgeCount: 993 },
  tenantWorkspace: { knowledge: { status: 'Present', count: 994 } } };
function envelope(id) {
  const tenantId = String(id);
  return { tenantId, ...forged, livingWorkspaceSelection: {
    version: 'living_workspace_selection.v1', tenantId, mode: 'spatial', lens: 'entities',
    fieldDomain: 'acquisition', layoutLocked: true, panels: [],
    selectedId: tenantId + ':prospect:20000000-0000-4000-8000-' + tenantId.padStart(12, '0'),
  } };
}

async function readAll(request, id) {
  const switchBody = { client_id: id, ...forged };
  const active = await request(activePath, switchBody);
  const activation = await request('/api/v1/tenant/activate', switchBody);
  const inspected = await request('/api/clients/' + id + '/workspace');
  const greeting = await request('/api/v1/tenant/greeting');
  const tenant = await request(contextPath);
  const me = await request('/api/v1/workspace/me');
  const context = envelope(id);
  const opened = await request(openPath, context);
  assert(opened.sessionId);
  const asked = await request(askPath, {
    sessionId: opened.sessionId, question: 'Summarize the selected record.', context, ...forged,
  });
  assert.equal(asked.workspaceOwnership.owner, 'spatial_investigation');
  assert.equal(asked.sessionId, opened.sessionId);
  assert.equal(asked.context.spatialWorkspace.selected.id, context.livingWorkspaceSelection.selectedId);
  for (const response of [active, activation, inspected, greeting, tenant, me, opened, asked]) {
    assert.equal(String(response.active_client_id ?? response.client?.id ?? response.context?.tenantId), String(id));
    assert(!JSON.stringify(response).includes('PrivateSyntheticGraphBody'));
  }
  const summaries = { active: active.status.knowledge, activate: activation.status.knowledge,
    inspect: inspected.status.knowledge, greeting: greeting.status.knowledge,
    context: tenant.status.knowledge, me: me.status.knowledge,
    open: opened.context.tenantWorkspace?.knowledge, ask: asked.context.tenantWorkspace?.knowledge };
  const reasoning = { context: tenant.reasoning.knowledgeCount, me: me.reasoning.knowledgeCount,
    runtime: me.runtime.knowledge };
  return { summaries, reasoning };
}

test('Y-01 | authenticated counts match persistent graph identifiers', async t => {
  const f = await fixture(t);
  await seed(f.db);
  await f.start();
  await f.verify('before');
  const request = await login(f);
  const sql = await counts(f.db);
  assert.deepEqual(sql, { 1: 0, 10: 2, 110: 1, 'tenant:10': 1 });
  const actual = await readAll(request, 10);
  const errors = f.readTrace().filter(q => q.sqlstate && q.tables.includes('knowledge_nodes'));
  f.save('comparison', { sql, ...actual, errors });
  for (const [path, summary] of Object.entries(actual.summaries)) {
    assert.deepEqual(summary, { status: 'Present', count: sql[10] }, path);
  }
  assert.deepEqual(errors, []);
  for (const value of Object.values(actual.reasoning)) assert.equal(value, sql[10]);
});
