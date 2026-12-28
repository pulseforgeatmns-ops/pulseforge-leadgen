'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { buildLivingWorkspaceProjection } = require('../../services/livingWorkspaceProjection');

function fixture({ role = 'admin', prospects = [], unavailable = false, impersonation = false } = {}) {
  const calls = [];
  const user = { id: 73, client_id: 10, role, active: true };
  const req = { authenticatedUser: user, session: { active_client_id: 10 },
    query: {}, impersonation: { active: impersonation } };
  const pool = {
    async query(sql, params) {
      assert.match(sql, /^\s*SELECT\b/i);
      calls.push(sql);
      if (sql.includes('FROM clients')) return { rows: [{ id: 10 }] };
      if (sql.includes('FROM prospects')) {
        assert.match(sql, /LEFT JOIN companies c ON c.id = p.company_id AND c.client_id = p.client_id/);
        assert.match(sql, /ORDER BY p.created_at DESC, p.id\s+LIMIT \$2/);
        assert.deepEqual(params, [10, 25]);
        if (unavailable) throw Object.assign(new Error('missing source'), { code: '42P01' });
        return { rows: prospects };
      }
      return { rows: [] };
    },
  };
  return { req, pool, calls };
}

const prospect = (id, company, name = 'Shared name') => ({
  id, client_id: 10, company_id: company, related_company_id: company,
  related_company_client_id: 10, related_company_name: name,
});

test('company projection keeps v1 objects and exact tenant references under each existing internal read role', async () => {
  for (const role of ['admin', 'manager', 'viewer']) {
    const runner = fixture({ role, prospects: [
      prospect('p1', 'c1'), prospect('p2', 'c1'), prospect('p3', 'c2'),
      prospect('p4', null), prospect('p5', 'c3', ' '),
    ] });
    const result = await buildLivingWorkspaceProjection(runner);
    assert.equal(result.version, 'living_workspace_projection.v1');
    assert.deepEqual(result.objects.map(o => o.id), ['p1', 'p2', 'p3', 'p4', 'p5'].map(id => '10:prospect:' + id));
    assert.deepEqual(result.relatedCompanies, ['c1', 'c2'].map(recordId => ({
      id: '10:company:' + recordId, type: 'company', tenantId: '10', name: 'Shared name',
      source: { system: 'prospect_workspace', recordId, provenance: 'stored_record' },
    })));
    assert.deepEqual(result.objects[3].related, []);
    assert.deepEqual(result.objects[3].missing, ['company']);
    assert.deepEqual(result.objects[4].related, [{ id: '10:company:c3', type: 'company' }]);
    assert.equal(runner.calls.filter(sql => sql.includes('FROM prospects')).length, 1);
  }
});

test('client, impersonation and unavailable prospect source cannot expose derived company details', async () => {
  const client = fixture({ role: 'client', prospects: [prospect('p1', 'c1')] });
  assert.equal((await buildLivingWorkspaceProjection(client)).relatedCompanies, undefined);
  assert.ok(client.calls.every(sql => !sql.includes('FROM prospects')));
  const unavailable = await buildLivingWorkspaceProjection(fixture({ unavailable: true }));
  assert.deepEqual(unavailable.sources.prospects, { status: 'unavailable', reason: 'source_schema_unavailable' });
  assert.equal(unavailable.relatedCompanies, undefined);
  assert.deepEqual(unavailable.objects, []);
  await assert.rejects(buildLivingWorkspaceProjection(fixture({ impersonation: true })), { status: 403 });
});

test('missing, foreign or inconsistent joined identity rejects the entire projection', async () => {
  for (const override of [
    { related_company_id: null },
    { related_company_client_id: 1 },
    { related_company_id: 'different' },
  ]) {
    const damaged = { ...prospect('p2', 'c2'), ...override };
    await assert.rejects(buildLivingWorkspaceProjection(fixture({
      prospects: [prospect('p1', 'c1'), damaged],
    })), { status: 403 });
  }
});
