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

const { login, seed, counts, readAll } = require('./http.cjs');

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
