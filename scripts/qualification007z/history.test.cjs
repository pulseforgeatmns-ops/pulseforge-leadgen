'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { setup, open, history, finish } = require('./probe.cjs');

// Each state gets an independent database. No deletion, correction or
// retroactive repair of historical rows is needed to set up these controls.
test('007Z | unverifiable ' + process.env.PF_Z_HISTORY + ' history stays unchanged', { timeout: 120000 }, async t => {
  const kind = process.env.PF_Z_HISTORY;
  assert(['missing', 'duplicate', 'contradictory'].includes(kind));
  const { f, requests: [request], pre } = await setup(t, 1);
  await f.db.query("INSERT INTO operator_contexts(tenant_id,client_id,version,context,last_rebuild_trigger) " +
    "VALUES ('10',10,1,'{}','initial_build')");
  const count = { missing: 0, duplicate: 2, contradictory: 1 }[kind];
  for (let i = 0; i < count; i++) {
    await f.db.query('INSERT INTO operator_context_rebuild_events ' +
      '(tenant_id,client_id,trigger,version,context_version_before,rebuilt_at) ' +
      'SELECT tenant_id,client_id,last_rebuild_trigger,version,$1,last_rebuild_at FROM operator_contexts',
      [kind === 'contradictory' ? 1 : null]);
  }
  const before = await history(f);
  assert.equal(before.contexts.length, 1);
  assert.equal(before.events.length, count);
  const controls = await f.snapshot('legacy');
  const fallback = async () => {
    const result = await open(request);
    assert.deepEqual([result.http,result.hasContext,result.hasBrief,result.reviewed,result.openingReviewed],
      [200,false,false,false,false]);
    assert.deepEqual(await history(f), before);
  };
  await fallback();
  const inspected = await request('/api/v1/operator-context?rebuild=1');
  assert.deepEqual([inspected.operatorContext,inspected.sessionBrief,inspected.reviewedBeforeArrival], [null,null,false]);
  await request('/api/v1/operator-context/rebuild', {}, 500);
  await f.stop();
  await f.start();
  await f.verify('restarted');
  await fallback();
  assert.deepEqual(await f.snapshot('unrepaired', controls), controls);
  f.save('preserved', { kind, before, after: await history(f) });
  await finish(f, pre);
  assert.deepEqual(f.readTrace().filter(q => q.writes?.some(k => k.startsWith('operator_context'))), []);
});
