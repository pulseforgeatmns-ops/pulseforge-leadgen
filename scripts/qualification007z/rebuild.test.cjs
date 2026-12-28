'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { target } = require(process.env.PF_Y_FIXTURE);
const { setup, open, history, complete, attached, finish } = require('./probe.cjs');
const { login, openPath, envelope } = target('./scripts/qualification007y/http.cjs');
const { blocked } = require('./locks.cjs');
const url = '/api/v1/operator-context/rebuild';

test('007Z | legitimate rebuilds serialize without blocking an independent tenant', { timeout: 120000 }, async t => {
  const { f, requests: [a, b] } = await setup(t, 2);
  const other = await login(f);
  const limited = await login(f, true);
  await other('/api/v1/command-deck');
  const pre = await f.snapshot('before-authorized-actions');
  await limited(url, { client_id: 10 }, 403);
  assert.deepEqual(await history(f), { contexts: [], events: [] });
  attached(await open(a));
  const initial = await history(f);
  complete(initial);
  attached(await open(b));
  assert.deepEqual(await history(f), initial);
  const gate = await f.db.connect();
  let pending;
  try {
    await gate.query('BEGIN');
    const lock = await gate.query("SELECT id FROM operator_contexts WHERE tenant_id='10' AND client_id=10 FOR UPDATE");
    assert.deepEqual(lock.rows, [{ id: initial.contexts[0].id }]);
    pending = Promise.allSettled([a(url, { metadata: { name: 'first' } }), b(url, { metadata: { name: 'second' } })]);
    await blocked(f, gate, 2, 'same-tenant-rebuild-waiters');
    const unrelated = await other(openPath, envelope(1));
    assert.equal(unrelated.operatorContext.version, 1);
    const during = await history(f);
    assert.deepEqual(during.contexts.map(c => [c.tenant_id,c.client_id,c.version]), [['1',1,1],['10',10,1]]);
    assert.deepEqual(during.contexts[1], initial.contexts[0]);
    assert.deepEqual(during.events.map(e => [e.tenant_id,e.version,e.prior]), [['1',1,null],['10',1,null]]);
    assert.equal(during.contexts[0].xid, during.events[0].xid);
  } finally {
    try { await gate.query('ROLLBACK'); } finally { gate.release(); }
  }
  const versions = (await pending).map(r => {
    if (r.status === 'rejected') throw r.reason;
    assert.equal(r.value.operatorContext.version, r.value.sessionBrief.contextVersion);
    return r.value.operatorContext.version;
  });
  assert.deepEqual(versions.sort(), [2, 3]);
  // Invoke the established scheduled hook, with every source confined to
  // the synthetic restricted pool. Wait for evidence rather than a timer.
  const pool = f.runtime;
  const events = target('./services/operatorContextEvents');
  events.onMissionCompleted(10, { name: 'event' }, { pool, objectiveOpts: { pool }, cieOpts: { pool } });
  const deadline = Date.now() + 15000;
  let state;
  do {
    state = await history(f);
  } while (state.events.length < 5 && Date.now() < deadline);
  f.save('rebuilt', state);
  assert.deepEqual(state.contexts.map(c => [c.tenant_id,c.version]), [['1',1],['10',4]]);
  const row = state.contexts[1];
  assert.equal(row.id, initial.contexts[0].id);
  assert.equal(row.created_at, initial.contexts[0].created_at);
  assert.equal(row.transient, false);
  const timeline = state.events.filter(e => e.tenant_id === '10');
  assert.deepEqual(timeline[0], initial.events[0]);
  assert.deepEqual(timeline.map(e => [e.client_id,e.version,e.prior,e.trigger]), [
    [10,1,null,'initial_build'], [10,2,1,'manual_rebuild'], [10,3,2,'manual_rebuild'], [10,4,3,'mission_completed'],
  ]);
  assert.equal(new Set(timeline.map(e => e.xid)).size, 4);
  assert.equal(row.xid, timeline.at(-1).xid);
  assert.equal(row.at, timeline.at(-1).at);
  const names = await pool.query("SELECT metadata->>'name' AS name FROM operator_context_rebuild_events " +
    "WHERE tenant_id='10' AND client_id=10 AND version>1 ORDER BY name");
  assert.deepEqual(names.rows.map(r => r.name), ['event','first','second']);
  assert.equal((await open(a)).version, 4);
  assert.deepEqual(await history(f), state);
  await finish(f, pre);
});
