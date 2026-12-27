'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { target } = require(process.env.PF_Y_FIXTURE);
const { setup, open, history, complete, attached, finish } = require('./probe.cjs');
const { blocked, waitFor } = require('./locks.cjs');
const rebuild = '/api/v1/operator-context/rebuild';

test('007Z | initial insert, process loss and failed update leave the prior pair intact', { timeout: 120000 }, async t => {
  const { f, requests: [request], pre } = await setup(t, 1);
  await f.db.query('ALTER TABLE operator_contexts ADD CONSTRAINT z_no_insert CHECK (client_id <> 10)');
  try {
    const generic = await open(request);
    assert.deepEqual([generic.hasContext,generic.hasBrief,generic.reviewed], [false,false,false]);
    assert.deepEqual(await history(f), { contexts: [], events: [] });
  } finally {
    await f.db.query('ALTER TABLE operator_contexts DROP CONSTRAINT z_no_insert');
  }
  const gate = await f.db.connect();
  let interrupted, pid;
  try {
    await gate.query('BEGIN');
    await gate.query('LOCK TABLE operator_context_rebuild_events IN SHARE MODE NOWAIT');
    interrupted = Promise.allSettled([open(request)]);
    const rows = await blocked(f, gate, 1, 'blocked-after-upsert', r => r.event_insert && r.xid !== null);
    pid = rows.find(r => r.event_insert && r.kind === 'Lock').pid;
    assert.deepEqual(await history(f), { contexts: [], events: [] });
    // Terminate only this fixture's own application process. Do not release
    // the gate while the request can still send COMMIT.
    await f.stop();
  } finally {
    try { await gate.query('ROLLBACK'); } finally { gate.release(); }
  }
  assert.equal((await interrupted)[0].status, 'rejected');
  await waitFor(f, 'writer-exited', rows => !rows.some(r => r.pid === pid));
  assert.deepEqual(await history(f), { contexts: [], events: [] });
  await f.start();
  await f.verify('after-restart');
  attached(await open(request));
  const initial = await history(f);
  complete(initial);
  await f.db.query('ALTER TABLE operator_context_rebuild_events ADD CONSTRAINT z_no_update ' +
    'CHECK (client_id <> 10 OR version < 2)');
  try {
    const response = await request(rebuild, { metadata: { step: 'refused' } }, 500);
    assert.equal(response.error, 'operator_context_rebuild_failed');
    assert.deepEqual(await history(f), initial);
    attached(await open(request));
    assert.deepEqual(await history(f), initial);
  } finally {
    await f.db.query('ALTER TABLE operator_context_rebuild_events DROP CONSTRAINT z_no_update');
  }
  const accepted = await request(rebuild, { metadata: { step: 'retry' } });
  assert.equal(accepted.operatorContext.version, 2);
  const retry = await history(f);
  f.save('recovery', { initial, retry });
  assert.equal(retry.contexts.length, 1);
  const [row] = retry.contexts;
  assert.deepEqual([row.id, row.created_at, row.version, row.trigger],
    [initial.contexts[0].id, initial.contexts[0].created_at, 2, 'manual_rebuild']);
  assert.equal(retry.events.length, 2);
  assert.deepEqual(retry.events[0], initial.events[0]);
  const event = retry.events[1];
  assert.deepEqual([event.tenant_id,event.client_id,event.version,event.prior,event.trigger,event.xid,event.at],
    ['10',10,2,1,'manual_rebuild',row.xid,row.at]);
  assert.equal((await open(request)).version, 2);
  assert.deepEqual(await history(f), retry);
  const errors = await finish(f, pre, 'operator_context_rebuild_events');
  assert.deepEqual(errors.filter(q => q.sqlstate === '23514').map(q => [q.route,q.targets]), [
    ['POST /api/v1/max/workspace/open',['operator_contexts']],
    ['POST ' + rebuild,['operator_context_rebuild_events']],
  ]);
});
