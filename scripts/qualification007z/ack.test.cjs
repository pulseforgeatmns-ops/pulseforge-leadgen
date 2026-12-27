'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { target } = require(process.env.PF_Y_FIXTURE);
const { setup, open, history, complete, attached, finish } = require('./probe.cjs');

test('007Z | lost acknowledgement after real COMMIT is inspected without replay', { timeout: 120000 }, async t => {
  const { f, requests: [request], pre } = await setup(t, 1);
  attached(await open(request));
  const initial = await history(f);
  complete(initial);
  const url = new URL(f.runtime.options.connectionString);
  assert.deepEqual([url.hostname, url.pathname, url.username], ['127.0.0.1','/runtime_fixture','pulseforge_runtime']);
  const { createTrackedPostgresPool, closePostgresPool } = target('./test/helpers/closePostgresPool');
  const { rebuildOperatorContext } = target('./services/operatorContext');
  const pool = createTrackedPostgresPool({ connectionString: url.href, max: 2 });
  const actions = [];
  let injected = 0, writer;
  pool.on('connect', client => {
    const original = client.query.bind(client);
    let event = false;
    client.query = function (sql, ...args) {
      const text = typeof sql === 'string' ? sql : sql.text;
      const verb = text.trim().split(/\s+/)[0].replace(/;$/, '').toUpperCase();
      const eventTable = /\boperator_context_rebuild_events\b/i.test(text);
      const writesHistory = eventTable && verb === 'INSERT';
      actions.push({ pid: client.processID, verb, eventTable, writesHistory, afterLoss: injected === 1 });
      if (writesHistory) event = true;
      const result = original(sql, ...args);
      if (verb !== 'COMMIT' || !event || injected) return result;
      event = false;
      return result.then(tag => {
        assert.equal(tag.command, 'COMMIT');
        writer = client.processID;
        injected++;
        throw Object.assign(new Error('synthetic_lost_commit_ack'), { code: 'ECONNRESET' });
      });
    };
  });
  try {
    const [caller] = await Promise.allSettled([rebuildOperatorContext({
      tenantId: '10', clientId: 10, trigger: 'manual_rebuild', metadata: { retry: false },
      pool, objectiveOpts: { pool }, cieOpts: { pool },
    })]);
    const durable = await history(f);
    f.save('commit', { actions, writer, injected, caller: caller.status, initial, durable });
    assert.equal(injected, 1);
    assert.equal(actions.filter(a => a.writesHistory).length, 1);
    assert(!actions.some(a => a.afterLoss && a.pid === writer && a.verb === 'ROLLBACK'));
    assert(actions.some(a => a.afterLoss && a.pid !== writer && a.eventTable &&
      ['SELECT','WITH'].includes(a.verb)), 'must inspect history through a different connection');
    assert.equal(pool.ending, false);
    assert.equal(pool.totalCount, pool.idleCount);
    if (caller.status === 'fulfilled') {
      assert.equal(caller.value.id, durable.contexts[0].id);
      assert.equal(caller.value.version, 2);
    } else {
      assert.match(caller.reason.message, /uncertain|unknown|acknowledg|synthetic_lost_commit_ack/i);
    }
    assert.deepEqual(durable.events[0], initial.events[0]);
    assert.equal(durable.contexts.length, 1);
    assert.equal(durable.events.length, 2);
    const [row] = durable.contexts, event = durable.events[1];
    assert.deepEqual([row.id,row.created_at,row.version,row.trigger],
      [initial.contexts[0].id,initial.contexts[0].created_at,2,'manual_rebuild']);
    assert.deepEqual([event.version,event.prior,event.xid,event.at,event.trigger], [2,1,row.xid,row.at,row.trigger]);
    assert.equal((await open(request)).version, 2);
    assert.deepEqual(await history(f), durable);
  } finally {
    // Close only this test's instrumented pool. The restricted application
    // and the fixture's independent reader stay alive through final checks.
    await closePostgresPool(pool);
  }
  await finish(f, pre);
});
