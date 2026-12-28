'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { once } = require('node:events');
const { setImmediate: nextTurn } = require('node:timers/promises');
const { Pool } = require('pg');
const disposable = require('./helpers/disposablePostgres');

const environment = () => [process.env.DATABASE_URL, process.env.DATABASE_SSL];

// Observe the real cluster even when setup rejects before returning a handle.
function fixture(t) {
  const previous = environment();
  const start = disposable.startDisposablePostgres;
  let postgres, stop, calls = 0;
  t.mock.method(disposable, 'startDisposablePostgres', async (...args) => {
    postgres = await start(...args);
    stop = postgres.stop.bind(postgres);
    postgres.stop = async () => { calls++; await stop(); };
    return postgres;
  });
  const path = require.resolve('./helpers/exeterPortalHarness');
  delete require.cache[path];
  const { createExeterPortalHarness } = require(path);
  t.after(async () => {
    delete require.cache[path];
    // Reclaim the disposable cluster if the implementation under test leaked it.
    if (postgres && fs.existsSync(postgres.rootDirectory)) await stop();
  });
  return {
    open: createExeterPortalHarness,
    verify() {
      assert.equal(calls, 1);
      assert.equal(disposable.processAlive(postgres.postmasterPid), false);
      for (const file of [postgres.rootDirectory, postgres.socketDirectory, postgres.portLockPath]) {
        assert.equal(fs.existsSync(file), false);
      }
      assert.deepEqual(environment(), previous);
    },
  };
}

test('Exeter drains admitted HTTP work before shutting down its pool and closes only once', async t => {
  const f = fixture(t);
  const h = await f.open();
  assert.equal(h.pool, require('../db'));
  const cookie = await h.login('client');
  const entered = Promise.withResolvers();
  const resume = Promise.withResolvers();
  const query = h.pool.query.bind(h.pool);
  let calls = 0;
  t.mock.method(h.pool, 'query', async (...args) => {
    if (++calls === 2) entered.resolve();
    await resume.promise;
    return query(...args);
  });
  const requests = Promise.all([1, 2].map(() => h.request('/api/anchor-portal/me', { cookie })));
  await Promise.race([entered.promise, requests.then(() => assert.fail('expected live queries'))]);
  const closing = h.close();
  const draining = !h.pool.ending;
  resume.resolve();
  const [responses] = await Promise.all([requests, closing]);
  assert.ok(draining);
  assert.deepEqual(responses.map(r => r.status), [200, 200]);
  await h.close();
  f.verify();
});

test('Exeter waits for physical end, including a previously idle-evicted client', async t => {
  const f = fixture(t);
  const h = await f.open();
  const [evicted, other, last] = await Promise.all([1, 2, 3].map(() => h.pool.connect()));
  const disconnecting = Promise.withResolvers();
  const finish = Promise.withResolvers();
  const end = evicted.end.bind(evicted);
  t.mock.method(evicted, 'end', (...args) => {
    disconnecting.resolve();
    finish.promise.then(() => end(...args));
  });
  const clients = [evicted, other, last];
  const pending = new Set(clients);
  const ended = clients.map(client => {
    client.once('end', () => pending.delete(client));
    return once(client, 'end');
  });
  const stop = h.postgres.stop;
  let outstanding;
  h.postgres.stop = async () => {
    outstanding = pending.size;
    // Even the failing control must not kill the deliberately held socket.
    await Promise.all(ended);
    await stop();
  };
  evicted.release();
  await disconnecting.promise; // Actual idle eviction, with the original pool settings.
  assert.equal(h.pool.totalCount, 2);
  other.release();
  last.release();
  const closing = h.close();
  await Promise.all(ended.slice(1));
  await nextTurn();
  const bookkeepingFinished = h.pool.ended && h.pool.totalCount === 0;
  finish.resolve();
  await closing;
  assert.ok(bookkeepingFinished);
  assert.equal(outstanding, 0);
  assert.equal(pending.size, 0);
  f.verify();
});

test('Exeter interrupted setup waits for the first physical client before stopping', async t => {
  const f = fixture(t);
  const failure = new Error('interrupted setup');
  const query = Pool.prototype.query;
  let ended = false;
  t.mock.method(Pool.prototype, 'query', async function (...args) {
    this.once('connect', client => client.once('end', () => { ended = true; }));
    await query.apply(this, args);
    throw failure;
  }, { times: 1 });
  await assert.rejects(f.open(), err => err === failure);
  assert.ok(ended);
  f.verify();
});

test('Exeter propagates failed pool shutdown, restores the environment and still stops once', async t => {
  const f = fixture(t);
  const h = await f.open();
  const failure = new Error('pool shutdown failed');
  const end = h.pool.end.bind(h.pool);
  const client = await h.pool.connect();
  const closed = once(client, 'end');
  client.release();
  t.mock.method(h.pool, 'end', async () => {
    await end();
    await closed;
    throw failure;
  });
  await assert.rejects(h.close(), err => err === failure);
  await assert.rejects(h.close(), err => err === failure);
  f.verify();
});

test('Exeter preserves setup and cleanup failures even before the first connection', async t => {
  const f = fixture(t);
  const setup = new Error('before first query');
  const cleanup = new Error('empty pool shutdown failed');
  t.mock.method(Pool.prototype, 'query', async () => { throw setup; }, { times: 1 });
  const end = Pool.prototype.end;
  t.mock.method(Pool.prototype, 'end', async function () {
    assert.equal(this.totalCount, 0);
    await end.call(this);
    throw cleanup;
  });
  await assert.rejects(f.open(), err => {
    assert.ok(err instanceof AggregateError);
    assert.deepEqual(err.errors, [setup, cleanup]);
    return true;
  });
  f.verify();
});
