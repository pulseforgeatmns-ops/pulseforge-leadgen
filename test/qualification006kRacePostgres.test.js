'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const network = require('./helpers/denyExternalProviders.cjs');
const { fixture, routes } = require('./helpers/brevo006k.cjs');
const { recover } = require('../scripts/reconcileEmmettBrevo.cjs');

test('006K reversed history, interrupted reconciliation and concurrent callback replay', async (t) => {
  const { event, delivered, post, db, token, api, read, effects, drain, receipt, protectedRows } =
    await fixture(t);
  const original = await protectedRows();
  const posted = [];
  const records = [delivered, event];
  let interrupt = true;
  const transport = async (url, opts) => {
    assert.equal(opts.redirect, 'error');
    if (opts.method === 'GET') return { status: 200, json: async () => ({ events: records }) };
    assert.equal(url, 'https://pulseforge-api-migration.onrender.com' + routes[0]);
    if (interrupt && posted.length === 1) throw Error('synthetic interruption');
    posted.push(JSON.parse(opts.body));
    return post(opts.body, opts.headers);
  };
  const run = () => recover(db, 'exec-A', token, api, transport);
  await assert.rejects(run(), /synthetic interruption/);
  await drain();
  assert.deepEqual(posted, [delivered]);
  const first = await receipt();
  assert.equal(first.events.delivered, 1);
  assert.equal(first.events.accepted, 0);
  assert.equal(first.canonicalSends, 1);
  assert.equal(first.retryAllowed, false);
  interrupt = false;
  assert.equal((await run()).linkedDeliveries, 1);
  assert.deepEqual(posted, records);
  const repeated = await Promise.all(
    Array.from({ length: 6 }, (_, i) => post({ ...delivered, uuid: 'repeat-' + i })),
  );
  for (const r of repeated) {
    assert.equal(r.status, 200);
    assert.equal((await r.json()).duplicate, true);
  }
  await run();
  await drain();
  assert.deepEqual(posted, records);
  assert.deepEqual(effects, { mission: 2, signal: 2, learn: 2 });
  assert.equal((await read('SELECT * FROM email_events')).length, 2);
  assert.equal((await read('SELECT * FROM acquisition_mission_provider_events')).length, 2);
  // Race first delivery on an independent message, not just replay of a settled one.
  const race = await Promise.all(
    Array.from({ length: 6 }, (_, i) => post({ ...delivered, messageId: 'B', uuid: 'race-' + i })),
  );
  const bodies = await Promise.all(
    race.map((r) => {
      assert.equal(r.status, 200);
      return r.json();
    }),
  );
  assert.equal(bodies.filter((b) => !b.duplicate).length, 1);
  await drain();
  assert.deepEqual(effects, { mission: 3, signal: 3, learn: 3 });
  assert.equal(
    (await read("SELECT * FROM acquisition_mission_provider_events WHERE execution_record_id='exec-B'"))
      .length,
    1,
  );
  assert.deepEqual(await protectedRows(), original);
  assert.equal(network.attempts(), 0);
});
