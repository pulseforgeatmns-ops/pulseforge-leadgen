'use strict';
// Required outcomes. A failure is a release finding, not a new allowed baseline.
const test = require('node:test');
const assert = require('node:assert/strict');
const network = require('./helpers/denyExternalProviders.cjs');
const { fixture, routes } = require('./helpers/brevo006k.cjs');
const { recover, selectHistory } = require('../scripts/reconcileEmmettBrevo.cjs');

test('006K strict attribution and missing-only recovery contracts', async (t) => {
  const { event, delivered, post, db, token, api, read, effects, drain, protectedRows } = await fixture(t);
  const before = await protectedRows();
  await t.test('a live delivery committed before history returns is not posted a second time', async () => {
    const posted = [];
    const result = await recover(db, 'exec-A', token, api, async (url, opts) => {
      assert.equal(opts.redirect, 'error');
      if (opts.method === 'GET') {
        assert.equal((await post(delivered)).status, 200);
        await drain();
        assert.equal(
          (await read("SELECT * FROM acquisition_mission_provider_events WHERE event_type='delivered'"))
            .length,
          1,
        );
        return { status: 200, json: async () => ({ events: [event, delivered] }) };
      }
      assert.equal(url, 'https://pulseforge-api-migration.onrender.com' + routes[0]);
      posted.push(JSON.parse(opts.body).event);
      return post(opts.body, opts.headers);
    });
    await drain();
    assert.equal(result.linkedDeliveries, 1);
    assert.equal(result.receipt.canonicalSends, 1);
    assert.deepEqual(effects, { mission: 2, signal: 2, learn: 2 });
    assert.deepEqual(await protectedRows(), before);
    assert.deepEqual(posted, ['requests']);
  });
  await t.test('a matching email and contradictory recipient must be unassigned on both routes', async () => {
    const attempts = [];
    for (const [i, route] of routes.entries()) {
      const reply = await post(
        { ...delivered, messageId: i ? 'C' : 'B', recipient: 'different@example.test' },
        undefined,
        route,
      );
      await drain();
      const count = async (table) =>
        (
          await read(
            'SELECT * FROM ' +
              table +
              ' WHERE ' +
              (table === 'email_events' ? 'brevo_message_id' : 'provider_message_id') +
              '=$1',
            [i ? '<C>' : '<B>'],
          )
        ).length;
      attempts.push([
        reply.status,
        await count('email_events'),
        await count('acquisition_mission_provider_events'),
      ]);
    }
    assert.deepEqual(attempts, [
      [202, 0, 0],
      [202, 0, 0],
    ]);
  });
  await t.test('calendar-invalid provider dates cannot be normalized into receipt evidence', () => {
    assert.throws(
      () =>
        selectHistory([event, { ...delivered, date: '2026-02-30T16:34:09Z' }], {
          provider_message_id: event.messageId,
          email: event.email,
          sender: event.from,
          subject: event.subject,
        }),
      { stage: 'provider_timestamp' },
    );
  });
  assert.equal(network.attempts(), 0);
});
