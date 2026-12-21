'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const network = require('./helpers/denyExternalProviders.cjs');
const { fixture } = require('./helpers/brevo006k.cjs');
const { recover, selectHistory } = require('../scripts/reconcileEmmettBrevo.cjs');

test('006L Gregorian history preserves timestamps and rejects an invalid later match before posting', async (t) => {
  const { db, event, delivered, token, api, read } = await fixture(t);
  const sent = {
    provider_message_id: event.messageId,
    email: event.email,
    sender: event.from,
    subject: event.subject,
  };
  for (const date of [
    '2000-02-29T00:01:00.000001+05:30',
    '2024-02-29T23:59:59.1-03:30',
    '2400-02-29T16:34:09Z',
  ]) {
    const original = [
      { ...event, date },
      { ...delivered, date },
    ];
    assert.deepEqual([...selectHistory(original, sent).values()], original);
  }
  const bad = [
    '2026-02-30',
    '1900-02-29',
    '2100-02-29',
    '2023-02-29',
    '2024-04-31',
    '2024-13-01',
    '2026-01-00',
    '2026-00-01',
  ]
    .map((d) => d + 'T16:34:09Z')
    .concat(
      [
        '24:00:00Z',
        '12:60:00Z',
        '00:00:60Z',
        '16:34:09+24:00',
        '16:34:09-00:60',
        '16:34:09',
        '16:34:09Zjunk',
        '16:34:09.Z',
        '16:34:09Z\n',
      ].map((time) => '2026-02-28T' + time),
    );
  for (const date of bad) {
    const records = [event, delivered, { ...delivered, date }];
    assert.throws(() => selectHistory(records, sent), { stage: 'provider_timestamp' });
    await assert.rejects(
      recover(db, 'exec-A', token, api, async (url, opts) => {
        assert.equal(opts.method, 'GET');
        return { status: 200, json: async () => ({ events: records }) };
      }),
      { stage: 'provider_timestamp' },
    );
  }
  assert.deepEqual(await read('SELECT * FROM email_events'), []);
  assert.equal(network.attempts(), 0);
});
