'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const network = require('./helpers/denyExternalProviders.cjs');
const { fixture, routes, email } = require('./helpers/brevo006k.cjs');

test('006L authenticated webhook recipients must agree before attribution or suppression', async (t) => {
  const { event, post, read, drain, sign, bearer, effects, protectedRows } = await fixture(t);
  const { email: omit, ...base } = event;
  const other = 'other@example.test';
  const snapshot = async () =>
    Promise.all(
      ['prospects', 'email_events', 'acquisition_mission_provider_events', 'agent_log', 'touchpoints'].map(
        (table) => read('SELECT xmin::text,* FROM ' + table + ' ORDER BY ctid'),
      ),
    );
  const initial = await snapshot(),
    authority = await protectedRows();
  const alias = ' Buyer <' + email.toUpperCase() + '> ';
  for (const route of routes) {
    for (const auth of [() => bearer, sign]) {
      for (const fields of [
        { email, recipient: other },
        { recipient: other, email },
        { email, rcpt: [email, other] },
        { to: [{ email }, { address: other }] },
        { email, to: [{ mail: email, address: other }] },
        { email, recipient: { address: [{ mail: alias }, { email: other }] } },
        { email, to: [] },
        { email, rcpt: null },
        { recipient: [email, {}] },
        { email, to: 42 },
        { email, recipient: ' ' },
        { to: alias + ', ' + other },
        { email: email + ';' + other },
        {},
      ]) {
        const body = JSON.stringify({ ...base, event: 'unsubscribed', ...fields });
        assert.equal((await post(body, auth(body), route)).status, 202);
      }
      await drain();
      assert.deepEqual(await snapshot(), initial);
      assert.deepEqual(effects, { mission: 0, signal: 0, learn: 0 });
    }
  }
  for (const route of routes) {
    for (const auth of [() => bearer, sign]) {
      for (const fields of [
        { to: alias },
        { recipient: { mail: email } },
        { email, rcpt: [alias, email], to: [{ email, address: email }] },
      ]) {
        const body = JSON.stringify({ ...base, ...fields });
        assert.equal((await post(body, auth(body), route)).status, 200);
      }
    }
  }
  await drain();
  assert.deepEqual(await read('SELECT recipient_email,client_id FROM email_events'), [
    { recipient_email: email, client_id: 10 },
  ]);
  assert.deepEqual(await protectedRows(), authority);
  assert.equal(network.attempts(), 0);
});
