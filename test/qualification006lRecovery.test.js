'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const network = require('./helpers/denyExternalProviders.cjs');
const { fixture, email } = require('./helpers/brevo006k.cjs');
const { recover } = require('../scripts/reconcileEmmettBrevo.cjs');

test('006L receipt barriers prevent stale recovery; the residual transport race is idempotent', async (t) => {
  const {
    db,
    owner,
    pool,
    post,
    read,
    event,
    delivered,
    token,
    api,
    drain,
    effects,
    protectedRows,
    receipt,
  } = await fixture(t);
  const history = { status: 200, json: async () => ({ events: [event, delivered] }) };
  let active = 0;
  const tracked = {
    connect: async () => {
      const client = await db.connect();
      active++;
      return {
        ...client,
        release() {
          active--;
          client.release();
        },
      };
    },
  };
  const run = (handler) =>
    recover(tracked, 'exec-A', token, api, async (url, opts) => {
      assert.equal(active, 0);
      return handler(opts);
    });
  for (const [change, reset, stage] of [
    [
      "UPDATE acquisition_outbound_programs SET mode='active'",
      "UPDATE acquisition_outbound_programs SET mode='paused'",
      'exact_receipt',
    ],
    [
      "UPDATE acquisition_outbound_events SET payload=jsonb_set(payload,'{scope,contentDigest}','\"changed\"') WHERE event_type='emmett_exact_approved'",
      "UPDATE acquisition_outbound_events SET payload=jsonb_set(payload,'{scope,contentDigest}','\"copy\"') WHERE event_type='emmett_exact_approved'",
      'receipt_changed',
    ],
    [
      "UPDATE acquisition_mission_outbound_executions SET execution_identity='changed' WHERE id='exec-A'",
      "UPDATE acquisition_mission_outbound_executions SET execution_identity='identity-A' WHERE id='exec-A'",
      'receipt_changed',
    ],
  ]) {
    await assert.rejects(
      run(async (opts) => {
        assert.equal(opts.method, 'GET');
        assert.equal((await owner.query(change)).rowCount, 1);
        return history;
      }),
      { stage },
    );
    await owner.query(reset);
  }
  const before = await protectedRows();
  const attempts = [];
  const result = await run(async (opts) => {
    if (opts.method === 'GET') return history;
    attempts.push(JSON.parse(opts.body).event);
    // Live acceptance wins after the final read. The in-flight post is a duplicate.
    assert.equal((await post(event)).status, 200);
    const response = await post(opts.body, opts.headers);
    assert.equal((await response.json()).duplicate, true);
    // Live delivery before the next read must suppress its transport entirely.
    assert.equal((await post(delivered)).status, 200);
    return response;
  });
  assert.deepEqual(attempts, ['requests']);
  await run((opts) => {
    assert.equal(opts.method, 'GET');
    return history;
  });
  await drain();
  assert.equal(active, 0);
  assert.equal(result.linkedDeliveries, 1);
  assert.deepEqual(effects, { mission: 2, signal: 2, learn: 2 });
  assert.deepEqual(await protectedRows(), before);
  const { messageLifecycle, buildInboxSnapshot } = require('../services/emmettOutboundSnapshot');
  const r = await receipt();
  assert.deepEqual([r.attempts, r.canonicalSends, r.events.accepted, r.events.delivered], [1, 1, 1, 1]);
  assert.deepEqual(await messageLifecycle(pool, 10, email, 'A'), r.events);
  const { lifecycle: l } = await buildInboxSnapshot(10, { pool, strictReadOnly: true, skipEnsure: true });
  assert.deepEqual([l.uniqueSends, l.providerAccepted, l.delivered], [1, 1, 1]);
  assert.deepEqual(
    await read(`SELECT count(distinct a.execution_identity)::int attempts,
 count(distinct a.id)::int sends, array_agg(p.event_type ORDER BY p.event_type) events
 FROM acquisition_mission_outbound_executions a JOIN acquisition_mission_provider_events p
 ON p.execution_record_id=a.id AND p.tenant_id=a.tenant_id AND p.provider_message_id=a.provider_message_id
 WHERE a.id='exec-A' AND a.attempted_at IS NOT NULL AND a.status='sent'`),
    [{ attempts: 1, sends: 1, events: ['delivered', 'sent'] }],
  );
  assert.equal(network.attempts(), 0);
});
