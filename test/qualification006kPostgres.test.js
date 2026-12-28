'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const network = require('./helpers/denyExternalProviders.cjs');
const { fixture, routes, email, root } = require('./helpers/brevo006k.cjs');
const { probe, selectHistory, recover } = require('../scripts/reconcileEmmettBrevo.cjs');

test('006K authenticated callbacks, atomic attribution, history and populated replay', async (t) => {
  const f = await fixture(t);
  const {
    pool,
    owner,
    read,
    crm,
    post,
    event,
    delivered,
    token,
    secret,
    api,
    bearer,
    sign,
    db,
    drain,
    effects,
    receipt,
    protectedRows,
  } = f;
  const { messageLifecycle, buildInboxSnapshot } = require('../services/emmettOutboundSnapshot');
  const before = await protectedRows();
  const counts = async () =>
    (
      await read(`SELECT (SELECT count(*)::int FROM email_events) email,
 (SELECT count(*)::int FROM acquisition_mission_provider_events) canonical,
 (SELECT count(*)::int FROM agent_log WHERE action='brevo_event_received') logs`)
    )[0];
  const zero = { email: 0, canonical: 0, logs: 0 };
  const base = 'https://pulseforge-api-migration.onrender.com';
  const relay = async (url, opts) => {
    assert.equal(opts.redirect, 'error');
    assert.equal(opts.method, 'POST');
    const route = routes.find((r) => url === base + r);
    assert.ok(route);
    assert.equal(opts.headers['api-key'], undefined);
    return post(opts.body, opts.headers, route);
  };
  const body = JSON.stringify(event, null, 2);
  for (const route of routes) {
    for (const headers of [
      {},
      { authorization: 'Basic ' + token },
      { authorization: [bearer.authorization, bearer.authorization] },
      { ...bearer, ...sign(body) },
      { 'x-brevo-signature': 'bad' },
      { authorization: 'Bearer ' + secret },
    ]) {
      assert.equal((await post(body, headers, route)).status, 401);
    }
    assert.equal((await post(body + ' ', sign(body), route)).status, 401);
    assert.equal((await post('{}', { ...sign('{}'), 'x-pulseforge-webhook-check': '1' }, route)).status, 204);
    for (const h of [bearer, sign(body)]) {
      const bad = { ...event, messageId: 'not-real' };
      assert.equal((await post(bad, h === bearer ? h : sign(JSON.stringify(bad)), route)).status, 202);
    }
  }
  assert.deepEqual(
    Object.values(await probe(token, relay)),
    routes.map(() => ({ missing: 401, authenticated: 204 })),
  );
  await assert.rejects(
    probe(token, async () => ({ status: 302 })),
    { stage: 'missing_auth_not_denied' },
  );
  for (const patch of [
    { messageId: null },
    { messageId: 'shared' },
    { email: 'other@example.test' },
    { tenantId: 11 },
    { client_id: 10, metadata: { tenantId: 11 } },
    { tags: ['mission:other'] },
    { tags: ['revision:wrong'] },
    { tags: ['prospect:' + crm] },
  ])
    assert.equal((await post({ ...event, ...patch })).status, 202);
  await drain();
  assert.deepEqual(await counts(), zero);
  assert.deepEqual(effects, { mission: 0, signal: 0, learn: 0 });
  const sent = { provider_message_id: 'A', email, subject: event.subject, sender: event.from };
  for (const edit of [
    { date: 'bad' },
    { date: '2026-12-15T12:00:00' },
    { ts: 1234 },
    { subject: 'wrong' },
    { from: 'other@example.test' },
    { campaignId: 1 },
    { template_id: 2 },
  ]) {
    assert.throws(() => selectHistory([event, { ...delivered, ...edit }], sent), {
      stage: edit.date || edit.ts ? 'provider_timestamp' : 'provider_attribution',
    });
  }
  assert.throws(() => selectHistory([event], sent), { stage: 'provider_evidence_incomplete' });
  assert.throws(() => selectHistory(Array(100).fill(event), sent), { stage: 'incomplete_history' });
  const history = [event, delivered, delivered, { ...event, messageId: 'other' }];
  let posts = [];
  const transport = async (url, opts) => {
    if (opts.method === 'GET') {
      assert.equal(url.origin + url.pathname, 'https://api.brevo.com/v3/smtp/statistics/events');
      assert.equal(url.searchParams.get('messageId'), event.messageId);
      assert.equal(url.searchParams.get('email'), email);
      assert.equal(opts.redirect, 'error');
      assert.ok(opts.headers['api-key'] === api && !opts.headers.authorization);
      return { status: 200, json: async () => ({ events: history }) };
    }
    posts.push(JSON.parse(opts.body));
    return relay(url, opts);
  };
  const run = (request = transport) => recover(db, 'exec-A', token, api, request);
  await assert.rejects(recover(db, 'exec-B', token, api, transport), { stage: 'exact_receipt' });
  await assert.rejects(recover(db, 'exec-A', token, token, transport), { stage: 'provider_credential' });
  await assert.rejects(
    run(async () => ({ status: 307 })),
    { stage: 'provider_history' },
  );
  await assert.rejects(
    run(async (u, o) => (o.method === 'POST' ? { status: 302 } : transport(u, o))),
    { stage: 'ingestion' },
  );
  assert.deepEqual(await counts(), zero);
  assert.equal((await receipt()).delivery, 'pending');
  // Fail inside the same database transaction after the email insert.
  await owner.query(`CREATE FUNCTION reject_link() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'synthetic failure'; END $$;
 CREATE TRIGGER reject_link BEFORE INSERT ON acquisition_mission_provider_events FOR EACH ROW EXECUTE FUNCTION reject_link()`);
  assert.equal((await post(body, sign(body))).status, 503);
  await drain();
  assert.deepEqual(await counts(), zero);
  assert.equal(effects.signal, 0);
  await owner.query('DROP TRIGGER reject_link ON acquisition_mission_provider_events');
  // Hold COMMIT until an independent observer verifies invisibility.
  const reached = Promise.withResolvers(),
    resume = Promise.withResolvers();
  const connect = pool.connect.bind(pool);
  const gate = t.mock.method(pool, 'connect', async () => {
    const c = await connect();
    return {
      release: () => c.release(),
      async query(sql, args) {
        if (sql === 'COMMIT') {
          reached.resolve();
          await resume.promise;
        }
        return c.query(sql, args);
      },
    };
  });
  let completed = false;
  const retry = post(body, sign(body), routes[1]).then((r) => {
    completed = true;
    return r;
  });
  await Promise.race([reached.promise, retry.then((r) => assert.fail('early HTTP ' + r.status))]);
  try {
    assert.equal(completed, false);
    assert.deepEqual(await counts(), zero);
  } finally {
    resume.resolve();
  }
  assert.equal((await retry).status, 200);
  gate.mock.restore();
  assert.deepEqual(await counts(), { email: 1, canonical: 1, logs: 1 });
  await drain();
  assert.deepEqual(effects, { mission: 1, signal: 1, learn: 1 });
  const first = await receipt();
  assert.equal(first.events.accepted, 1);
  assert.equal(first.delivery, 'pending');
  const result = await run();
  assert.deepEqual(posts, [delivered]);
  assert.equal(result.linkedDeliveries, 1);
  assert.equal(result.deliveredAt, delivered.date);
  await drain();
  const settled = await counts();
  assert.deepEqual(settled, { email: 2, canonical: 2, logs: 2 });
  const linked = await read(
    `SELECT e.event_type,e.event_at,e.raw_payload,p.raw_event_type,p.occurred_at
 FROM email_events e JOIN acquisition_mission_provider_events p ON p.tenant_id=e.client_id::text AND p.provider_message_id=e.brevo_message_id AND p.event_type=e.event_type
 WHERE e.prospect_id=$1 AND e.recipient_email=$2 AND p.execution_record_id='exec-A' AND p.mission_id='mission-A'
 AND p.prepared_artifact_revision='rev-A' AND p.prospect_id='candidate-A' ORDER BY e.event_at`,
    [crm, email],
  );
  assert.deepEqual(
    linked.map((x) => x.event_type),
    ['sent', 'delivered'],
  );
  for (const [index, item] of [event, delivered].entries()) {
    const row = linked[index];
    assert.equal(row.raw_event_type, item.event);
    assert.equal(row.raw_payload.event, item.event);
    assert.equal(row.event_at.toISOString(), item.date);
    assert.equal(row.occurred_at.toISOString(), item.date);
  }
  const snapshot = await buildInboxSnapshot(10, { pool, strictReadOnly: true, skipEnsure: true });
  assert.deepEqual(
    [snapshot.lifecycle.uniqueSends, snapshot.lifecycle.providerAccepted, snapshot.lifecycle.delivered],
    [1, 1, 1],
  );
  const expected = await receipt();
  assert.deepEqual(
    [
      expected.canonicalSends,
      expected.attempts,
      expected.events.sends,
      expected.events.accepted,
      expected.events.delivered,
    ],
    [1, 1, 1, 1, 1],
  );
  assert.equal(expected.authority, 'consumed');
  assert.equal(expected.programMode, 'paused');
  assert.equal(expected.retryAllowed, false);
  assert.equal(expected.delivery, 'delivered');
  assert.deepEqual(await messageLifecycle(pool, 10, email, 'A'), expected.events);
  posts = [];
  await run();
  assert.equal(posts.length, 0);
  const sequence =
    process.env.PF_006K_ROUND === '1' ? [root, require('node:path').resolve(root, '../F'), root] : [root];
  for (const dir of sequence) {
    const app = await f.build(dir);
    const responses = await Promise.all(
      routes.flatMap((route) =>
        [event, delivered].map((r, i) => app.post(r, i ? sign(JSON.stringify(r)) : bearer, route)),
      ),
    );
    for (const response of responses) {
      assert.equal(response.status, 200);
      assert.equal((await response.json()).duplicate, true);
    }
    await drain();
    assert.deepEqual(await counts(), settled);
    assert.deepEqual(effects, { mission: 2, signal: 2, learn: 2 });
    const current = await app.receipt();
    assert.deepEqual({ ...current, observed: null }, { ...expected, observed: null });
    assert.deepEqual(await protectedRows(), before);
  }
  if (sequence.length === 3) t.diagnostic('PASS authenticated callback C-F-C');
  for (const msg of ['B', 'C', 'legacy']) {
    assert.equal((await post({ ...delivered, messageId: msg })).status, 200);
  }
  await drain();
  assert.deepEqual(await counts(), { email: 5, canonical: 4, logs: 5 });
  assert.equal((await messageLifecycle(pool, 10, email, 'C')).delivered, 0);
  assert.equal((await messageLifecycle(pool, 11, email, 'C')).delivered, 1);
  assert.equal((await messageLifecycle(pool, 10, email, 'B')).delivered, 1);
  assert.equal((await messageLifecycle(pool, 11, email, 'A')).sends, 0);
  assert.equal((await post({ ...event, event: 'unsubscribed' })).status, 200);
  await drain();
  assert.deepEqual(await read('SELECT client_id,do_not_contact FROM prospects ORDER BY client_id'), [
    { client_id: 10, do_not_contact: true },
    { client_id: 11, do_not_contact: false },
  ]);
  assert.deepEqual(await protectedRows(), before);
  assert.equal(network.attempts(), 0);
});
