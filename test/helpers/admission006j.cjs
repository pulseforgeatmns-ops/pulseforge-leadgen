'use strict';
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const http = require('node:http');
const express = require('express');
const session = require('express-session');
const PgStore = require('connect-pg-simple')(session);
const { createTrackedPostgresPool, closePostgresPool } = require('./closePostgresPool');
const { createScoutResearchApprovalRouter, CONFIRM_PATH } = require('../../routes/scoutResearchApproval');
const { hash } = require('../../services/scoutBoundedAcquisitionBudget');
const P = require('../../services/scoutQueueRecoveryPolicy');

module.exports = async (t, { q, local, batch, time }) => {
  assert.equal(local.hostname, '127.0.0.1');
  const password = randomUUID();
  await q(`ALTER TABLE users ADD COLUMN password_hash text;
 CREATE ROLE pulseforge_runtime LOGIN;
 GRANT SELECT ON ALL TABLES IN SCHEMA public TO pulseforge_runtime;
 GRANT INSERT, UPDATE ON "session" TO pulseforge_runtime;
 GRANT UPDATE(notes) ON scout_unenriched TO pulseforge_runtime;
 GRANT INSERT ON acquisition_candidate_decisions,knowledge_evidence,acquisition_outbound_events TO pulseforge_runtime`);
  await q('UPDATE users SET password_hash=$1 WHERE id=71', [
    await require('../../middleware/auth').bcrypt.hash(password, 4),
  ]);
  local.username = 'pulseforge_runtime';
  const pool = createTrackedPostgresPool({ connectionString: local.href });
  t.after(() => closePostgresPool(pool));
  const clock = (db) => async (sql, params) => {
    try {
      return await (sql.includes('FROM clock_timestamp() t')
        ? db.query(sql.replace('FROM clock_timestamp() t', 'FROM (SELECT $1::timestamptz AS t) fixture'), [
            time,
          ])
        : db.query(sql, params));
    } catch (e) {
      t.diagnostic('SQL ' + e.code + ' ' + e.message);
      throw e;
    }
  };
  const db = {
    query: clock(pool),
    async connect() {
      const client = await pool.connect();
      return { query: clock(client), release: (b) => client.release(b) };
    },
  };
  assert.equal(
    (await pool.query("SELECT has_table_privilege(current_user,'scout_unenriched','delete') allowed")).rows[0]
      .allowed,
    false,
  );
  Object.assign(process.env, P.controls, {
    RENDER_SERVICE_ID: 'srv-dbtgtp3bc2fs73f5ukr0',
    MAX_OBJECTIVE_AUTHORITY_USER_IDS: '71',
  });
  const app = express(),
    env = {};
  app.use(
    session({
      secret: randomUUID(),
      resave: false,
      saveUninitialized: false,
      store: new PgStore({ pool, pruneSessionInterval: false, disableTouch: true }),
    }),
  );
  app.post('/fixture/:tenant', (req, res) => {
    Object.assign(req.session, {
      authenticated: true,
      user: { id: 71, role: 'admin', name: 'Fictional' },
      active_client_id: Number(req.params.tenant),
    });
    res.json({});
  });
  app.use(createScoutResearchApprovalRouter({ pool: db, env }));
  const server = app.listen(0, '127.0.0.1');
  await require('node:events').once(server, 'listening');
  t.after(() => new Promise((resolve) => server.close(resolve)));
  env.APP_URL = 'http://127.0.0.1:' + server.address().port;
  const post = (path, cookie = '', body = {}) =>
    new Promise((resolve, reject) => {
      const req = http.request(
        env.APP_URL + path,
        { method: 'POST', headers: { cookie, origin: env.APP_URL, 'content-type': 'application/json' } },
        (res) => {
          let data = '';
          res
            .on('data', (b) => (data += b))
            .on('end', () => {
              try {
                resolve({
                  status: res.statusCode,
                  cookie: res.headers['set-cookie']?.[0].split(';')[0],
                  ...JSON.parse(data),
                });
              } catch (e) {
                reject(e);
              }
            });
        },
      );
      req.on('error', reject).end(JSON.stringify(body));
    });
  const login = async (id) => (await post('/fixture/' + id)).cookie;
  const a = await login(10),
    b = await login(10),
    foreign = await login(11);
  const route = '/api/v1/admin/scout-research-approval/queue-admission/';
  const packet = batch[0];
  const preview = (p, c = a) => post(route + 'preview', c, { packet: p });
  assert.equal((await preview(packet, foreign)).status, 409);
  const plan = await preview(packet);
  assert.equal(plan.status, 200, plan.error);
  const { planHash } = plan;
  assert.equal(
    planHash,
    hash({
      ...(await P.binding(pool)).keys,
      candidateId: packet.review.candidateId,
      queueHash: packet.review.queueHash,
      release: process.env.RENDER_GIT_COMMIT,
      operation: packet.operation,
      expiresAt: packet.expiresAt,
      review: packet.review,
      evidenceHash: plan.evidenceHash,
    }),
  );
  const altered = { ...packet, captures: [packet.captures[0] + '!'] };
  assert.equal((await preview(altered)).status, 409);
  const approve = (c = a, p = packet, h = planHash) => post(route + 'approve', c, { packet: p, planHash: h });
  const confirm = (pw = password) =>
    post(CONFIRM_PATH, a, { purpose: 'scout_queue_admission', planHash, password: pw });
  const step = async () => {
    const r = await confirm();
    assert.equal(r.status, 200, r.error);
    assert.equal(r.validForSeconds, 120);
    assert.equal(r.singleUse, true);
  };
  assert.equal((await confirm('bad')).status, 401);
  assert.equal((await approve()).error, 'scout_queue_confirmation');
  await step();
  assert.equal((await approve(b)).error, 'scout_queue_confirmation');
  assert.equal(
    (await approve(a, packet, (await preview(batch[1])).planHash)).error,
    'scout_queue_confirmation',
  );
  assert.equal((await approve(a, batch[1])).error, 'scout_queue_approval');
  await step();
  assert.equal((await approve(a, altered)).status, 409);
  await step();
  await q('UPDATE users SET active=false WHERE id=71');
  assert.equal((await approve()).error, 'scout_queue_operator');
  await q('UPDATE users SET active=true WHERE id=71');
  await step();
  await q(
    `UPDATE "session" SET sess=jsonb_set(sess::jsonb,'{freshConfirmation,expiresAt}','0') WHERE sess::jsonb ? 'freshConfirmation'`,
  );
  assert.equal((await approve()).error, 'scout_queue_confirmation');
  assert.equal((await q('SELECT * FROM acquisition_candidate_decisions')).length, 0);
  await step();
  const pair = await Promise.all([approve(), approve()]);
  assert.deepEqual(pair.map((r) => r.status).sort(), [200, 409], JSON.stringify(pair.map((r) => r.error)));
  assert.equal(pair.find((r) => r.status === 409).error, 'scout_queue_confirmation');
  assert.equal((await approve()).error, 'scout_queue_confirmation');
  const events = await q('SELECT event_type,payload FROM acquisition_outbound_events');
  assert.deepEqual(
    events.map((e) => e.event_type),
    ['scout_admission_approved'],
  );
  const receipt = events[0].payload;
  assert.equal(receipt.planHash, planHash);
  assert.equal(receipt.approvedBy, '71');
  assert.equal(receipt.decisionId, pair.find((r) => r.applied).decisionId);
  assert.equal((await q('SELECT * FROM api_usage_events')).length, 0);
  assert.equal((await q('SELECT * FROM prospects')).length, 0);
  assert.equal(process.env.SCOUT_P0_QUEUE_ENABLED, undefined);
  assert.equal(process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED, 'false');
  require('node:fs').writeFileSync('../admission.json', JSON.stringify(receipt), { flag: 'wx', mode: 0o600 });
};
