'use strict';
const assert = require('node:assert/strict');
const { randomUUID, randomBytes, createHmac } = require('node:crypto');
const http = require('node:http');
const path = require('node:path');
const { createRequire } = require('node:module');
const express = require('express');
const { AsyncLocalStorage } = require('node:async_hooks');
const { startDisposablePostgres } = require('./disposablePostgres');
const { createTrackedPostgresPool, closePostgresPool, closePostgresFixture } = require('./closePostgresPool');
const { hash } = require('../../packages/acquisition-mission/DailyOutboundPolicy');
const email = 'buyer@example.test';
const routes = ['/api/webhooks/brevo', '/webhooks/brevo'];
const root = path.resolve(__dirname, '../..');
const approved = 'b365b6af54d84f9ff0e4f5c3a2bd644dc73a632013e90263fd5cb39e90b131b2';

async function fixture(t) {
  const pg = await startDisposablePostgres('callback-006k-');
  const url = new URL(pg.connectionString);
  assert.equal(url.hostname, '127.0.0.1');
  const owner = createTrackedPostgresPool({ connectionString: url.href });
  const cleanup = [];
  t.after(async () => {
    try {
      for (const fn of cleanup.reverse()) await fn();
    } finally {
      await closePostgresFixture(owner, pg);
    }
  });
  const read = async (sql, args) => (await owner.query(sql, args)).rows;
  assert.match((await read('SHOW server_version'))[0].server_version, /^18\.7\b/);
  const crm = randomUUID(),
    second = randomUUID();
  const at = new Date(Date.now() - 60000).toISOString();
  const event = {
    messageId: '<A>',
    email,
    subject: 'Approved',
    from: 'sender@sender.test',
    date: at,
    event: 'requests',
  };
  const delivered = { ...event, event: 'delivered', date: new Date(Date.parse(at) + 3100).toISOString() };
  await require('../../services/acquisitionMissionOutboundPersistence').ensureOutboundExecutionSchema(owner);
  await owner.query(`
 CREATE TABLE clients(id int PRIMARY KEY,sending_domain text,sender_email text,created_at timestamptz DEFAULT now(),warmup_start_date date,autosend_enabled boolean DEFAULT false,vertical_tiers jsonb);
 INSERT INTO clients(id,sending_domain,sender_email) VALUES(10,'sender.test','sender@sender.test'),(11,'sender.test','other@sender.test');
 CREATE TABLE companies(id uuid,client_id int,name text);
 CREATE TABLE prospects(id uuid PRIMARY KEY,client_id int,email text,vertical text,first_name text,last_name text,company_id uuid,status text,icp_score int,notes text,do_not_contact boolean DEFAULT false,updated_at timestamptz);
 CREATE TABLE touchpoints(prospect_id uuid,channel text,action_type text,content_summary text,outcome jsonb,sentiment text,external_ref text,client_id int);
 CREATE TABLE agent_log(agent_name text,action text,prospect_id uuid,payload jsonb,status text,ran_at timestamptz,client_id int);
 CREATE TABLE email_events(id bigserial PRIMARY KEY,event_id text UNIQUE,client_id int,prospect_id uuid REFERENCES prospects(id),sending_domain text,recipient_email text,event_type text,subject_line text,sequence text,step int,brevo_message_id text,raw_payload jsonb,event_at timestamptz);
 CREATE TABLE acquisition_outbound_programs(id text,tenant_id text,policy jsonb,mode text);
 CREATE TABLE acquisition_outbound_envelopes(id text,tenant_id text,program_id text,approval_id text,mission_id text,revision text);
 CREATE TABLE acquisition_outbound_items(tenant_id text,candidate_id text,prospect_id text,provider_message_id text,email text,status text,id text,envelope_id text,attempted_at timestamptz);
 CREATE TABLE acquisition_outbound_events(id text,tenant_id text,event_type text,program_id text,payload jsonb);
 INSERT INTO acquisition_outbound_programs VALUES('p','10','{}','paused');
 INSERT INTO acquisition_outbound_envelopes VALUES('e','10','p','approval','mission-A','rev-A');
 CREATE ROLE webhook_runtime LOGIN;
 GRANT USAGE ON SCHEMA public TO webhook_runtime;
 GRANT SELECT ON ALL TABLES IN SCHEMA public TO webhook_runtime;
 GRANT USAGE ON SEQUENCE email_events_id_seq TO webhook_runtime;
 GRANT INSERT ON acquisition_mission_provider_events,touchpoints,agent_log TO webhook_runtime;
 GRANT INSERT,UPDATE ON email_events TO webhook_runtime;
 GRANT UPDATE(do_not_contact,status,updated_at) ON prospects TO webhook_runtime`);
  await owner.query(
    "INSERT INTO prospects(id,client_id,email,vertical) VALUES($1,10,$3,'office'),($2,11,$3,'office')",
    [crm, second, email],
  );
  await owner.query(
    `INSERT INTO acquisition_mission_outbound_executions
 (id,mission_id,tenant_id,prospect_id,prepared_artifact_revision,provider_message_id,status,execution_identity,payload,sent_at,attempted_at,execution_approval_contribution_id)
 SELECT 'exec-'||k,'mission-'||k,tenant,'candidate-'||k,'rev-'||k,msg,'sent','identity-'||k,$1,$2,$2,'approval'
 FROM (VALUES ('A','10','<A>'),('B','10','<B>'),('C','11','<C>'),('D','10','<shared>'),('E','11','<shared>')) v(k,tenant,msg)`,
    [{ email, subject: event.subject, senderEmail: event.from }, at],
  );
  await owner.query(
    `INSERT INTO acquisition_outbound_items SELECT tenant_id,prospect_id,
 CASE tenant_id WHEN '10' THEN $1 ELSE $2 END,provider_message_id,payload->>'email',status,'item-'||id,
 CASE WHEN id='exec-A' THEN 'e' ELSE 'other' END,attempted_at FROM acquisition_mission_outbound_executions`,
    [crm, second],
  );
  await owner.query(
    `INSERT INTO acquisition_outbound_events VALUES ($1,'10','emmett_exact_approved','p',$2),($3,'10','emmett_exact_consumed','p','{"retryAllowed":false}')`,
    [
      hash([approved, 'approval']),
      {
        scope: { email, missionId: 'mission-A', candidateId: 'candidate-A', contentDigest: 'copy' },
        revision: 'rev-A',
      },
      hash(['emmett_exact_attempt', '10', approved]),
    ],
  );
  await owner.query(
    `INSERT INTO agent_log VALUES('emmett','email_sent',$1,'{"message_id":"legacy"}','success',now(),10)`,
    [crm],
  );
  await require('../../utils/openSignalGate').ensureOpenSignalSchema(owner);
  await require('../../utils/emailEventIdentitySchema').ensureSenderIdentityEventSchema(owner);
  url.username = 'webhook_runtime';
  const pool = createTrackedPostgresPool({ connectionString: url.href });
  cleanup.push(() => closePostgresPool(pool));
  const token = randomBytes(32).toString('hex'),
    api = randomBytes(32).toString('hex'),
    secret = randomBytes(32).toString('hex');
  Object.assign(process.env, {
    BREVO_WEBHOOK_TOKEN: token,
    BREVO_WEBHOOK_SECRET: secret,
    BREVO_API_KEY: api,
  });
  const bearer = { authorization: 'Bearer ' + token };
  const sign = (body) => ({
    'x-brevo-signature': 'sha256=' + createHmac('sha256', secret).update(body).digest('hex'),
  });
  const effects = { mission: 0, signal: 0, learn: 0 },
    logs = [];
  for (const name of ['log', 'warn', 'error'])
    t.mock.method(console, name, (...args) => logs.push(args.join(' ')));
  const sanitized = (text) =>
    assert.ok(![token, secret, api].some((k) => text.includes(k)), 'unexpected credential disclosure');
  const pending = [];
  const context = new AsyncLocalStorage();
  const immediate = setImmediate;
  // Track the actual asynchronous handler, including completion of all awaits.
  t.mock.method(global, 'setImmediate', (fn, ...args) => {
    if (!context.getStore() || fn.constructor.name !== 'AsyncFunction') return immediate(fn, ...args);
    const task = Promise.withResolvers();
    pending.push(task.promise);
    return immediate(() => task.resolve(fn(...args)));
  });
  const drain = async () => {
    while (pending.length) await Promise.all(pending.splice(0));
    sanitized(logs.join(' '));
    assert.equal(
      logs.filter((s) => s.includes('failed') && !s.includes('Webhook persistence failed')).length,
      0,
      logs.filter((x) => x.includes('failed')).join(' '),
    );
  };
  const servers = [];
  cleanup.push(async () => {
    for (const s of servers) await new Promise((r) => s.close(r));
  });
  const build = async (dir) => {
    const load = createRequire(path.join(dir, 'package.json'));
    // Rebind only the runtime pool and offline observation consumers. No
    // substitution for webhook auth, correlation, persistence or the receipt.
    const key = load.resolve('./db');
    require.cache[key] = { id: key, filename: key, loaded: true, exports: pool };
    t.mock.method(load('./utils/runtimeSchema'), 'managedSchema', () => true);
    t.mock.method(load('./utils/miraSchema'), 'ensureMiraSchema', async () => {});
    t.mock.method(load('./rileyAgent'), 'recalcICPAfterEmailEvent', async () => {});
    t.mock.method(
      load('./services/acquisitionMissionProviderObservation'),
      'consumeMissionProviderEvent',
      async () => {
        effects.mission++;
      },
    );
    t.mock.method(load('./utils/maxSignalIngestion'), 'safeIngestBrevoSignal', async () => {
      effects.signal++;
    });
    t.mock.method(load('./services/emmettOutbound'), 'ingestBrevoResult', async () => {
      effects.learn++;
    });
    const app = express();
    app.use((req, res, next) => context.run(true, next));
    app.use(
      express.json({
        verify(req, res, bytes) {
          req.rawBody = bytes;
        },
      }),
    );
    app.use(load('./routes/webhooks'));
    const server = app.listen(0, '127.0.0.1');
    await require('node:events').once(server, 'listening');
    servers.push(server);
    const post = (body, headers = bearer, route = routes[0]) =>
      new Promise((resolve, reject) => {
        const req = http.request(
          {
            hostname: '127.0.0.1',
            port: server.address().port,
            method: 'POST',
            path: route,
            headers: { 'content-type': 'application/json', ...headers },
          },
          (res) => {
            let text = '';
            res.on('data', (chunk) => (text += chunk));
            res.once('end', () => {
              try {
                sanitized(text);
                resolve({ status: res.statusCode, json: async () => JSON.parse(text), text });
              } catch (err) {
                reject(err);
              }
            });
          },
        );
        req.on('error', reject).end(typeof body === 'string' ? body : JSON.stringify(body));
      });
    const receipt = () =>
      load('./services/governedOutbound').productionService(pool, { tenantId: '10' }).exactCanary('receipt');
    return { post, receipt };
  };
  // As in PR 1345, replace ONLY the live database identity assertion.
  const db = {
    connect: async () => {
      const c = await pool.connect();
      return {
        release: () => c.release(),
        query: (sql, params) =>
          sql.includes('current_database()') ? { rows: [{ ok: true }] } : c.query(sql, params),
      };
    },
  };
  const protectedRows = () =>
    Promise.all(
      [
        'acquisition_mission_outbound_executions',
        'acquisition_outbound_items',
        'acquisition_outbound_events',
        'acquisition_outbound_envelopes',
        'acquisition_outbound_programs',
      ].map((table) => read('SELECT xmin::text,* FROM ' + table + ' ORDER BY id')),
    );
  return {
    read,
    owner,
    pool,
    crm,
    second,
    event,
    delivered,
    bearer,
    token,
    api,
    secret,
    sign,
    db,
    effects,
    build,
    drain,
    protectedRows,
    ...(await build(root)),
  };
}
module.exports = { fixture, routes, email, root };
