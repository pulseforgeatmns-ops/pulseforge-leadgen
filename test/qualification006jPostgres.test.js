'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
require('./helpers/denyExternalProviders.cjs');
const { createTrackedPostgresPool, closePostgresPool } = require('./helpers/closePostgresPool');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { fixtureInfrastructureSnapshot } = require('../packages/max/workspace/EmmettCapacityExecution');
const { hash, policy } = require('../packages/acquisition-mission/DailyOutboundPolicy');

test('006J reviewed capacity fails closed when restricted history cannot be counted', async (t) => {
  const pg = await startDisposablePostgres('successor-');
  const url = new URL(pg.connectionString);
  assert.equal(url.hostname, '127.0.0.1');
  const admin = createTrackedPostgresPool({ connectionString: url.href });
  url.username = 'planner';
  const pool = createTrackedPostgresPool({ connectionString: url.href });
  t.after(async () => {
    await closePostgresPool(pool);
    await closePostgresPool(admin);
    await pg.stop();
  });
  await admin.query(`CREATE ROLE planner LOGIN;
 CREATE TABLE acquisition_mission_outbound_executions(tenant_id text,status text,prospect_id text,prepared_artifact_revision text,attempted_at timestamptz);
 CREATE TABLE agent_log(client_id int,action text,agent_name text,payload jsonb,ran_at timestamptz);
 CREATE TABLE tenant_outreach_messages(tenant_id text,direction text,status text,sent_at timestamptz);
 CREATE TABLE email_events(client_id int,event_type text,event_at timestamptz,sender_identity_status text);
 CREATE TABLE acquisition_outbound_envelopes(id text,program_id text);
 CREATE TABLE acquisition_outbound_items(envelope_id text,attempted_at timestamptz);
 INSERT INTO acquisition_outbound_envelopes VALUES('one','new');
 GRANT SELECT ON acquisition_mission_outbound_executions,agent_log,tenant_outreach_messages,email_events,acquisition_outbound_envelopes TO planner`);
  // Substitute sender telemetry only. The adapter, governor, SQL and
  // operating capacity calculation run normally.
  t.mock.method(
    require('../utils/canonicalSenderIdentity'),
    'evaluateCanonicalSenderReadiness',
    async () => ({ ready: true }),
  );
  t.mock.method(require('../services/emmettOutboundSnapshot'), 'buildInboxSnapshot', async () =>
    fixtureInfrastructureSnapshot('10'),
  );
  const { adapters } = require('../services/governedOutboundAdapters');
  const sender = { senderEmail: 'owner@example.test', sendingDomain: 'example.test' };
  const api = adapters(pool, { tenantId: '10', tenant: async () => ({ client: {}, sender }) });
  const at = new Date('2026-12-17T15:05:34.851Z');
  const p = policy(
    {
      tenantId: '10',
      sourceMissionId: 'source',
      senderEmail: sender.senderEmail,
      inboxIntegrationId: 'inbox',
      aoOwnerIds: [71],
      startsAt: '2026-12-17T14:00:00.000Z',
      expiresAt: '2026-12-17T22:00:00.000Z',
      dailyCap: 1,
      totalCap: 1,
    },
    at,
  );
  p.exactCanary = { day: '2026-12-17', approval: 'synthetic' };
  const plan = () => api.infrastructure({ id: 'new', policy: p, policy_hash: hash(p) }, at);
  await assert.rejects(plan(), { code: '42501', message: /acquisition_outbound_items/ });
  await admin.query('GRANT SELECT ON acquisition_outbound_items TO planner');
  const result = await plan();
  assert.equal(result.cap, 8);
  assert.equal(result.operating.authorizationLimitedCapacity, 1);
  assert.equal(result.operating.dispatchCapacityNow, 1);
  await admin.query("INSERT INTO acquisition_outbound_items VALUES('one',now())");
  await assert.rejects(plan(), { code: 'emmett_capacity_exhausted' });
});

test('006J read-only exact receipt requires canonical acceptance before attributing delivery', async (t) => {
  const { run } = require('../services/emmettExactCanary');
  const { GovernedOutboundStore } = require('../services/governedOutboundStore');
  const instance = await startDisposablePostgres('exact-observation-');
  const url = new URL(instance.connectionString);
  assert.equal(url.hostname, '127.0.0.1');
  const owner = createTrackedPostgresPool({ connectionString: url.href });
  url.username = 'observer';
  const pool = createTrackedPostgresPool({ connectionString: url.href });
  t.after(async () => {
    await closePostgresPool(pool);
    await closePostgresPool(owner);
    await instance.stop();
  });
  const store = new GovernedOutboundStore(pool, '10');
  const observe = () => run({ store }, 'receipt');
  const email = 'case@example.test';
  await owner.query(`CREATE ROLE observer LOGIN;
 CREATE TABLE acquisition_outbound_events(id text,tenant_id text,event_type text,program_id text,payload jsonb);
 CREATE TABLE acquisition_outbound_programs(id text,tenant_id text,mode text,policy jsonb);
 CREATE TABLE acquisition_outbound_envelopes(id text,program_id text,approval_id text);
 CREATE TABLE acquisition_outbound_items(id text,envelope_id text,status text,provider_message_id text,attempted_at timestamptz);
 CREATE TABLE acquisition_mission_outbound_executions(id text,execution_identity text,status text,provider_message_id text,attempted_at timestamptz,execution_approval_contribution_id text,provider text,payload jsonb,tenant_id text,mission_id text,prepared_artifact_revision text,prospect_id text,created_at timestamptz);
 CREATE TABLE email_events(client_id int,brevo_message_id text,recipient_email text,event_type text,sender_identity_status text,raw_payload jsonb);
 GRANT SELECT ON ALL TABLES IN SCHEMA public TO observer;
 INSERT INTO acquisition_outbound_programs VALUES('program','10','paused','{}');
 INSERT INTO acquisition_outbound_envelopes VALUES('en','program','approval');
 INSERT INTO acquisition_outbound_items VALUES('item','en','sent','msg',now());
 INSERT INTO acquisition_mission_outbound_executions VALUES('ex','identity','sent','msg',now(),'wrong','brevo','{"email":"case@example.test"}','10','m','rev','k',now())`);
  assert.deepEqual(await observe(), { status: 'unstaged' });
  // The public commitment only addresses the receipt lookup. Never supply a request.
  const commitment = 'b365b6af54d84f9ff0e4f5c3a2bd644dc73a632013e90263fd5cb39e90b131b2';
  await owner.query(
    "INSERT INTO acquisition_outbound_events VALUES($1,'10','emmett_exact_approved','program',$2)",
    [hash([commitment, 'approval']), { scope: { email, missionId: 'm', candidateId: 'k' }, revision: 'rev' }],
  );
  assert.equal((await observe()).accepted, false);
  await owner.query(
    "UPDATE acquisition_mission_outbound_executions SET execution_approval_contribution_id='approval'",
  );
  const accepted = await observe();
  assert.equal(accepted.accepted, true);
  assert.equal(accepted.canonicalSends, 1);
  assert.equal(accepted.delivery, 'pending');
  assert.equal(accepted.retryAllowed, false);
  await owner.query(`INSERT INTO email_events VALUES
 (11,'msg','case@example.test','delivered','match','{}'),
 (10,'other','case@example.test','delivered','match','{}'),
 (10,'msg','another@example.test','delivered','match','{}')`);
  assert.equal((await observe()).delivery, 'pending');
  await owner.query(`INSERT INTO email_events VALUES
 (10,'msg','case@example.test','delivered','match','{}'),
 (10,'<msg>',' CASE@example.test ','delivered','match','{}')`);
  const result = await observe();
  assert.equal(result.delivery, 'delivered');
  assert.equal(result.events.delivered, 1);
  assert.equal(result.attempts, 1);
  assert.equal(result.executionId, 'ex');
  assert.equal(result.programMode, 'paused');
});
