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
