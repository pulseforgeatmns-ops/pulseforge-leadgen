'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const network = require('./helpers/denyExternalProviders.cjs');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const { buildInboxSnapshot, messageLifecycle } = require('../services/emmettOutboundSnapshot');

test('Emmett seven-day Brevo lifecycle counts', async t => {
  const server = await startDisposablePostgres('emmett-metrics-');
  const pool = createTrackedPostgresPool({ connectionString: server.connectionString });
  t.after(() => closePostgresFixture(pool, server));
  await pool.query(`
    CREATE TABLE clients(id int, sender_email text, sending_domain text, created_at timestamptz,
      warmup_start_date date, autosend_enabled boolean);
    CREATE TABLE agent_log(client_id int, agent_name text, action text, ran_at timestamptz);
    CREATE TABLE email_events(id bigserial PRIMARY KEY, client_id int, brevo_message_id text,
      recipient_email text, event_type text, event_at timestamptz DEFAULT now(),
      sender_identity_status text DEFAULT 'match', raw_payload jsonb);
  `);
  const snapshot = (id = 10) => buildInboxSnapshot(id, { pool, strictReadOnly: true, skipEnsure: true });
  const add = (...events) => pool.query(`INSERT INTO email_events
      (client_id,brevo_message_id,recipient_email,event_type)
      SELECT 10, '<A>', 'a@example.test', unnest($1::text[])`, [events]);

  await t.test('acceptance followed by delivery and replay counts one send', async () => {
    await add('sent');
    const accepted = await snapshot();
    assert.equal(accepted.recentSends, 1);
    await add('delivered','sent','delivered');
    const delivered = await snapshot();
    assert.equal(delivered.recentSends, 1);
    assert.equal(accepted.lifecycle.providerAccepted, 1);
    assert.equal(accepted.lifecycle.delivered, 0);
    assert.equal(delivered.lifecycle.delivered, 1);
    assert.equal(delivered.lifecycle.providerAccepted, 1);
    assert.equal((await pool.query('SELECT * FROM email_events')).rowCount, 4);
  });

  await t.test('reverse order and repeated outcomes retain distinct lifecycle states', async () => {
    await pool.query('TRUNCATE email_events');
    await add('delivered','delivered');
    const early = await snapshot();
    assert.equal(early.recentSends, 1);
    assert.equal(early.lifecycle.providerAccepted, 0);
    await add('sent','deferred','deferred','blocked','blocked','soft_bounce','soft_bounce',
      'hard_bounce','hard_bounce','spam','complaint','open','opened','reply','replied','click','clicked','clicked');
    const s = await snapshot();
    assert.deepEqual(s.lifecycle, {
      uniqueSends: 1, providerAccepted: 1, delivered: 1, deferred: 1, softBounces: 1,
      hardBounces: 1, blocked: 1, complaints: 1, uniqueOpens: 1, uniqueClicks: 1, uniqueReplies: 1,
      missingProviderIdEvents: 0, missingRecipientEvents: 0,
    });
    const receipt = await messageLifecycle(pool,10,'A@example.test','A');
    for (const key of ['sends','accepted','delivered','bounces','opens','clicks']) assert.equal(receipt[key],1);
    assert.equal((await messageLifecycle(pool,11,'a@example.test','A')).sends,0);
    assert.equal((await messageLifecycle(pool,10,'b@example.test','A')).clicks,0);
    assert.equal((await messageLifecycle(pool,10,'a@example.test','B')).opens,0);
    await assert.rejects(messageLifecycle(pool,10,'a@example.test',''));
    for (const rate of [s.openRate,s.replyRate,s.bounceRate,s.complaintRate]) assert.equal(rate, 1);
  });

  await t.test('different messages, recipients and tenants stay separate', async () => {
    await pool.query(`TRUNCATE email_events;
      INSERT INTO email_events(client_id,brevo_message_id,recipient_email,event_type) VALUES
        (10,'<A>','a@example.test','sent'),(10,' A ',' A@EXAMPLE.TEST ','delivered'),
        (10,'B','a@example.test','sent'),(10,'B','a@example.test','replied'),
        (10,'<A>','b@example.test','delivered'),(10,'<A>','b@example.test','opened'),
        (10,'<A>','b@example.test','open'),(10,'Z','z@example.test','opened_proxy'),
        (11,'<A>','a@example.test','sent'),(11,'<A>','a@example.test','spam');
      INSERT INTO email_events(client_id,brevo_message_id,recipient_email,event_type,event_at,sender_identity_status)
        VALUES (10,'X','x@example.test','sent',now()-interval '8 days','match'),
               (10,'Y','y@example.test','sent',now(),'mismatch')`);
    const s = await snapshot();
    assert.equal(s.recentSends, 3);
    assert.equal(s.lifecycle.providerAccepted, 2);
    assert.equal(s.lifecycle.delivered, 2);
    assert.equal(s.complaintRate, 0);
    assert.equal(s.replyRate, 1/3);
    assert.equal(s.openRate, 1/3);
    const other = await snapshot(11);
    assert.equal(other.recentSends, 1);
    assert.equal(other.lifecycle.delivered, 0);
    assert.equal(other.complaintRate, 1);
  });

  await t.test('missing identity is disclosed without inventing sends or ignoring negative evidence', async () => {
    await pool.query(`TRUNCATE email_events;
      INSERT INTO email_events(client_id,brevo_message_id,recipient_email,event_type) VALUES
        (10,NULL,'a@example.test','sent'),(10,'  ','a@example.test','delivered'),
        (10,'B',NULL,'sent'),(10,NULL,'a@example.test','complaint')`);
    const s = await snapshot();
    assert.equal(s.recentSends, 0);
    assert.equal(s.lifecycle.missingProviderIdEvents, 3);
    assert.equal(s.lifecycle.missingRecipientEvents, 1);
    assert.equal(s.lifecycle.delivered, 0);
    assert.equal(s.governorEmergency, true);
    const { evaluateGovernor } = require('../packages/emmett-outbound');
    assert.equal(evaluateGovernor(s, { score: 95 }, { recommended: 5 }).halt, true);
  });
  await t.test('Brevo webhook singleton checks are scoped to the tenant and recipient', async () => {
    // Use the production event mapper and INSERT. No mission, sender or learning side effects.
    const { insertBrevoEvent } = require('../utils/brevoEvents');
    await pool.query(`TRUNCATE email_events;
      CREATE TYPE open_source AS ENUM ('unknown','human','proxy');
      ALTER TABLE email_events ADD event_id text UNIQUE, ADD prospect_id text,
        ADD sending_domain text, ADD subject_line text, ADD sequence text, ADD step int,
        ADD open_source open_source, ADD open_source_reason text,
        ADD open_source_classified_at timestamptz, ADD user_agent text, ADD ip_address text,
        ADD sender_identity_reason text`);
    const db = {
      async query(sql, args) {
        if (/INSERT INTO email_events|SELECT 1 FROM email_events WHERE event_id/i.test(sql)) return pool.query(sql, args);
        return { rows: [], rowCount: 0 };
      },
    };
    const event = (client_id, email, event_id, event = 'delivered') => insertBrevoEvent({
      client_id, email, event_id, event, messageId: 'shared', date: new Date().toISOString(),
    }, db);
    assert.equal((await event(10, 'a@example.test', 'one')).inserted, true);
    assert.equal((await event(10, 'A@example.test', 'retry')).duplicate, true);
    assert.equal((await event(10, 'b@example.test', 'two')).inserted, true);
    assert.equal((await event(11, 'a@example.test', 'one')).inserted, true);
    assert.equal((await event(10, 'a@example.test', 'one', 'request')).inserted, true);
    assert.equal((await event(10, 'a@example.test', 'one', 'request')).duplicate, true);
    assert.equal((await pool.query('SELECT * FROM email_events')).rowCount, 4);
    const { lifecycle } = await snapshot();
    assert.equal(lifecycle.uniqueSends, 2);
    assert.equal(lifecycle.delivered, 2);
    assert.equal(lifecycle.providerAccepted, 1);
    assert.equal((await snapshot(11)).lifecycle.delivered, 1);
    // Distinct events with blank message IDs must not become one singleton.
    // Webhook UUIDs identify events, not the original outbound message.
    for (const uuid of ['callback-a', 'callback-b']) {
      const evt = { event: 'request', email: 'a@example.test', client_id: 10,
        uuid, messageId: '  ', date: new Date().toISOString() };
      assert.equal((await insertBrevoEvent(evt, db)).inserted, true);
      assert.equal((await insertBrevoEvent(evt, db)).duplicate, true);
    }
    await insertBrevoEvent({ event: 'delivered', email: 'a@example.test', client_id: 10,
      uuid: 'callback-c', date: new Date().toISOString() }, db);
    const after = await snapshot();
    assert.equal(after.lifecycle.missingProviderIdEvents, 3);
    assert.equal(after.lifecycle.uniqueSends, 2);
    await pool.query(`INSERT INTO email_events(client_id,brevo_message_id,recipient_email,event_type,raw_payload)
      VALUES (10,'old-event-id','a@example.test','sent','{"uuid":"old-event-id"}')`);
    const historical = await snapshot();
    assert.equal(historical.lifecycle.missingProviderIdEvents, 4);
    assert.equal(historical.lifecycle.uniqueSends, 2);
  });
  assert.equal(network.attempts(), 0);
});
