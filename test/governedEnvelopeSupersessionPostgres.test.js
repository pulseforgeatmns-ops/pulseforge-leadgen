'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { GovernedOutboundStore } = require('../services/governedOutboundStore');
const { supersedeFrozenEnvelope } = require('../services/governedEnvelopeSupersession');
const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');

const pgSkip = process.env.ANCHOR_OUTBOUND_TEST_POSTGRES !== 'true';

describe('governed envelope supersession (Postgres)', { skip: pgSkip, timeout: 90000 }, async () => {
  let pg;
  let pool;
  try {
    pg = await startDisposablePostgres('supersede-');
    pool = new Pool({ connectionString: pg.connectionString });
  } catch (error) {
    it('requires local PostgreSQL (initdb/pg_ctl)', { skip: true }, () => {});
    return;
  }
  const tenantId = '10';
  const actor = { id: 'jake', role: 'admin' };

  async function bootstrap() {
    await pool.query(`CREATE EXTENSION IF NOT EXISTS pgcrypto;`);
    const migration = fs.readFileSync(path.join(__dirname, '../migrations/2026-09-18-anchor-daily-outbound.sql'), 'utf8');
    await pool.query(migration);
    await pool.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-09-28-governed-outbound-tenants.sql'), 'utf8'));
    await pool.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-12-02-anchor-acquisition-candidate-decisions.sql'), 'utf8'));
    await pool.query(
      `INSERT INTO acquisition_outbound_programs (id, tenant_id, mode, policy, policy_hash, scope_hash, source_mission_id, authorized_by, authorized_at)
       VALUES ('prog1', $1, 'shadow', $2::jsonb, $3, $4, 'source', 'jake', now())`,
      [tenantId, JSON.stringify({ dailyCap: 2, totalCap: 10, preparationOnly: true }), hash({ dailyCap: 2 }), hash({})],
    );
  }

  await bootstrap();

  it('preserves manifest, cancels pending items, and allows replacement envelope same day', async () => {
    const store = new GovernedOutboundStore(pool, tenantId);
    const manifest = { selected: [{ candidateId: 'c1', email: 'a@example.com' }] };
    const envelope = await store.freeze(
      { id: 'prog1', policy: { dailyCap: 2, totalCap: 10 } },
      '2026-12-02',
      'daily-mission',
      'rev1',
      [{ candidateId: 'c1', email: 'a@example.com', message: { subject: 'Hi', body: 'Body' }, sender: {} }],
      { requireShadow: true, now: new Date('2026-12-02T14:00:00Z') },
    );
    assert.equal(envelope.status, 'frozen');
    const superseded = await supersedeFrozenEnvelope(store, {
      envelopeId: envelope.id,
      actor,
      reason: 'operator_supersede_josh',
    });
    assert.equal(superseded.superseded, true);
    const cancelled = (await pool.query('SELECT status FROM acquisition_outbound_envelopes WHERE id=$1', [envelope.id])).rows[0];
    assert.equal(cancelled.status, 'cancelled');
    const event = (await pool.query(
      "SELECT payload FROM acquisition_outbound_events WHERE event_type='envelope_superseded' AND payload->>'envelopeId'=$1",
      [envelope.id],
    )).rows[0];
    assert.ok(event?.payload?.preservedManifest || event?.payload?.previousManifestHash);
    const replacement = await store.freeze(
      { id: 'prog1', policy: { dailyCap: 2, totalCap: 10 } },
      '2026-12-02',
      'daily-mission-2',
      'rev2',
      [{ candidateId: 'c2', email: 'b@example.com', message: { subject: 'Hi', body: 'Body' }, sender: {} }],
      { requireShadow: true, now: new Date('2026-12-02T15:00:00Z') },
    );
    assert.equal(replacement.status, 'frozen');
    const activeCount = (await pool.query(
      "SELECT count(*)::int AS n FROM acquisition_outbound_envelopes WHERE tenant_id=$1 AND local_day='2026-12-02'::date AND status NOT IN ('cancelled','expired')",
      [tenantId],
    )).rows[0].n;
    assert.equal(activeCount, 1);
  });

  it('refuses supersession when items are attempted or authorized', async () => {
    const store = new GovernedOutboundStore(pool, tenantId);
    const envelope = await store.freeze(
      { id: 'prog1', policy: { dailyCap: 2, totalCap: 10 } },
      '2026-12-03',
      'daily-mission-3',
      'rev3',
      [{ candidateId: 'c3', email: 'c@example.com', message: { subject: 'Hi', body: 'Body' }, sender: {} }],
      { requireShadow: true, now: new Date('2026-12-03T14:00:00Z') },
    );
    await pool.query(
      "UPDATE acquisition_outbound_items SET attempted_at=now() WHERE envelope_id=$1",
      [envelope.id],
    );
    await assert.rejects(
      () => supersedeFrozenEnvelope(store, { envelopeId: envelope.id, actor }),
      (err) => err.code === 'envelope_not_supersedeable',
    );
  });

  it('idempotent second supersede attempt fails closed on non-frozen envelope', async () => {
    const store = new GovernedOutboundStore(pool, tenantId);
    const envelope = await store.freeze(
      { id: 'prog1', policy: { dailyCap: 2, totalCap: 10 } },
      '2026-12-04',
      'daily-mission-4',
      'rev4',
      [{ candidateId: 'c4', email: 'd@example.com', message: { subject: 'Hi', body: 'Body' }, sender: {} }],
      { requireShadow: true, now: new Date('2026-12-04T14:00:00Z') },
    );
    await supersedeFrozenEnvelope(store, { envelopeId: envelope.id, actor });
    await assert.rejects(
      () => supersedeFrozenEnvelope(store, { envelopeId: envelope.id, actor }),
      (err) => err.code === 'envelope_not_frozen',
    );
  });

  await pool.end();
  await pg.stop();
});