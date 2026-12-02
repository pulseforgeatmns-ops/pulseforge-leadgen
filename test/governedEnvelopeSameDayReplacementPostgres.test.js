'use strict';

const { describe, it, after, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { GovernedOutboundStore } = require('../services/governedOutboundStore');
const { supersedeFrozenEnvelope } = require('../services/governedEnvelopeSupersession');
const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');

const pgSkip = process.env.ANCHOR_OUTBOUND_TEST_POSTGRES !== 'true';

describe('same-day envelope supersession and replacement', { skip: pgSkip, timeout: 90000 }, async () => {
  let pg;
  let pool;
  let program;
  const tenantId = '10';
  const day = '2026-12-02';
  const actor = { id: 1, role: 'admin', authorizedTenantId: '10' };

  try {
    pg = await startDisposablePostgres('same-day-supersede-');
    pool = new Pool({ connectionString: pg.connectionString });
  } catch {
    it('requires PostgreSQL', { skip: true }, () => {});
    return;
  }

  async function bootstrap() {
    await pool.query(`CREATE EXTENSION IF NOT EXISTS pgcrypto;
      CREATE TABLE acquisition_missions(id TEXT PRIMARY KEY,tenant_id TEXT,stage TEXT,status TEXT,objective TEXT,target_segment TEXT,payload JSONB);
      CREATE TABLE users(id INT PRIMARY KEY,client_id INT,active BOOLEAN,role TEXT,name TEXT);
      INSERT INTO users VALUES(1,10,true,'admin','Jake');
      INSERT INTO acquisition_missions(id,tenant_id,stage) VALUES('source','10','execute'),('daily','10','ready') ON CONFLICT DO NOTHING;`);
    for (const file of [
      '2026-09-18-anchor-daily-outbound.sql',
      '2026-09-28-governed-outbound-tenants.sql',
      '2026-12-02-anchor-acquisition-candidate-decisions.sql',
      '2026-12-02-anchor-envelope-program-day-index.sql',
    ]) {
      await pool.query(fs.readFileSync(path.join(__dirname, '../migrations', file), 'utf8'));
    }
    const policy = { tenantId, dailyCap: 1, totalCap: 2, preparationOnly: true, preparationAttemptsPerDay: 3 };
    const policyHash = hash(policy);
    const scopeHash = hash({ tenantId, structuredMission: { immutable: true } });
    await pool.query(
      `INSERT INTO acquisition_outbound_programs (id, tenant_id, mode, policy, policy_hash, scope_hash, source_mission_id, authorized_by, authorized_at)
       VALUES ('prog-same-day', $1, 'shadow', $2::jsonb, $3, $4, 'source', 'jake', now())`,
      [tenantId, JSON.stringify(policy), policyHash, scopeHash],
    );
    program = {
      id: 'prog-same-day',
      tenant_id: tenantId,
      mode: 'shadow',
      policy,
      policy_hash: policyHash,
      scope_hash: scopeHash,
    };
  }

  await bootstrap();

  afterEach(async () => {
    if (pool) await pool.query('TRUNCATE acquisition_outbound_items, acquisition_outbound_envelopes, acquisition_outbound_events CASCADE');
  });

  after(async () => {
    if (pool) await pool.end();
    if (pg) await pg.stop();
  });

  const entry = (suffix, email) => ({
    candidateId: `cand-${suffix}`,
    prospectId: `cand-${suffix}`,
    companyId: `co-${suffix}`,
    email,
    message: { subject: `Subject ${suffix}`, body: `Body ${suffix}` },
    sender: { senderEmail: 'jacob@goanchorcleaning.com' },
    revision: `rev-${suffix}`,
  });

  it('cancels Josh-style envelope and freezes replacement on the same local day', async () => {
    const store = new GovernedOutboundStore(pool, tenantId);
    const josh = entry('josh', 'josh@office-interiors.example');
    const joshEnv = await store.freeze(program, day, 'daily', 'rev-josh', [josh], { requireShadow: true, now: new Date(`${day}T14:00:00Z`) });
    assert.equal(joshEnv.status, 'frozen');
    const superseded = await supersedeFrozenEnvelope(store, {
      envelopeId: joshEnv.id,
      actor,
      reason: 'operator_supersede_josh',
      approvalRef: 'review-josh-reject',
    });
    assert.equal(superseded.sameDayReplacementEligible, true);
    const cancelled = await store.one('SELECT status,manifest_hash FROM acquisition_outbound_envelopes WHERE id=$1', [joshEnv.id]);
    assert.equal(cancelled.status, 'cancelled');
    const audit = await store.one(
      "SELECT payload FROM acquisition_outbound_events WHERE event_type='envelope_superseded' ORDER BY created_at DESC LIMIT 1",
    );
    assert.ok(audit?.payload?.preservedManifest || audit?.payload?.previousManifestHash);

    const replacement = entry('qualified', 'ops@medical-clinic.example');
    replacement.revision = 'rev-replacement';
    const replacementEnv = await store.freeze(program, day, 'daily', replacement.revision, [replacement], {
      requireShadow: true,
      now: new Date(`${day}T15:00:00Z`),
    });
    assert.equal(replacementEnv.status, 'frozen');
    assert.notEqual(replacementEnv.id, joshEnv.id);
    assert.equal(replacementEnv.local_day.toISOString().slice(0, 10), day);

    const active = (await pool.query(
      `SELECT count(*)::int AS n FROM acquisition_outbound_envelopes
       WHERE tenant_id=$1 AND local_day=$2::date AND status NOT IN ('cancelled','expired')`,
      [tenantId, day],
    )).rows[0].n;
    assert.equal(active, 1);
    const history = (await pool.query(
      `SELECT status FROM acquisition_outbound_envelopes WHERE tenant_id=$1 AND local_day=$2::date ORDER BY created_at`,
      [tenantId, day],
    )).rows;
    assert.equal(history.length, 2);
    assert.equal(history[0].status, 'cancelled');
    assert.equal(history[1].status, 'frozen');
  });

  it('does not double-charge preparation daily cap after supersession', async () => {
    const store = new GovernedOutboundStore(pool, tenantId);
    const first = entry('a', 'a@example.com');
    const env1 = await store.freeze(program, day, 'daily', 'rev-a', [first], { requireShadow: true });
    await supersedeFrozenEnvelope(store, { envelopeId: env1.id, actor, approvalRef: 'auth-1' });
    const second = entry('b', 'b@example.com');
    const env2 = await store.freeze(program, day, 'daily', 'rev-b', [second], { requireShadow: true });
    assert.equal(env2.status, 'frozen');
    await assert.rejects(
      () => store.freeze(program, day, 'daily', 'rev-c', [entry('c', 'c@example.com')], { requireShadow: true }),
      (err) => err.code === 'preparation_budget_exhausted' || err.code === 'active_envelope_exists',
    );
  });

  it('refuses concurrent second active envelope while first remains frozen', async () => {
    const store = new GovernedOutboundStore(pool, tenantId);
    const results = await Promise.allSettled([
      store.freeze(program, day, 'daily', 'rev-1', [entry('race-a', 'a@example.com')], { requireShadow: true }),
      store.freeze(program, day, 'daily', 'rev-2', [entry('race-b', 'b@example.com')], { requireShadow: true }),
    ]);
    const frozenCount = results.filter((r) => r.status === 'fulfilled').length;
    const rejectedCount = results.filter((r) => r.status === 'rejected').length;
    assert.equal(frozenCount, 1);
    assert.equal(rejectedCount, 1);
    const active = (await pool.query(
      `SELECT count(*)::int AS n FROM acquisition_outbound_envelopes
       WHERE tenant_id=$1 AND local_day=$2::date AND program_id=$3
         AND status NOT IN ('cancelled','expired')`,
      [tenantId, day, program.id],
    )).rows[0].n;
    assert.equal(active, 1);
  });

  it('rejects supersession when an item was attempted', async () => {
    const store = new GovernedOutboundStore(pool, tenantId);
    const env = await store.freeze(program, day, 'daily', 'rev-x', [entry('x', 'x@example.com')], { requireShadow: true });
    await pool.query('UPDATE acquisition_outbound_items SET attempted_at=now() WHERE envelope_id=$1', [env.id]);
    await assert.rejects(
      () => supersedeFrozenEnvelope(store, { envelopeId: env.id, actor, approvalRef: 'auth-x' }),
      (err) => err.code === 'envelope_not_supersedeable',
    );
  });
});