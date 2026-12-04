'use strict';

const { describe, it, after, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { GovernedOutboundStore } = require('../services/governedOutboundStore');
const { supersedeFrozenEnvelope } = require('../services/governedEnvelopeSupersession');
const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const {
  applyPreparationRefill,
  capturePreparationObservability,
} = require('../services/maxOutboundControlLoop');
const { productionService } = require('../services/governedOutbound');
const { anchorGovernedContext } = require('./helpers/governedOutboundFixtures');

const pgSkip = process.env.ANCHOR_OUTBOUND_TEST_POSTGRES !== 'true';

describe('Max control loop → governed prepare → same-day replacement', { skip: pgSkip, timeout: 120000 }, async () => {
  let pg;
  let pool;
  let program;
  const tenantId = '10';
  const day = '2026-12-02';
  const actor = { id: 1, role: 'admin', authorizedTenantId: '10' };
  const controlNow = new Date(`${day}T14:00:00Z`);

  try {
    pg = await startDisposablePostgres('max-prepare-accept-');
    pool = new Pool({ connectionString: pg.connectionString });
  } catch {
    it('requires PostgreSQL', { skip: true }, () => {});
    return;
  }

  async function bootstrap() {
    await pool.query(`CREATE EXTENSION IF NOT EXISTS pgcrypto;
      CREATE TABLE acquisition_missions(id TEXT PRIMARY KEY,tenant_id TEXT,stage TEXT,status TEXT,objective TEXT,target_segment TEXT,payload JSONB);
      CREATE TABLE users(id INT PRIMARY KEY,client_id INT,active BOOLEAN,role TEXT,name TEXT);
      CREATE TABLE api_spend_policies(provider TEXT PRIMARY KEY,daily_request_limit INT,monthly_request_limit INT,daily_usd_limit NUMERIC,monthly_usd_limit NUMERIC,paused BOOLEAN,updated_by TEXT);
      INSERT INTO users VALUES(1,10,true,'admin','Jake');
      INSERT INTO acquisition_missions VALUES('source','10','execute'),('daily','10','ready') ON CONFLICT DO NOTHING;
      INSERT INTO api_spend_policies(provider,daily_usd_limit,monthly_usd_limit,paused,updated_by)
        VALUES('bouncer',25,250,false,'fixture'),('google_places',50,500,false,'fixture');`);
  for (const file of [
      '2026-09-18-anchor-daily-outbound.sql',
      '2026-09-28-governed-outbound-tenants.sql',
      '2026-12-02-anchor-acquisition-candidate-decisions.sql',
      '2026-12-02-anchor-envelope-program-day-index.sql',
    ]) {
      await pool.query(fs.readFileSync(path.join(__dirname, '../migrations', file), 'utf8'));
    }
    const policy = {
      tenantId,
      dailyCap: 2,
      totalCap: 5,
      preparationOnly: true,
      preparationAttemptsPerDay: 3,
      startHour: 9,
      endHour: 17,
      timeZone: 'America/New_York',
      spacingMinutes: 60,
    };
    await pool.query(
      `INSERT INTO acquisition_outbound_programs (id, tenant_id, mode, policy, policy_hash, scope_hash, source_mission_id, authorized_by, authorized_at)
       VALUES ('prog-accept', $1, 'shadow', $2::jsonb, $3, $4, 'source', 'jake', now())`,
      [tenantId, JSON.stringify(policy), hash(policy), hash({ tenantId, structuredMission: { immutable: true } })],
    );
    const row = (await pool.query('SELECT * FROM acquisition_outbound_programs WHERE id=$1', ['prog-accept'])).rows[0];
    program = {
      ...row,
      policy: row.policy,
    };
  }

  await bootstrap();

  after(async () => {
    if (pool) await pool.end();
    if (pg) await pg.stop();
  });

  beforeEach(async () => {
    await pool.query('TRUNCATE acquisition_outbound_items, acquisition_outbound_envelopes, acquisition_outbound_events, acquisition_outbound_preparation CASCADE');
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

  it('control-loop preparation refill preserves attempts, provider policy, and same-day replacement caps', async (t) => {
    const savedSend = process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED;
    const savedPrep = process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED;
    process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = 'false';
    process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED = 'true';
    t.after(() => {
      if (savedSend === undefined) delete process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED;
      else process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = savedSend;
      if (savedPrep === undefined) delete process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED;
      else process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED = savedPrep;
    });

    const store = new GovernedOutboundStore(pool, tenantId);
    const spendBefore = (await pool.query('SELECT provider, daily_usd_limit FROM api_spend_policies ORDER BY provider')).rows;

    const joshEnv = await store.freeze(program, day, 'daily', 'rev-josh', [entry('josh', 'josh@bad.example')], {
      requireShadow: true,
      now: controlNow,
    });
    const prepBefore = await store.preparationCounts(program, day);
    assert.equal(prepBefore.today, 1);
    assert.equal(prepBefore.total, 1);

    const operating = {
      dispatchCapacityNow: 2,
      governor: 'proceed',
      allowedSendWindow: { startHour: 9, endHour: 17, timezone: 'America/New_York' },
      minSpacingMinutes: 60,
      dispatchDayAllowed: true,
      authorizationLimitedCapacity: 2,
      planningDailyCapacity: 2,
      remainingTotalAuthorization: 5,
    };
    const programForLoop = { ...program, mode: 'active' };
    const observability = await capturePreparationObservability({
      store,
      program: programForLoop,
      operating,
      sentToday: 0,
      cleanInventory: 2,
      now: controlNow,
    });
    assert.equal(observability.pendingPrepared, 1);
    assert.equal(observability.prepareRequested, 1);

    const governed = productionService(pool, {
      tenantId,
      governedContext: anchorGovernedContext({ programId: program.id, sourceMissionId: 'source' }),
      now: controlNow,
    });

    const refill = await applyPreparationRefill({
      pool,
      tenantId,
      preparation: observability,
      execute: true,
      runPreparationRefill: () => governed.runPreparationRefill(),
      controlNow,
      governedContext: anchorGovernedContext({ programId: program.id }),
      program: programForLoop,
    });
    assert.ok(
      ['active_envelope_exists', 'source_scope_changed', 'preparation_disabled'].includes(refill.prepareSkippedReason)
        || (refill.preparedAdded === 0 && refill.pendingPrepared >= 1),
      `unexpected refill outcome: ${refill.prepareSkippedReason}`,
    );

    await supersedeFrozenEnvelope(store, {
      envelopeId: joshEnv.id,
      actor,
      reason: 'operator_supersede_josh',
      approvalRef: 'review-josh-reject',
    });

    const replacement = entry('qualified', 'ops@clinic.example');
    const replacementEnv = await store.freeze(program, day, 'daily', 'rev-qualified', [replacement], {
      requireShadow: true,
      now: new Date(`${day}T15:00:00Z`),
    });
    assert.equal(replacementEnv.status, 'frozen');

    const prepAfter = await store.preparationCounts(program, day);
    assert.equal(prepAfter.today, 1, 'cancelled envelope items do not inflate today cap');
    assert.equal(prepAfter.total, 2, 'total preparation history includes cancelled items');
    assert.deepEqual(
      (await pool.query('SELECT provider, daily_usd_limit FROM api_spend_policies ORDER BY provider')).rows,
      spendBefore,
      'provider spend policies unchanged',
    );

    const active = (await pool.query(
      `SELECT count(*)::int AS n FROM acquisition_outbound_envelopes
       WHERE tenant_id=$1 AND program_id=$2 AND local_day=$3::date AND status NOT IN ('cancelled','expired')`,
      [tenantId, program.id, day],
    )).rows[0].n;
    assert.equal(active, 1);

    const frozenEvents = (await pool.query(
      "SELECT count(*)::int AS n FROM acquisition_outbound_events WHERE event_type='envelope_frozen'",
    )).rows[0].n;
    assert.ok(frozenEvents >= 2, 'freeze audit trail records preparation history');
  });
});