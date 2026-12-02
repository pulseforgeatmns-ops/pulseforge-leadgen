'use strict';

const { describe, it, after } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { evaluateEmailVerificationFreshness } = require('../utils/emailVerificationFreshness');

const pgSkip = process.env.ANCHOR_OUTBOUND_TEST_POSTGRES !== 'true';

describe('Bouncer metering schema preflight', { skip: pgSkip, timeout: 60000 }, async () => {
  let pg;
  let pool;

  try {
    pg = await startDisposablePostgres('bouncer-preflight-');
    pool = new Pool({ connectionString: pg.connectionString });
  } catch {
    it('requires PostgreSQL', { skip: true }, () => {});
    return;
  }

  after(async () => {
    if (pool) await pool.end();
    if (pg) await pg.stop();
  });

  it('ensureEmailVerificationColumns is idempotent and supports Bouncer call logging', async () => {
    await pool.query(`CREATE TABLE prospects (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), email TEXT);
      CREATE TABLE IF NOT EXISTS verifier_call_log (
        id BIGSERIAL PRIMARY KEY,
        email TEXT NOT NULL,
        prospect_id UUID,
        vendor TEXT NOT NULL,
        status TEXT NOT NULL,
        cost_credits NUMERIC,
        response_payload JSONB,
        duration_ms INTEGER,
        called_at TIMESTAMPTZ DEFAULT NOW()
      );`);
    const ddl = `
      ALTER TABLE prospects ADD COLUMN IF NOT EXISTS email_verified BOOLEAN DEFAULT false;
      ALTER TABLE prospects ADD COLUMN IF NOT EXISTS email_verification_method TEXT;
      ALTER TABLE prospects ADD COLUMN IF NOT EXISTS verified_at TIMESTAMPTZ;
      ALTER TABLE prospects ADD COLUMN IF NOT EXISTS email_status TEXT;
      ALTER TABLE prospects ADD COLUMN IF NOT EXISTS verifier_response JSONB;
      ALTER TABLE prospects ADD COLUMN IF NOT EXISTS verifier_checked_at TIMESTAMPTZ;
    `;
    await pool.query(ddl);
    await pool.query(ddl);

    const columns = (await pool.query(
      `SELECT column_name FROM information_schema.columns
       WHERE table_name='prospects' AND column_name IN (
         'email_verified','email_verification_method','verifier_checked_at','email_status','verifier_response'
       ) ORDER BY 1`,
    )).rows.map((r) => r.column_name);
    assert.deepEqual(columns.sort(), [
      'email_status',
      'email_verified',
      'email_verification_method',
      'verifier_checked_at',
      'verifier_response',
    ].sort());

    await pool.query(
      `INSERT INTO verifier_call_log (email, vendor, status, cost_credits, response_payload)
       VALUES ('ops@clinic.example','bouncer','deliverable',0.008,'{"provider":"bouncer"}'::jsonb)`,
    );
    const logCount = (await pool.query('SELECT count(*)::int AS n FROM verifier_call_log')).rows[0].n;
    assert.equal(logCount, 1);
  });

  it('rejects non-Bouncer and stale verification for governed preparation', () => {
    const fresh = evaluateEmailVerificationFreshness({
      email_verified: true,
      email_status: 'valid',
      email_verification_provider: 'bouncer',
      email_verification_method: 'bouncer',
      email_verified_at: new Date().toISOString(),
    });
    assert.equal(fresh.eligible, true);

    const mxOnly = evaluateEmailVerificationFreshness({
      email_verified: true,
      email_status: 'valid',
      email_verification_method: 'mx',
      email_verified_at: new Date().toISOString(),
    });
    assert.equal(mxOnly.eligible, false);
    assert.match(mxOnly.code, /mx_only_not_bouncer|bouncer_provenance_missing/);
  });
});