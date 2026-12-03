'use strict';

const { describe, it, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { collectAnchorReplenishmentBottleneckAudit } = require('../scripts/anchorReplenishmentBottleneckAuditQueries');
const { resolveMissionAllowedCities } = require('../utils/missionGeography');

const pgSkip = process.env.ANCHOR_OUTBOUND_TEST_POSTGRES !== 'true';

describe('anchor replenishment bottleneck audit SQL matches schema', { skip: pgSkip, timeout: 120000 }, () => {
  let pg;
  let pool;

  after(async () => {
    if (pool) await pool.end();
    if (pg) await pg.stop();
  });

  it('runs every audit section without undefined_column', async () => {
    pg = await startDisposablePostgres('anchor-audit-schema-');
    pool = new Pool({ connectionString: pg.connectionString });
    const migrationDir = path.join(__dirname, '../migrations');
    await pool.query(`CREATE EXTENSION IF NOT EXISTS pgcrypto;
      CREATE TABLE acquisition_missions(id TEXT PRIMARY KEY,tenant_id TEXT,payload JSONB);
      CREATE TABLE clients(id INT PRIMARY KEY); INSERT INTO clients VALUES (10);`);
    await pool.query(fs.readFileSync(path.join(migrationDir, '2026-09-18-anchor-daily-outbound.sql'), 'utf8'));
    await pool.query(fs.readFileSync(path.join(migrationDir, '2026-10-14-api-usage-control.sql'), 'utf8'));
    await pool.query(fs.readFileSync(path.join(migrationDir, '2026-12-03-bouncer-api-spend.sql'), 'utf8'));
  await pool.query(
      `CREATE TABLE agent_log(id SERIAL PRIMARY KEY,client_id INT,agent_name TEXT,action TEXT,ran_at TIMESTAMPTZ,status TEXT,payload JSONB);`,
    );
    await pool.query(`
      CREATE TABLE IF NOT EXISTS scout_unenriched (
        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        client_id INTEGER NOT NULL,
        company TEXT, website_url TEXT, domain TEXT, vertical TEXT, location TEXT, source TEXT,
        enrichment_attempts INTEGER DEFAULT 1, last_attempt_at TIMESTAMPTZ DEFAULT NOW(), notes TEXT
      );
      CREATE TABLE IF NOT EXISTS verifier_call_log (
        id BIGSERIAL PRIMARY KEY, email TEXT NOT NULL, prospect_id UUID, vendor TEXT NOT NULL,
        status TEXT NOT NULL, cost_credits NUMERIC, response_payload JSONB, duration_ms INTEGER,
        called_at TIMESTAMPTZ DEFAULT NOW()
      );`);

    await pool.query(`INSERT INTO acquisition_missions(id,tenant_id,payload) VALUES ('m1','10','{}'::jsonb)`);
    await pool.query(`INSERT INTO acquisition_outbound_programs(id,tenant_id,source_mission_id,policy,policy_hash,scope_hash,authorized_by,mode)
      VALUES ('p1','10','m1','{}'::jsonb,'h','s','op','active')`);
    await pool.query(`INSERT INTO api_usage_events(id,provider,agent_name,tenant_id,operation,status,pricing_basis,usage)
      VALUES (gen_random_uuid(),'bouncer','email_verifier',10,'email.verify','ok','bouncer_credit','{"email":"x@example.com"}'::jsonb)`);

    const client = await pool.connect();
    try {
      const sections = await collectAnchorReplenishmentBottleneckAudit(client, {
        days: 7,
        resolveMissionAllowedCities,
      });
      assert.ok(Array.isArray(sections.controls));
      assert.ok(Array.isArray(sections.bouncerUsage));
      assert.equal(sections.bouncerUsage[0].calls, 1);
    } finally {
      client.release();
    }
  });
});