'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { ingestNormalizedSignal } = require('../utils/maxSignalIngestion');

const root = path.join(__dirname, '..');
const prospectId = '90100000-0000-4000-8000-000000000002';
const companyId = '90100000-0000-4000-8000-000000000001';

test('005M canonical Max signal migration supports restricted write, rollback, and retry',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005m-max-signal-');
    assert.equal(pg.serverMajor, 18);
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    let runtime;
    t.after(async () => { if (runtime) await runtime.end(); await owner.end(); await pg.stop(); });
    await owner.query(fs.readFileSync(path.join(root,
      'test/fixtures/revenueBaseSchema.sql'), 'utf8'));
    await owner.query(fs.readFileSync(path.join(root,
      'migrations/2026-07-15-max-prospect-orchestration-v1.sql'), 'utf8'));
    await owner.query(`INSERT INTO clients(id,name) VALUES(901,'Synthetic tenant')`);
    await owner.query(`INSERT INTO companies(id,client_id,name)
      VALUES($1,901,'Synthetic company')`, [companyId]);
    await owner.query(`INSERT INTO prospects(id,client_id,company_id,first_name)
      VALUES($2,901,$1,'Synthetic')`, [companyId, prospectId]);
    await owner.query(`CREATE ROLE lw_005m_max LOGIN NOSUPERUSER NOCREATEDB
      NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005m_max;
      GRANT USAGE ON SCHEMA public TO lw_005m_max;
      GRANT SELECT (id,client_id) ON prospects TO lw_005m_max;
      GRANT SELECT (id,created_at) ON prospect_signal_events TO lw_005m_max;`);
    runtime = new Pool({ connectionString: pg.connectionString.replace(
      'postgres@', 'lw_005m_max@') });
    runtime.on('error', () => {});
    const signal = { client_id: 901, prospect_id: prospectId,
      company_id: companyId, event_type: 'email_proxy_opened',
      event_timestamp: '2026-12-16T00:00:00.000Z', source: 'synthetic',
      source_record_id: '005m-signal-1', metadata: { provenance: 'live' } };
    await owner.query(`REVOKE SELECT (id,client_id) ON prospects
      FROM lw_005m_max`);
    await assert.rejects(ingestNormalizedSignal(signal, { db: runtime,
      evaluate: false }), { code: '42501' });
    await owner.query(`GRANT SELECT (id,client_id) ON prospects
      TO lw_005m_max`);
    await owner.query(`INSERT INTO clients(id,name)
      VALUES(902,'Other synthetic tenant')`);
    await assert.rejects(ingestNormalizedSignal({ ...signal,
      client_id: 902, source_record_id: 'cross-tenant' },
    { db: runtime, evaluate: false }),
    { code: 'MAX_SIGNAL_PROSPECT_TENANT_MISMATCH' });
    await assert.rejects(ingestNormalizedSignal({ ...signal,
      prospect_id: '90100000-0000-4000-8000-000000000099',
      source_record_id: 'missing-prospect' },
    { db: runtime, evaluate: false }),
    { code: 'MAX_SIGNAL_PROSPECT_TENANT_MISMATCH' });
    await assert.rejects(ingestNormalizedSignal(signal, { db: runtime,
      evaluate: false }), { code: '42501' });
    assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM prospect_signal_events`)).rows[0].n, 0);
    await owner.query(`GRANT INSERT (id,client_id,prospect_id,company_id,
      event_type,event_timestamp,source,source_record_id,metadata)
      ON prospect_signal_events TO lw_005m_max`);
    const client = await runtime.connect();
    try {
      await client.query('BEGIN');
      const interrupted = await ingestNormalizedSignal(signal,
        { db: client, evaluate: false });
      assert.equal(interrupted.inserted, true);
      await client.query('ROLLBACK');
    } finally { client.release(); }
    assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM prospect_signal_events`)).rows[0].n, 0);
    const first = await ingestNormalizedSignal(signal, { db: runtime,
      evaluate: false });
    assert.equal(first.inserted, true);
    const repeat = await ingestNormalizedSignal(signal, { db: runtime,
      evaluate: false });
    assert.equal(repeat.duplicate, true);
    const row = (await owner.query(`SELECT client_id,prospect_id,company_id,
      source,source_record_id,metadata FROM prospect_signal_events`)).rows[0];
    assert.equal(row.client_id, 901);
    assert.equal(row.prospect_id, prospectId);
    assert.equal(row.company_id, companyId);
    assert.equal(row.source_record_id, '005m-signal-1');
    assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM prospect_signal_events`)).rows[0].n, 1);
    await assert.rejects(runtime.query(`UPDATE prospect_signal_events
      SET source='changed' WHERE id=$1`, [first.signal_id]), { code: '42501' });
    await assert.rejects(owner.query(`UPDATE prospect_signal_events
      SET source='changed' WHERE id=$1`, [first.signal_id]),
    /append-only/);
    assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,
      'public','CREATE') AS allowed`)).rows[0].allowed, false);
  });
