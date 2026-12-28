'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const { ensureUsersTable } = require('../middleware/auth');
const { ensureCloserSchema } = require('../utils/closerSchema');

test('005U closer owner recovery preserves commissions and prospect state',
  { timeout: 30000 }, async t => {
    const pg = await startDisposablePostgres('005u-closer-');
    assert.equal(pg.serverMajor, 18);
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const keys = ['PF_SCHEMA_PREPARATION_APPROVED', 'PF_PREPARED_RUNTIME_SCHEMA',
      'PF_SCHEMA_PREPARATION_EXPECTED_ROLE'];
    const before = keys.map(key => process.env[key]);
    process.env.PF_SCHEMA_PREPARATION_APPROVED = '1';
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '0';
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    t.after(() => keys.forEach((key, i) => {
      if (before[i] === undefined) delete process.env[key];
      else process.env[key] = before[i];
    }));
    await ensureUsersTable(owner);
    await owner.query(`CREATE TABLE clients(id INTEGER PRIMARY KEY);
      CREATE TABLE prospects(id UUID PRIMARY KEY,client_id INTEGER);
      INSERT INTO clients VALUES(901);
      INSERT INTO users(name,email,password_hash,role)
      VALUES('Synthetic','synthetic@example.invalid','synthetic-hash','admin');
      INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000001',901)`);
    const args = { pool: owner, receiptRevision: '9'.repeat(40),
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
    const action = db => ensureCloserSchema(db, { ownerPreparation: true });
    const run = fn => prepare({ ...args,
      steps: [['closer', fn, { transactional: true }]] });
    await assert.rejects(run(async db => {
      await action(db);
      throw new Error('synthetic_post_ddl_failure');
    }), /synthetic_post_ddl_failure/);
    assert.equal((await owner.query(`SELECT to_regclass('public.commissions') AS value`))
      .rows[0].value, null);
    for (const column of ['closer_id', 'booked_at', 'closed_at', 'mrr_value',
      'close_notes', 'closer_status']) assert.equal((await owner.query(`
      SELECT count(*)::int AS n FROM information_schema.columns
      WHERE table_name='prospects' AND column_name=$1`, [column])).rows[0].n, 0);
    const failed = (await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
      WHERE component='closer' ORDER BY started_at DESC LIMIT 1`)).rows[0];
    assert.equal(failed.outcome, 'failed');
    assert.equal(failed.committed_at, null);
    await run(action);
    const committed = (await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
      WHERE component='closer' ORDER BY started_at DESC LIMIT 1`)).rows[0];
    assert.equal(committed.outcome, 'committed');
    assert.ok(committed.committed_at);
    assert.equal(committed.retry_of, failed.receipt_id);
    await owner.query(`INSERT INTO commissions
      (closer_id,prospect_id,client_id,mrr_amount)
      VALUES(1,'90100000-0000-4000-8000-000000000001',901,100);
      UPDATE prospects SET closer_status='booked'
      WHERE id='90100000-0000-4000-8000-000000000001'`);
    await run(action);
    assert.equal((await owner.query(`SELECT commission_amt::text AS amount
      FROM commissions`)).rows[0].amount, '15.00');
    assert.equal((await owner.query(`SELECT closer_status FROM prospects`)).rows[0]
      .closer_status, 'booked');
    await assert.rejects(owner.query(`INSERT INTO commissions(status)
      VALUES('invalid')`), { code: '23514' });
    await owner.query(`CREATE ROLE lw_005u_closer LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005u_closer;
      GRANT USAGE ON SCHEMA public TO lw_005u_closer`);
    const runtime = new Pool({ connectionString: pg.connectionString.replace(
      'postgres@', 'lw_005u_closer@') });
    runtime.on('error', () => {});
    t.after(async () => runtime.end());
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    await ensureCloserSchema(runtime);
    assert.equal((await runtime.query(`SELECT has_schema_privilege(
      current_user,'public','CREATE') AS allowed`)).rows[0].allowed, false);
  });
