'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const { ensureUsersTable } = require('../middleware/auth');

test('005U users owner recovery preserves accounts and role check', { timeout: 30000 }, async t => {
  const pg = await startDisposablePostgres('005u-users-');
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
  const args = { pool: owner, receiptRevision: '8'.repeat(40),
    ensureUsersTable: db => ensureUsersTable(db, { ownerPreparation: true }),
    ensureClientArchitecture: async () => {} };
  const run = action => prepare({ ...args, ensureUsersTable: action });
  await assert.rejects(run(async db => {
    await ensureUsersTable(db, { ownerPreparation: true });
    throw new Error('synthetic_post_ddl_failure');
  }), /synthetic_post_ddl_failure/);
  assert.equal((await owner.query(`SELECT to_regclass('public.users') AS value`)).rows[0].value,
    null);
  const failed = (await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
    WHERE component='users' ORDER BY started_at DESC LIMIT 1`)).rows[0];
  assert.equal(failed.outcome, 'failed');
  assert.equal(failed.committed_at, null);
  await run(args.ensureUsersTable);
  const committed = (await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
    WHERE component='users' ORDER BY started_at DESC LIMIT 1`)).rows[0];
  assert.equal(committed.outcome, 'committed');
  assert.ok(committed.committed_at);
  assert.equal(committed.retry_of, failed.receipt_id);
  await owner.query(`INSERT INTO users(name,email,password_hash,role,email_verified)
    VALUES('Synthetic','synthetic@example.invalid','synthetic-hash','admin',NULL)`);
  await assert.rejects(run(async db => {
    await ensureUsersTable(db, { ownerPreparation: true });
    throw new Error('synthetic_backfill_failure');
  }), /synthetic_backfill_failure/);
  assert.equal((await owner.query(`SELECT email_verified FROM users
    WHERE email='synthetic@example.invalid'`)).rows[0].email_verified, null);
  await run(args.ensureUsersTable);
  assert.equal((await owner.query(`SELECT email_verified FROM users
    WHERE email='synthetic@example.invalid'`)).rows[0].email_verified, true);
  assert.equal((await owner.query(`SELECT count(*)::int AS n FROM users`)).rows[0].n, 1);
  await assert.rejects(owner.query(`INSERT INTO users(name,email,password_hash,role)
    VALUES('Invalid','invalid@example.invalid','synthetic-hash','invalid')`),
  { code: '23514' });
  await owner.query(`CREATE ROLE lw_005u_users LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT CONNECT ON DATABASE postgres TO lw_005u_users;
    GRANT USAGE ON SCHEMA public TO lw_005u_users;
    GRANT SELECT(email_verified), UPDATE(email_verified) ON users TO lw_005u_users`);
  const runtime = new Pool({ connectionString: pg.connectionString.replace(
    'postgres@', 'lw_005u_users@') });
  runtime.on('error', () => {});
  t.after(async () => runtime.end());
  process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
  await ensureUsersTable(runtime);
  assert.equal((await runtime.query(`SELECT has_schema_privilege(
    current_user,'public','CREATE') AS allowed`)).rows[0].allowed, false);
});
