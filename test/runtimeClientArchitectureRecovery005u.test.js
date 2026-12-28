'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const { ensureClientArchitecture } = require('../utils/clientContext');

test('005U client architecture owner recovery retains synthetic legacy rows',
  { timeout: 30000 }, async t => {
    const pg = await startDisposablePostgres('005u-client-');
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
    await owner.query(`CREATE TABLE prospects(id UUID PRIMARY KEY,status TEXT);
      INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000001','hot');
      CREATE TABLE companies(id INTEGER PRIMARY KEY);
      CREATE TABLE touchpoints(id INTEGER PRIMARY KEY);
      CREATE TABLE agent_log(id INTEGER PRIMARY KEY);
      CREATE TABLE agent_actions(id INTEGER PRIMARY KEY);
      CREATE TABLE pending_comments(id INTEGER PRIMARY KEY);
      CREATE TABLE post_analytics(id INTEGER PRIMARY KEY);
      CREATE TABLE activity_log(id INTEGER PRIMARY KEY)`);
    const args = { pool: owner, receiptRevision: 'a'.repeat(40),
      ensureUsersTable: async () => {},
      ensureClientArchitecture: db => ensureClientArchitecture(db,
        { ownerPreparation: true }) };
    const run = action => prepare({ ...args, ensureClientArchitecture: action });
    await assert.rejects(run(async db => {
      await ensureClientArchitecture(db, { ownerPreparation: true });
      throw new Error('synthetic_post_ddl_failure');
    }), /synthetic_post_ddl_failure/);
    assert.equal((await owner.query(`SELECT to_regclass('public.clients') AS value`))
      .rows[0].value, null);
    assert.equal((await owner.query(`SELECT status FROM prospects`)).rows[0].status,
      'hot');
    const failed = (await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
      WHERE component='client_architecture' ORDER BY started_at DESC LIMIT 1`)).rows[0];
    assert.equal(failed.outcome, 'failed');
    assert.equal(failed.committed_at, null);
    await run(args.ensureClientArchitecture);
    const committed = (await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
      WHERE component='client_architecture' ORDER BY started_at DESC LIMIT 1`)).rows[0];
    assert.equal(committed.outcome, 'committed');
    assert.ok(committed.committed_at);
    assert.equal(committed.retry_of, failed.receipt_id);
    assert.equal((await owner.query(`SELECT status,client_id FROM prospects`)).rows[0]
      .status, 'warm');
    await owner.query(`INSERT INTO clients(id,name,slug,active)
      VALUES(901,'Synthetic','synthetic',true)`);
    await owner.query(`SELECT setval('clients_id_seq',1000,true)`);
    await assert.rejects(run(async db => {
      await ensureClientArchitecture(db, { ownerPreparation: true });
      throw new Error('synthetic_sequence_failure');
    }), /synthetic_sequence_failure/);
    assert.equal((await owner.query(`SELECT last_value::int AS value
      FROM clients_id_seq`)).rows[0].value, 1000);
    await run(args.ensureClientArchitecture);
    assert.equal((await owner.query(`SELECT name FROM clients WHERE id=901`)).rows[0]
      .name, 'Synthetic');
    const nextId = (await owner.query(`INSERT INTO clients(name,slug)
      VALUES('Next Synthetic','next-synthetic') RETURNING id`)).rows[0].id;
    assert.ok(nextId > 901 && nextId < 1000);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM prospects`))
      .rows[0].n, 1);
    await assert.rejects(owner.query(`INSERT INTO clients(id,name,slug,vertical)
      VALUES(902,'Invalid','invalid','invalid')`), { code: '23514' });
    await owner.query(`CREATE ROLE lw_005u_client LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005u_client;
      GRANT USAGE ON SCHEMA public TO lw_005u_client;
      GRANT SELECT(id) ON clients TO lw_005u_client`);
    const runtime = new Pool({ connectionString: pg.connectionString.replace(
      'postgres@', 'lw_005u_client@') });
    runtime.on('error', () => {});
    t.after(async () => runtime.end());
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    await ensureClientArchitecture(runtime, { ownerPreparation: true });
    assert.equal((await runtime.query(`SELECT has_schema_privilege(
      current_user,'public','CREATE') AS allowed`)).rows[0].allowed, false);
  });
