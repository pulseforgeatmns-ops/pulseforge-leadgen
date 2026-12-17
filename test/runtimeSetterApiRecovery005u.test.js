'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const { ensureUsersTable } = require('../middleware/auth');
const setter = require('../routes/setter');
const api = require('../routes/api');

test('005U Setter and API owner phases recover individually',
  { timeout: 30000 }, async t => {
    const pg = await startDisposablePostgres('005u-setter-api-');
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
      CREATE TABLE prospects(id UUID PRIMARY KEY,source TEXT,client_id INTEGER);
      CREATE TABLE agent_log(id INTEGER PRIMARY KEY,status TEXT);
      CREATE TABLE pending_comments(id INTEGER PRIMARY KEY);
      INSERT INTO clients VALUES(901);
      INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000001','scout',901);
      INSERT INTO agent_log VALUES(1,'pending');
      INSERT INTO pending_comments VALUES(1)`);
    const args = { pool: owner, receiptRevision: 'e'.repeat(40),
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
    const phases = [
      { name: 'setter', action: db => setter.prepareRuntimeSchema(db,
        { ownerPreparation: true }), prepared: db => setter.prepareRuntimeSchema(db),
      objects: ['call_dispositions', 'activity_log'],
      columns: [['prospects', 'setter_status'], ['prospects', 'callback_at']],
      table: 'prospects' },
      { name: 'api_routes', action: db => api.prepareRuntimeSchema(db,
        { ownerPreparation: true }), prepared: db => api.prepareRuntimeSchema(db),
      columns: [['pending_comments', 'slot'],
        ['pending_comments', 'format'], ['pending_comments', 'posted_at'],
        ['pending_comments', 'stats']], table: 'pending_comments' },
    ];
    for (const phase of phases) await t.test(phase.name, async () => {
      const run = action => prepare({ ...args,
        steps: [[phase.name, action, { transactional: true }]] });
      await assert.rejects(run(async db => {
        await phase.action(db);
        throw new Error('synthetic_post_ddl_failure');
      }), /synthetic_post_ddl_failure/);
      for (const object of phase.objects || []) assert.equal((await owner.query(
        'SELECT to_regclass($1) AS value', [`public.${object}`])).rows[0].value,
      null, object);
      for (const [table, column] of phase.columns) assert.equal((await owner.query(`
        SELECT count(*)::int AS n FROM information_schema.columns
        WHERE table_name=$1 AND column_name=$2`, [table, column])).rows[0].n, 0,
      column);
      const failed = (await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
        WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,
      [phase.name])).rows[0];
      assert.equal(failed.outcome, 'failed');
      assert.equal(failed.committed_at, null);
      await run(phase.action);
      const committed = (await owner.query(`SELECT outcome,committed_at,retry_of
        FROM ${TABLE} WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,
      [phase.name])).rows[0];
      assert.equal(committed.outcome, 'committed');
      assert.ok(committed.committed_at);
      assert.equal(committed.retry_of, failed.receipt_id);
      const count = (await owner.query(`SELECT count(*)::int AS n FROM ${phase.table}`))
        .rows[0].n;
      await run(phase.action);
      assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${phase.table}`))
        .rows[0].n, count);
    });
    assert.equal((await owner.query(`SELECT setter_status FROM prospects`))
      .rows[0].setter_status, 'new');
    await assert.rejects(owner.query(`UPDATE pending_comments SET slot=3 WHERE id=1`),
      { code: '23514' });
    await owner.query(`CREATE ROLE lw_005u_setter LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005u_setter;
      GRANT USAGE ON SCHEMA public TO lw_005u_setter;
      GRANT SELECT(source,setter_status,setter_updated_at),
        UPDATE(setter_status,setter_updated_at) ON prospects TO lw_005u_setter`);
    const runtime = new Pool({ connectionString: pg.connectionString.replace(
      'postgres@', 'lw_005u_setter@') });
    runtime.on('error', () => {});
    t.after(async () => runtime.end());
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    for (const phase of phases) await phase.prepared(runtime);
    assert.equal((await runtime.query(`SELECT has_schema_privilege(
      current_user,'public','CREATE') AS allowed`)).rows[0].allowed, false);
  });
