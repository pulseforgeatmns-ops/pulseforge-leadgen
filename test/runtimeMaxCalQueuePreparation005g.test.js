'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare, prepareMaxCalQueue } = require('../scripts/prepareRuntimeSchema005d');

test('005G preparation records completed and failed steps without claiming completion', async () => {
  const prior = process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
  process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'synthetic_owner';
  const receipts = [];
  try {
    await assert.rejects(prepare({
      pool: { query: async () => ({ rows: [{ role_name: 'synthetic_owner', can_create: true }] }) },
      ensureUsersTable: async () => {},
      ensureClientArchitecture: async () => {},
      steps: [['first', async () => {}],
        ['failed', async () => { throw new Error('synthetic_step_failure'); }]],
      onStep: receipt => receipts.push(receipt),
    }), /synthetic_step_failure/);
    assert.deepEqual(receipts.map(row => [row.component, row.outcome]), [
      ['users', 'prepared'], ['client_architecture', 'prepared'],
      ['first', 'prepared'], ['failed', 'failed'],
    ]);
    assert.equal(receipts.at(-1).partialApplicationPossible, true);
  } finally {
    if (prior === undefined) delete process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
    else process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = prior;
  }
});

test('005G owner preparation refuses a populated legacy Max call queue',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005g-cal-queue-');
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const priorApproval = process.env.PF_SCHEMA_PREPARATION_APPROVED;
    const priorRole = process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
    t.after(() => {
      if (priorApproval === undefined) delete process.env.PF_SCHEMA_PREPARATION_APPROVED;
      else process.env.PF_SCHEMA_PREPARATION_APPROVED = priorApproval;
      if (priorRole === undefined) delete process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
      else process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = priorRole;
    });
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    await owner.query(`CREATE TABLE cal_queue (
      id SERIAL PRIMARY KEY, prospect_id INTEGER NOT NULL, status TEXT);
      INSERT INTO cal_queue(prospect_id,status) VALUES(17,'pending')`);
    process.env.PF_SCHEMA_PREPARATION_APPROVED = '0';
    await assert.rejects(prepareMaxCalQueue(owner),
      /explicit_schema_preparation_required/);
    process.env.PF_SCHEMA_PREPARATION_APPROVED = '1';
    await assert.rejects(prepareMaxCalQueue(owner),
      /schema_preparation_populated_legacy_cal_queue/);
    assert.equal((await owner.query(`SELECT prospect_id,status FROM cal_queue`)).rows[0].prospect_id, 17);
    assert.equal((await owner.query(`SELECT data_type FROM information_schema.columns
      WHERE table_name='cal_queue' AND column_name='prospect_id'`)).rows[0].data_type,
    'integer');
  });

test('005H transactional preparation rolls back an interrupted step and records only committed work',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005h-preparation-');
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const priorRole = process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    t.after(() => {
      if (priorRole === undefined) delete process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
      else process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = priorRole;
    });
    const receipts = [];
    const args = { pool: owner, ensureUsersTable: async () => {},
      ensureClientArchitecture: async () => {}, onStep: row => receipts.push(row) };
    await assert.rejects(prepare({ ...args, steps: [
      ['interrupted', async db => {
        await db.query('CREATE TABLE synthetic_005h(id integer PRIMARY KEY)');
        await db.query('INSERT INTO synthetic_005h VALUES(1)');
        throw new Error('synthetic_interruption');
      }, { transactional: true }],
    ] }), /synthetic_interruption/);
    assert.deepEqual(receipts.at(-1), { component: 'interrupted', outcome: 'failed',
      sqlstate: 'unknown', partialApplicationPossible: false, rolledBack: true });
    assert.equal((await owner.query(`SELECT to_regclass('public.synthetic_005h') AS name`)).rows[0].name, null);
    const resumed = await prepare({ ...args, steps: [
      ['interrupted', async db => {
        await db.query('CREATE TABLE synthetic_005h(id integer PRIMARY KEY)');
        await db.query('INSERT INTO synthetic_005h VALUES(1)');
      }, { transactional: true }],
    ] });
    assert.equal(resumed.components.at(-1), 'interrupted');
    assert.equal(receipts.at(-1).committed, true);
    assert.equal((await owner.query('SELECT count(*)::int AS n FROM synthetic_005h')).rows[0].n, 1);
    const blocker = await owner.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query('SELECT pg_advisory_xact_lock(20261216, 5)');
      const delayed = prepare({ ...args, steps: [[
        'locked', db => db.query('CREATE TABLE locked_005h(id integer)'),
        { transactional: true },
      ]] });
      assert.equal(await Promise.race([delayed.then(() => 'committed'),
        new Promise(resolve => setTimeout(() => resolve('waiting'), 100))]), 'waiting');
      assert.equal((await owner.query(`SELECT to_regclass('public.locked_005h') AS name`)).rows[0].name, null);
      await blocker.query('COMMIT');
      await delayed;
      assert.equal((await owner.query(`SELECT to_regclass('public.locked_005h') AS name`)).rows[0].name,
        'locked_005h');
    } finally {
      await blocker.query('ROLLBACK').catch(() => {});
      blocker.release();
    }
  });

test('005I legacy autocommit failure stays explicitly partial until inspected and retried',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005i-forward-recovery-');
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const previous = process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    t.after(() => {
      if (previous === undefined) delete process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
      else process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = previous;
    });
    const receipts = [];
    const options = { pool: owner, ensureUsersTable: async () => {},
      ensureClientArchitecture: async () => {}, onStep: row => receipts.push(row) };
    await assert.rejects(prepare({ ...options, steps: [[
      'legacy_partial', async () => {
        await owner.query('CREATE TABLE IF NOT EXISTS partial_005i(id integer PRIMARY KEY)');
        await owner.query('INSERT INTO partial_005i VALUES(1) ON CONFLICT DO NOTHING');
        throw new Error('synthetic_after_first_commit');
      },
    ]] }), /synthetic_after_first_commit/);
    assert.equal(receipts.at(-1).partialApplicationPossible, true);
    assert.equal((await owner.query('SELECT count(*)::int AS n FROM partial_005i')).rows[0].n, 1);
    await prepare({ ...options, steps: [[
      'legacy_partial', async () => {
        await owner.query('CREATE TABLE IF NOT EXISTS partial_005i(id integer PRIMARY KEY)');
        await owner.query('INSERT INTO partial_005i VALUES(1) ON CONFLICT DO NOTHING');
      },
    ]] });
    assert.equal((await owner.query('SELECT count(*)::int AS n FROM partial_005i')).rows[0].n, 1);
    assert.equal(receipts.at(-1).outcome, 'prepared');
    assert.equal(receipts.at(-1).committed, undefined);
  });
