'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Client, Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare, prepareMaxCalQueue } = require('../scripts/prepareRuntimeSchema005d');
const { createReceiptStore, TABLE, SCHEMA_VERSION, stepDigest,
  errorClassification } =
  require('../scripts/lib/runtimePreparationReceipts005k');

test('005G preparation records completed and failed steps without claiming completion', async () => {
  const prior = process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
  process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'synthetic_owner';
  const receipts = [];
  const transactions = [];
  const pool = {
    async query(sql) {
      assert.match(sql, /current_user AS role_name/);
      return { rows: [{ role_name: 'synthetic_owner', can_create: true }] };
    },
    async connect() {
      const trace = [];
      const client = {
        async query(sql) { trace.push(sql); },
        release() { trace.push('release'); },
      };
      transactions.push({ client, trace });
      return client;
    },
  };
  const ownerStep = (index, name) => async (db, options) => {
    assert.equal(db, transactions[index].client);
    assert.equal(options.ownerPreparation, true);
    transactions[index].trace.push(name);
  };
  try {
    await assert.rejects(prepare({
      pool,
      ensureUsersTable: ownerStep(0, 'users'),
      ensureClientArchitecture: ownerStep(1, 'client_architecture'),
      steps: [['first', async () => {}],
        ['failed', async () => { throw new Error('synthetic_step_failure'); }]],
      onStep: receipt => receipts.push(receipt),
    }), /synthetic_step_failure/);
    const lock = 'SELECT pg_advisory_xact_lock(20261216, 5)';
    assert.deepEqual(transactions.map(tx => tx.trace), [
      ['BEGIN', lock, 'users', 'COMMIT', 'release'],
      ['BEGIN', lock, 'client_architecture', 'COMMIT', 'release'],
    ]);
    assert.deepEqual(receipts.map(row => [row.component, row.outcome]), [
      ['users', 'prepared'], ['client_architecture', 'prepared'],
      ['first', 'prepared'], ['failed', 'failed'],
    ]);
    assert.deepEqual(receipts.map(row => row.committed), [true, true, undefined, undefined]);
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

test('005J email verification backfill rolls back and retries without losing legacy rows',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005j-email-backfill-');
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const priorRole = process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
    const priorMode = process.env.PF_PREPARED_RUNTIME_SCHEMA;
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '0';
    t.after(() => {
      if (priorRole === undefined) delete process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
      else process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = priorRole;
      if (priorMode === undefined) delete process.env.PF_PREPARED_RUNTIME_SCHEMA;
      else process.env.PF_PREPARED_RUNTIME_SCHEMA = priorMode;
    });
    await owner.query(`CREATE TABLE prospects(id uuid PRIMARY KEY);
      CREATE TABLE verifier_call_log(id bigserial PRIMARY KEY,email text NOT NULL,
        vendor text NOT NULL,response_payload jsonb,duration_ms integer);
      INSERT INTO verifier_call_log(email,vendor)
        VALUES('legacy@synthetic.invalid','synthetic');`);
    const receipts = [];
    const args = { pool: owner, ensureUsersTable: async () => {},
      ensureClientArchitecture: async () => {}, onStep: row => receipts.push(row) };
    const action = db => require('../utils/emailVerificationSchema')
      .ensureEmailVerificationColumns(db);
    await assert.rejects(prepare({ ...args, steps: [[
      'email_verification', async db => {
        await action(db);
        throw new Error('synthetic_after_backfill');
      }, { transactional: true },
    ]] }), /synthetic_after_backfill/);
    assert.equal(receipts.at(-1).rolledBack, true);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM verifier_call_log`)).rows[0].n, 1);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM information_schema.columns
      WHERE table_name='verifier_call_log' AND column_name='status'`)).rows[0].n, 0);
    await prepare({ ...args, steps: [['email_verification', action, { transactional: true }]] });
    assert.equal((await owner.query(`SELECT status FROM verifier_call_log`)).rows[0].status,
      'unknown');
    await prepare({ ...args, steps: [['email_verification', action, { transactional: true }]] });
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM verifier_call_log`)).rows[0].n, 1);
    assert.equal(receipts.at(-1).committed, true);
  });

test('005J Scout staging schema and indexes roll back together before retry',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005j-scout-staging-');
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
    const action = db => require('../utils/scoutUnenrichedSchema')
      .ensureScoutUnenrichedTable(db);
    await assert.rejects(prepare({ ...args, steps: [[
      'scout_unenriched', async db => {
        await action(db);
        throw new Error('synthetic_after_index');
      }, { transactional: true },
    ]] }), /synthetic_after_index/);
    assert.equal(receipts.at(-1).rolledBack, true);
    assert.equal((await owner.query(`SELECT to_regclass('public.scout_unenriched') AS name`)).rows[0].name,
      null);
    await prepare({ ...args, steps: [['scout_unenriched', action, { transactional: true }]] });
    assert.equal((await owner.query(`SELECT to_regclass('public.idx_scout_unenriched_domain') AS name`)).rows[0].name,
      'idx_scout_unenriched_domain');
    assert.equal(receipts.at(-1).committed, true);
  });

test('005K durable receipts bind committed effects and make retries auditable',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005k-receipts-');
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const prior = {
      approved: process.env.PF_SCHEMA_PREPARATION_APPROVED,
      prepared: process.env.PF_PREPARED_RUNTIME_SCHEMA,
      expected: process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE,
    };
    process.env.PF_SCHEMA_PREPARATION_APPROVED = '1';
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '0';
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    t.after(() => {
      for (const [key, name] of Object.entries({
        approved: 'PF_SCHEMA_PREPARATION_APPROVED',
        prepared: 'PF_PREPARED_RUNTIME_SCHEMA',
        expected: 'PF_SCHEMA_PREPARATION_EXPECTED_ROLE',
      })) {
        if (prior[key] === undefined) delete process.env[name];
        else process.env[name] = prior[key];
      }
    });
    const revision = 'a'.repeat(40);
    assert.equal(errorClassification('SECRET_SUPER'), 'unknown');
    const base = { pool: owner, receiptRevision: revision,
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
    const receipts = [];
    await assert.rejects(prepare({ ...base, onStep: row => receipts.push(row),
      steps: [['target', async db => {
        await db.query('CREATE TABLE receipt_target(id integer PRIMARY KEY)');
        throw Object.assign(new Error('synthetic_secret_must_not_persist'), { code: 'P0001' });
      }, { transactional: true }]] }), /synthetic_secret_must_not_persist/);
    assert.equal((await owner.query(`SELECT to_regclass('public.receipt_target') AS name`)).rows[0].name,
      null);
    let rows = (await owner.query(`SELECT * FROM ${TABLE} WHERE component='target'`)).rows;
    assert.equal(rows.length, 1);
    assert.equal(rows[0].outcome, 'failed');
    assert.equal(rows[0].committed_at, null);
    assert.equal(rows[0].error_class, 'P0001');
    assert.equal(rows[0].migration_owner, 'postgres');
    assert.equal(rows[0].source_revision.trim(), revision);
    assert.equal(rows[0].schema_version, SCHEMA_VERSION);
    assert.equal(rows[0].step_digest.trim(), stepDigest(revision, 'target'));
    assert.equal(rows[0].evidence_ref, rows[0].receipt_id);
    assert.equal(JSON.stringify(rows).includes('synthetic_secret'), false);
    await prepare({ ...base, steps: [['target', db =>
      db.query('CREATE TABLE receipt_target(id integer PRIMARY KEY)'),
    { transactional: true }]] });
    rows = (await owner.query(`SELECT * FROM ${TABLE} WHERE component='target'
      ORDER BY started_at`)).rows;
    assert.equal(rows.length, 2);
    assert.equal(rows[1].retry_of, rows[0].receipt_id);
    assert.equal(rows[1].outcome, 'committed');
    assert.ok(rows[1].committed_at >= rows[1].started_at);
    await assert.rejects(owner.query(`UPDATE ${TABLE} SET outcome='failed'
      WHERE receipt_id=$1`, [rows[1].receipt_id]), { code: '55000' });
    await assert.rejects(owner.query(`DELETE FROM ${TABLE} WHERE receipt_id=$1`,
      [rows[1].receipt_id]), { code: '55000' });
    assert.equal((await owner.query(`SELECT to_regclass('public.receipt_target') AS name`)).rows[0].name,
      'receipt_target');
    const interrupted = await createReceiptStore(owner, { role: 'postgres', revision });
    const strandedId = await interrupted.start('interrupted');
    assert.equal((await owner.query(`SELECT outcome FROM ${TABLE} WHERE receipt_id=$1`,
      [strandedId])).rows[0].outcome, 'started');
    await prepare({ ...base, steps: [['interrupted', db =>
      db.query('CREATE TABLE receipt_interrupted(id integer PRIMARY KEY)'),
    { transactional: true }]] });
    const retried = (await owner.query(`SELECT retry_of,outcome FROM ${TABLE}
      WHERE component='interrupted' AND outcome='committed'`)).rows[0];
    assert.equal(retried.retry_of, strandedId);
    await owner.query('CREATE ROLE receipt_runtime NOLOGIN');
    const restricted = await owner.connect();
    try {
      await restricted.query('SET ROLE receipt_runtime');
      await assert.rejects(restricted.query(`SELECT * FROM ${TABLE}`), /permission denied/);
    } finally {
      await restricted.query('RESET ROLE');
      restricted.release();
    }
  });

test('005K ICP history and Scout expansion roll back full owner phases before retry',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005k-earlier-phases-');
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const priorRole = process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    t.after(() => {
      if (priorRole === undefined) delete process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE;
      else process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = priorRole;
    });
    await owner.query(`CREATE TABLE clients(id integer PRIMARY KEY);
      CREATE TABLE prospects(id uuid PRIMARY KEY);
      INSERT INTO clients(id) VALUES(901);
      INSERT INTO prospects(id) VALUES('90100000-0000-4000-8000-000000000001');`);
    const args = { pool: owner, ensureUsersTable: async () => {},
      ensureClientArchitecture: async () => {} };
    const phases = [
      ['icp_score_history', db => require('../utils/icpScoring')
        .ensureIcpScoreHistoryTable(db), 'icp_score_history',
      'icp_score_history_created_idx'],
      ['scout_expansion', db => require('../scoutExpansion')
        .ensureScoutExpansionTables(db), 'scout_expansion_queue',
      'idx_scout_expansion_queue_pending'],
    ];
    for (const [name, action, table, index] of phases) {
      await assert.rejects(prepare({ ...args, steps: [[name, async db => {
        await action(db);
        throw new Error('synthetic_phase_interruption');
      }, { transactional: true }]] }), /synthetic_phase_interruption/);
      assert.equal((await owner.query('SELECT to_regclass($1) AS name',
        [`public.${table}`])).rows[0].name, null);
      await prepare({ ...args, steps: [[name, action, { transactional: true }]] });
      assert.equal((await owner.query('SELECT to_regclass($1) AS name',
        [`public.${index}`])).rows[0].name, index);
      await prepare({ ...args, steps: [[name, action, { transactional: true }]] });
    }
    const history = await owner.query(`INSERT INTO icp_score_history
      (prospect_id,old_score,new_score,reason)
      VALUES ('90100000-0000-4000-8000-000000000001',10,20,'synthetic')
      RETURNING id`);
    assert.equal(history.rows[0].id, 1);
    const expansion = await owner.query(`INSERT INTO scout_expansion_queue
      (client_id,vertical,location) VALUES(901,'synthetic','Synthetic City')
      RETURNING id`);
    assert.equal(expansion.rows[0].id, 1);
    await assert.rejects(owner.query(`INSERT INTO scout_expansion_queue
      (client_id,vertical,location) VALUES(902,'synthetic','Synthetic City')`),
    { code: '23503' });
  });

test('005K ambiguous commit leaves its durable committed receipt for recovery inspection',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005k-commit-ambiguity-');
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const prior = {
      approved: process.env.PF_SCHEMA_PREPARATION_APPROVED,
      prepared: process.env.PF_PREPARED_RUNTIME_SCHEMA,
      expected: process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE,
    };
    process.env.PF_SCHEMA_PREPARATION_APPROVED = '1';
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '0';
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    t.after(() => {
      for (const [key, name] of Object.entries({
        approved: 'PF_SCHEMA_PREPARATION_APPROVED',
        prepared: 'PF_PREPARED_RUNTIME_SCHEMA',
        expected: 'PF_SCHEMA_PREPARATION_EXPECTED_ROLE',
      })) {
        if (prior[key] === undefined) delete process.env[name];
        else process.env[name] = prior[key];
      }
    });
    const targetSql = 'CREATE TABLE committed_target(id integer)';
    let creates = 0;
    let injections = 0;
    const wrapped = {
      query: (...args) => owner.query(...args),
      async connect() {
        const client = await owner.connect();
        // Arm only this checkout, after its target DDL has actually succeeded.
        let targetTransaction = false;
        return {
          async query(sql, ...args) {
            const result = await client.query(sql, ...args);
            if (sql === targetSql) {
              creates++;
              targetTransaction = true;
            } else if (sql === 'ROLLBACK') {
              targetTransaction = false;
            } else if (sql === 'COMMIT' && targetTransaction) {
              targetTransaction = false;
              assert.equal(result.command, 'COMMIT');
              if (injections === 0) {
                injections++;
                throw new Error('synthetic_commit_response_lost');
              }
            }
            return result;
          },
          release: () => client.release(),
        };
      },
    };
    const events = [];
    await assert.rejects(prepare({ pool: wrapped, receiptRevision: 'c'.repeat(40),
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {},
      steps: [['ambiguous', db => db.query(targetSql),
        { transactional: true }]], onStep: row => events.push(row) }),
    /synthetic_commit_response_lost/);
    assert.equal(creates, 1);
    assert.equal(injections, 1);
    assert.deepEqual(events.map(row => [row.component, row.outcome, row.durableOutcome]), [
      ['users', 'prepared', 'committed'],
      ['client_architecture', 'prepared', 'committed'],
      ['ambiguous', 'failed', 'unknown'],
    ]);
    assert.equal(events.at(-1).rolledBack, false);
    assert.equal(events.at(-1).partialApplicationPossible, true);

    // Inspect the durable result outside the pool that lost the acknowledgement.
    const observer = new Client({ connectionString: pg.connectionString });
    await observer.connect();
    try {
      const receipts = await observer.query(`SELECT outcome, committed_at IS NOT NULL AS committed,
        retry_of FROM ${TABLE} WHERE component='ambiguous'`);
      assert.deepEqual(receipts.rows, [{ outcome: 'committed', committed: true, retry_of: null }]);
      const targets = await observer.query(`SELECT relname FROM pg_class
        WHERE relnamespace='public'::regnamespace AND relname='committed_target' AND relkind='r'`);
      assert.deepEqual(targets.rows, [{ relname: 'committed_target' }]);
    } finally {
      await observer.end();
    }
  });

test('005L Cal disposition backfill and acquisition target DDL recover with durable receipts',
  { timeout: 25000 }, async t => {
    const pg = await startDisposablePostgres('005l-early-owner-');
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const prior = {
      approved: process.env.PF_SCHEMA_PREPARATION_APPROVED,
      prepared: process.env.PF_PREPARED_RUNTIME_SCHEMA,
      expected: process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE,
    };
    process.env.PF_SCHEMA_PREPARATION_APPROVED = '1';
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '0';
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    t.after(() => {
      for (const [key, name] of Object.entries({
        approved: 'PF_SCHEMA_PREPARATION_APPROVED',
        prepared: 'PF_PREPARED_RUNTIME_SCHEMA',
        expected: 'PF_SCHEMA_PREPARATION_EXPECTED_ROLE',
      })) {
        if (prior[key] === undefined) delete process.env[name];
        else process.env[name] = prior[key];
      }
    });
    await owner.query(`CREATE TABLE prospects(id UUID PRIMARY KEY);
      CREATE TABLE clients(id INTEGER PRIMARY KEY);
      CREATE TABLE call_dispositions(
        id SERIAL PRIMARY KEY, prospect_id UUID REFERENCES prospects(id),
        client_id INTEGER, call_duration_seconds INTEGER, disposition TEXT,
        notes TEXT, cal_queue_id INTEGER, source TEXT,
        created_at TIMESTAMPTZ DEFAULT NOW());
      INSERT INTO prospects(id) VALUES('90100000-0000-4000-8000-000000000001');
      INSERT INTO clients(id) VALUES(901);
      INSERT INTO call_dispositions(prospect_id,client_id,source)
        VALUES('90100000-0000-4000-8000-000000000001',901,NULL);`);
    require('../utils/callDispositions').resetPhase3dSchemaCache();
    const args = { pool: owner, receiptRevision: 'd'.repeat(40),
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
    const phases = [
      ['call_disposition', db => require('../calBatchAgent')
        .ensureCallDispositionSchema(db), 'cal_queue',
      'call_dispositions_client_created_idx'],
      ['acquisition_targets', db => require('../utils/acquisitionTargetsSchema')
        .ensureAcquisitionTargetsSchema(db), 'acquisition_targets',
      'idx_acquisition_targets_city'],
    ];
    for (const [name, action, table, index] of phases) {
      const events = [];
      await assert.rejects(prepare({ ...args, onStep: row => events.push(row),
        steps: [[name, async db => {
          await action(db);
          throw new Error('synthetic_after_phase');
        }, { transactional: true }]] }), /synthetic_after_phase/);
      assert.equal(events.at(-1).rolledBack, true);
      assert.equal((await owner.query('SELECT to_regclass($1) AS name',
        [`public.${table}`])).rows[0].name, null);
      const failed = (await owner.query(`SELECT outcome,committed_at,retry_of
        FROM ${TABLE} WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,
      [name])).rows[0];
      assert.equal(failed.outcome, 'failed');
      assert.equal(failed.committed_at, null);
      await prepare({ ...args, steps: [[name, action, { transactional: true }]] });
      const completed = (await owner.query(`SELECT outcome,committed_at,retry_of
        FROM ${TABLE} WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,
      [name])).rows[0];
      assert.equal(completed.outcome, 'committed');
      assert.ok(completed.committed_at);
      assert.ok(completed.retry_of);
      assert.equal((await owner.query('SELECT to_regclass($1) AS name',
        [`public.${index}`])).rows[0].name, index);
      await prepare({ ...args, steps: [[name, action, { transactional: true }]] });
    }
    assert.equal((await owner.query(`SELECT id,source FROM call_dispositions`)).rows[0].source,
      'cal');
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM call_dispositions`)).rows[0].n,
      1);
    const next = await owner.query(`INSERT INTO call_dispositions
      (prospect_id,client_id) VALUES('90100000-0000-4000-8000-000000000001',901)
      RETURNING id,source`);
    assert.equal(next.rows[0].id, 2);
    assert.equal(next.rows[0].source, 'cal');
    const target = await owner.query(`INSERT INTO acquisition_targets
      (business_name,google_place_id) VALUES('Synthetic','synthetic-place')
      RETURNING id`);
    assert.ok(target.rows[0].id);
    await assert.rejects(owner.query(`INSERT INTO acquisition_targets
      (business_name,google_place_id) VALUES('Duplicate','synthetic-place')`),
    { code: '23505' });
  });

test('005M business-name columns roll back and retry with durable receipts',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005m-business-name-');
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const previous = {
      approved: process.env.PF_SCHEMA_PREPARATION_APPROVED,
      prepared: process.env.PF_PREPARED_RUNTIME_SCHEMA,
      role: process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE,
    };
    process.env.PF_SCHEMA_PREPARATION_APPROVED = '1';
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '0';
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE = 'postgres';
    t.after(() => {
      for (const [key, variable] of Object.entries({
        approved: 'PF_SCHEMA_PREPARATION_APPROVED',
        prepared: 'PF_PREPARED_RUNTIME_SCHEMA',
        role: 'PF_SCHEMA_PREPARATION_EXPECTED_ROLE',
      })) {
        if (previous[key] === undefined) delete process.env[variable];
        else process.env[variable] = previous[key];
      }
    });
    await owner.query(`CREATE TABLE companies(id UUID PRIMARY KEY, name TEXT);
      INSERT INTO companies VALUES('90100000-0000-4000-8000-000000000001',
        'Synthetic LLC')`);
    const action = db => require('../utils/businessNameShort')
      .ensureBusinessNameShortColumns(db);
    const args = { pool: owner, receiptRevision: 'e'.repeat(40),
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
    await assert.rejects(prepare({ ...args, steps: [[
      'business_name_short', async db => {
        await action(db);
        throw new Error('synthetic_business_name_interruption');
      }, { transactional: true },
    ]] }), /synthetic_business_name_interruption/);
    const columnCount = async () => (await owner.query(`SELECT count(*)::int AS n
      FROM information_schema.columns WHERE table_name='companies'
        AND column_name LIKE 'business_name_short%'`)).rows[0].n;
    assert.equal(await columnCount(), 0);
    const failed = (await owner.query(`SELECT outcome,committed_at FROM ${TABLE}
      WHERE component='business_name_short' ORDER BY started_at DESC LIMIT 1`)).rows[0];
    assert.equal(failed.outcome, 'failed');
    assert.equal(failed.committed_at, null);
    await prepare({ ...args, steps: [[
      'business_name_short', action, { transactional: true },
    ]] });
    assert.equal(await columnCount(), 3);
    await prepare({ ...args, steps: [[
      'business_name_short', action, { transactional: true },
    ]] });
    assert.equal(await columnCount(), 3);
    const receipts = (await owner.query(`SELECT outcome,committed_at,retry_of
      FROM ${TABLE} WHERE component='business_name_short' ORDER BY started_at`)).rows;
    assert.deepEqual(receipts.map(row => row.outcome),
      ['failed', 'committed', 'committed']);
    assert.ok(receipts[1].committed_at && receipts[1].retry_of);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM companies`)).rows[0].n, 1);
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    await action(owner);
    assert.equal(await columnCount(), 3);
  });
