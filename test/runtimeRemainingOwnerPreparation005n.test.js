'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');

test('005N Scout personalization and client playbooks recover with committed receipts',
  { timeout: 30000 }, async t => {
    const pg = await startDisposablePostgres('005n-owner-phases-');
    assert.equal(pg.serverMajor, 18);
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
    await owner.query(`CREATE TABLE prospects(id UUID PRIMARY KEY);
      INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000001')`);
    const args = { pool: owner, receiptRevision: 'f'.repeat(40),
      ensureUsersTable: async () => {}, ensureClientArchitecture: async () => {} };
    const phases = [
      { name: 'scout_personalization',
        action: db => require('../utils/scoutPersonalizationEvidence')
          .ensureScoutPersonalizationSchema(db),
        absent: async () => (await owner.query(`SELECT count(*)::int AS n
          FROM information_schema.columns WHERE table_name='prospects'
            AND column_name='acquisition_metadata'`)).rows[0].n === 0 },
      { name: 'client_playbooks',
        action: db => require('../packages/capabilities/playbook/PostgresClientPlaybookStore')
          .ensureClientPlaybookSchema(db),
        absent: async () => (await owner.query(`SELECT to_regclass(
          'public.client_playbooks') AS name`)).rows[0].name === null },
    ];
    for (const phase of phases) {
      const steps = action => [[phase.name, action, { transactional: true }]];
      await assert.rejects(prepare({ ...args, steps: steps(async db => {
        await phase.action(db);
        throw new Error('synthetic_after_owner_step');
      }) }), /synthetic_after_owner_step/);
      assert.equal(await phase.absent(), true, phase.name);
      const failed = (await owner.query(`SELECT outcome,committed_at
        FROM ${TABLE} WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,
      [phase.name])).rows[0];
      assert.equal(failed.outcome, 'failed');
      assert.equal(failed.committed_at, null);
      await prepare({ ...args, steps: steps(phase.action) });
      assert.equal(await phase.absent(), false, phase.name);
      const completed = (await owner.query(`SELECT outcome,committed_at,retry_of
        FROM ${TABLE} WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,
      [phase.name])).rows[0];
      assert.equal(completed.outcome, 'committed');
      assert.ok(completed.committed_at && completed.retry_of);
      if (phase.name === 'client_playbooks') {
        await owner.query(`INSERT INTO client_playbooks(id,version,name)
          VALUES('synthetic','1','Synthetic')`);
      }
      await prepare({ ...args, steps: steps(phase.action) });
      assert.equal(await phase.absent(), false, phase.name);
    }
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM prospects`)).rows[0].n, 1);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM client_playbooks
      WHERE id='synthetic'`)).rows[0].n, 1);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM pg_indexes
      WHERE tablename='client_playbooks' AND indexname IN
      ('client_playbooks_client_idx','client_playbooks_status_idx',
       'client_playbooks_name_idx')`)).rows[0].n, 3);
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    await phases[0].action(owner);
    await new (require('../packages/capabilities/playbook/PostgresClientPlaybookStore')
      .PostgresClientPlaybookStore)(owner).ensureSchema();
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM client_playbooks
      WHERE id='synthetic'`)).rows[0].n, 1);
  });
