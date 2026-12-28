'use strict';

const assert = require('node:assert/strict');
const { test } = require('node:test');
const { Client } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { inspectOperations, installOperations } = require('../scripts/database/runtime-operations.cjs');

const marker = '2026-07-02-enable-anchor-autosend';
const signature = 'public.pf_runtime_emmett_autosend_marker_present()';
const relation = 'public.emmett_schema_migrations';
const role = 'pulseforge_runtime';

test('owner-installed marker operation grants only fixed Boolean evidence', async t => {
  const pg = await startDisposablePostgres('emmett-marker-');
  const owner = new Client({ connectionString: pg.connectionString });
  const runtimeUrl = new URL(pg.connectionString);
  runtimeUrl.username = role;
  const runtime = new Client({ connectionString: runtimeUrl.href });
  t.after(async () => {
    try { await Promise.all([owner.end(), runtime.end()]); } finally { await pg.stop(); }
  });
  await owner.connect();
  await owner.query(`CREATE ROLE ${role} LOGIN NOINHERIT;
    CREATE TABLE ${relation} (name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());
    INSERT INTO ${relation}(name) VALUES ('unrelated')`);
  await runtime.connect();

  const inspect = () => inspectOperations(runtime, role);
  const install = () => installOperations(owner, role, { emmettMarkerOnly: true });
  const read = async () => (await runtime.query('SELECT ' + signature + ' AS present')).rows;
  async function transaction(fn, commit = false) {
    await owner.query('BEGIN');
    try {
      await fn();
      if (commit) await owner.query('COMMIT');
    } finally {
      if (!commit) await owner.query('ROLLBACK');
    }
  }

  assert.equal((await inspect()).markerPresent, false);
  await transaction(async () => {
    await install();
    await assert.rejects(owner.query('SELECT 1/0'), { code: '22012' });
  });
  assert.equal((await inspect()).markerPresent, false);
  await transaction(install, true);
  const afterCommit = await inspect();
  assert.equal(afterCommit.markerPresent, true);
  await transaction(install, true);
  assert.deepEqual(await inspect(), afterCommit);

  assert.deepEqual(await read(), [{ present: false }]);
  await owner.query(`INSERT INTO ${relation}(name) VALUES ($1)`, [marker]);
  assert.deepEqual(await read(), [{ present: true }]);
  await owner.query(`DELETE FROM ${relation} WHERE name=$1`, [marker]);
  assert.deepEqual(await read(), [{ present: false }]);
  for (const statement of [
    `SELECT * FROM ${relation}`,
    `INSERT INTO ${relation}(name) VALUES ('denied')`,
    `UPDATE ${relation} SET name='denied'`,
    `DELETE FROM ${relation}`,
  ]) await assert.rejects(runtime.query(statement), { code: '42501' });

  await owner.query('CREATE ROLE different_owner');
  for (const statement of [
    `REVOKE EXECUTE ON FUNCTION ${signature} FROM ${role}`,
    `ALTER FUNCTION ${signature} OWNER TO different_owner`,
    `ALTER FUNCTION ${signature} SET search_path=public`,
    `GRANT EXECUTE ON FUNCTION ${signature} TO PUBLIC`,
    `CREATE OR REPLACE FUNCTION ${signature} RETURNS boolean LANGUAGE sql AS 'SELECT true'`,
    `ALTER TABLE ${relation} ENABLE ROW LEVEL SECURITY`,
    `ALTER TABLE ${relation} DROP CONSTRAINT emmett_schema_migrations_pkey`,
    `ALTER TABLE ${relation} ALTER COLUMN applied_at TYPE timestamp`,
    `ALTER TABLE ${relation} OWNER TO different_owner`,
    `GRANT SELECT(name) ON ${relation} TO ${role}`,
  ]) {
    await transaction(async () => {
      await owner.query(statement);
      await assert.rejects(inspectOperations(owner, role), /Untrusted runtime operation|Emmett marker relation/);
      await assert.rejects(install(), /Untrusted runtime operation|Emmett marker relation/);
    });
  }
});
