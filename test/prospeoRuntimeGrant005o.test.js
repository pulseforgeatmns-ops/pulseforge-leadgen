'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');

test('005O Prospeo quota ledger enforces narrow runtime grants without provider I/O',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005o-prospeo-');
    assert.equal(pg.serverMajor, 18);
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    await require('../utils/prospeoBreaker').ensureUsageTable(owner);
    await owner.query(`CREATE ROLE lw_005o_prospeo LOGIN NOSUPERUSER
      NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005o_prospeo;
      GRANT USAGE ON SCHEMA public TO lw_005o_prospeo`);
    const runtimeUrl = pg.connectionString.replace('postgres@', 'lw_005o_prospeo@');
    const child = `
      const db = require('./db');
      const quota = require('./utils/prospeoBreaker');
      const action = process.argv[1];
      (async () => {
        if (action === 'check') {
          const result = await quota.checkProspeoQuota();
          process.stdout.write(JSON.stringify(result));
        } else await quota.recordProspeoCall();
        await db.end();
      })().catch(async error => {
        process.stdout.write(error.code || error.message);
        await db.end();
        process.exitCode = 1;
      });`;
    const run = action => spawnSync(process.execPath,
      ['--require', './test/helpers/denyWebsiteEvidenceNetwork.cjs',
        '-e', child, action], {
        cwd: path.join(__dirname, '..'), encoding: 'utf8',
        env: { ...process.env, DATABASE_URL: runtimeUrl, DATABASE_SSL: 'false',
          PF_PREPARED_RUNTIME_SCHEMA: '1' },
      });
    let result = run('check');
    assert.equal(result.status, 1);
    assert.match(result.stdout, /42501/);
    await owner.query(`GRANT SELECT (api,day,count) ON api_usage
      TO lw_005o_prospeo`);
    result = run('check');
    assert.equal(result.status, 0, result.stderr || result.stdout);
    assert.match(result.stdout, /"ok":true/);
    result = run('record');
    assert.equal(result.status, 1);
    assert.match(result.stdout, /42501/);
    await owner.query(`GRANT INSERT (api,day,count) ON api_usage
      TO lw_005o_prospeo;
      GRANT UPDATE (count) ON api_usage TO lw_005o_prospeo`);
    assert.equal(run('record').status, 0);
    assert.equal(run('record').status, 0);
    assert.equal((await owner.query(`SELECT count FROM api_usage
      WHERE api='prospeo' AND day=CURRENT_DATE`)).rows[0].count, 2);
    await owner.query(`REVOKE UPDATE (count) ON api_usage
      FROM lw_005o_prospeo`);
    result = run('record');
    assert.equal(result.status, 1);
    assert.match(result.stdout, /42501/);
    assert.equal((await owner.query(`SELECT count FROM api_usage
      WHERE api='prospeo' AND day=CURRENT_DATE`)).rows[0].count, 2);
    assert.equal((await owner.query(`SELECT has_schema_privilege('lw_005o_prospeo',
      'public','CREATE') AS allowed`)).rows[0].allowed, false);
  });
