'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { Client } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');

test('005M runs all six gated Hunter PostgreSQL cases on disposable PostgreSQL',
  { timeout: 20000 }, async t => {
    const pg = await startDisposablePostgres('005m-hunter-');
    t.after(() => pg.stop());
    assert.equal(pg.serverMajor, 18);
    const owner = new Client({ connectionString: pg.connectionString });
    await owner.connect();
    try {
      await owner.query('CREATE DATABASE api_usage_test');
    } finally {
      await owner.end();
    }
    const connection = pg.connectionString.replace(/\/postgres$/, '/api_usage_test');
    const childEnv = { ...process.env, API_USAGE_TEST_DATABASE_URL: connection };
    delete childEnv.NODE_TEST_CONTEXT;
    const result = spawnSync(process.execPath,
      ['--test', 'test/hunterSpendControl.test.js'], {
        cwd: require('node:path').join(__dirname, '..'),
        encoding: 'utf8',
        env: childEnv,
      });
    assert.equal(result.status, 0, result.stderr || result.stdout);
    const output = `${result.stdout || ''}\n${result.stderr || ''}`;
    assert.match(output, /pass 9/);
    assert.match(output, /skipped 0/);
  });
