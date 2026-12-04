'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const { spawnSync } = require('node:child_process');
const path = require('node:path');

const root = path.resolve(__dirname, '..');
const preload = './test/helpers/denyWebsiteEvidenceNetwork.cjs';

function runSnippet(code, env = {}) {
  return spawnSync(process.execPath, ['--require', preload, '-e', code], {
    cwd: root,
    env: { ...process.env, ...env },
    encoding: 'utf8',
    timeout: 120000,
  });
}

test('loopback disposable-Postgres DNS/listen/connect is allowed under the guard', async () => {
  require('./helpers/denyWebsiteEvidenceNetwork.cjs');
  const { startDisposablePostgres } = require('./helpers/disposablePostgres');
  const { Pool } = require('pg');
  const instance = await startDisposablePostgres('deny-web-guard-');
  const db = new Pool({ connectionString: instance.connectionString, max: 1 });
  try {
    await db.query('SELECT 1 AS ok');
  } finally {
    await db.end();
    await instance.stop();
  }
});

test('external DNS remains rejected', () => {
  const result = runSnippet(`require('node:dns').lookup('example.com', () => {});`);
  assert.notEqual(result.status, 0, 'expected synchronous rejection');
  assert.match(result.stderr, /dns\.lookup/);
});

test('external socket connections remain rejected', () => {
  const result = runSnippet(`require('node:net').connect(443, 'example.com');`);
  assert.notEqual(result.status, 0, 'expected synchronous rejection');
  assert.match(result.stderr, /net\.Socket\.connect/);
});

test('website/provider HTTP remains rejected', () => {
  const result = runSnippet(`require('node:https').get('https://example.com');`);
  assert.notEqual(result.status, 0, 'expected synchronous rejection');
  assert.match(result.stderr, /https\.get/);
});

test('child preload permits loopback pg pool end-to-end', () => {
  const result = runSnippet(`
    const { startDisposablePostgres } = require('./test/helpers/disposablePostgres');
    const { Pool } = require('pg');
    (async () => {
      const i = await startDisposablePostgres('deny-web-child-');
      const db = new Pool({ connectionString: i.connectionString, max: 1 });
      await db.query('SELECT 1');
      await db.end();
      await i.stop();
      process.exit(0);
    })().catch(() => process.exit(1));
  `);
  assert.equal(result.status, 0, result.stderr + result.stdout);
});