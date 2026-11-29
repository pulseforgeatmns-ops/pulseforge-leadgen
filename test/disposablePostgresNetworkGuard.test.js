'use strict';

// MAX-P0-005 PR-B2-R2 / NEW-01 regression. Hosted suites install in-process
// network guards that allow only the port of the instance they start (learned
// after startDisposablePostgres returns) and record every other connect
// attempt. The server_version probe added in R1 connected from inside this
// process, so startDisposablePostgres itself tripped the guard. The probe must
// make NO connection through this process's `net` module and must still report
// the version of the server that is actually running.

const net = require('node:net');
const attempts = [];
const originalConnect = net.Socket.prototype.connect;
net.Socket.prototype.connect = function guarded(...args) {
  const first = args[0];
  attempts.push(first && typeof first === 'object' ? JSON.stringify({ host: first.host, port: first.port, path: first.path }) : String(first));
  throw new Error('Unexpected network: net.connect');
};

const { test, after } = require('node:test');
const assert = require('node:assert/strict');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');

after(() => { net.Socket.prototype.connect = originalConnect; });

test('startDisposablePostgres reads server_version without any in-process connection (guard installed first)', async () => {
  const instance = await startDisposablePostgres('guarded-version-probe-');
  try {
    assert.deepEqual(attempts, [], 'the version probe must not use this process\'s network stack');
    assert.match(String(instance.serverVersion), /^\d+/);
    assert.ok(Number.isInteger(instance.serverMajor) && instance.serverMajor >= 14, `unexpected major ${instance.serverMajor}`);
  } finally {
    await instance.stop();
  }
});

test('the probe still fails loudly when the pinned major does not match the running server', async () => {
  const saved = process.env.MAX_P005_EXPECT_PG_MAJOR;
  process.env.MAX_P005_EXPECT_PG_MAJOR = '9';
  try {
    await assert.rejects(startDisposablePostgres('guarded-version-mismatch-'), /does not match MAX_P005_EXPECT_PG_MAJOR=9/);
  } finally {
    if (saved === undefined) delete process.env.MAX_P005_EXPECT_PG_MAJOR; else process.env.MAX_P005_EXPECT_PG_MAJOR = saved;
  }
  assert.deepEqual(attempts, []);
});

test('pinning to the running major passes, and a required pin that is unset is refused', async () => {
  const first = await startDisposablePostgres('guarded-version-pin-');
  const major = first.serverMajor;
  await first.stop();
  const saved = { e: process.env.MAX_P005_EXPECT_PG_MAJOR, r: process.env.MAX_P005_REQUIRE_EXPECTED_PG };
  try {
    process.env.MAX_P005_EXPECT_PG_MAJOR = String(major);
    const pinned = await startDisposablePostgres('guarded-version-pinned-');
    assert.equal(pinned.serverMajor, major);
    await pinned.stop();
    delete process.env.MAX_P005_EXPECT_PG_MAJOR;
    process.env.MAX_P005_REQUIRE_EXPECTED_PG = '1';
    await assert.rejects(startDisposablePostgres('guarded-version-unpinned-'), /MAX_P005_EXPECT_PG_MAJOR is not set/);
  } finally {
    for (const [k, v] of [['MAX_P005_EXPECT_PG_MAJOR', saved.e], ['MAX_P005_REQUIRE_EXPECTED_PG', saved.r]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  }
  assert.deepEqual(attempts, []);
});
