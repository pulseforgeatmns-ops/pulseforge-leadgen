'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const SCRIPT = path.join(__dirname, '../scripts/reconcileLegacyMaxReplenishment.js');

describe('reconcileLegacyMaxReplenishment CLI entrypoint', () => {
  it('main invocation with --confirm-production --apply resolves apply mode (no DB)', () => {
    const result = spawnSync(process.execPath, [
      SCRIPT,
      '--confirm-production',
      '--apply',
    ], {
      encoding: 'utf8',
      env: { ...process.env, RECONCILE_CLI_SELFTEST: '1' },
    });
    assert.equal(result.status, 0, result.stderr || result.stdout);
    const jsonLine = result.stdout.split('\n').map(l => l.trim()).find(l => l.startsWith('{'));
    assert.ok(jsonLine, `expected JSON on stdout, got: ${result.stdout}`);
    const payload = JSON.parse(jsonLine);
    assert.deepEqual(payload.cliResolution, {
      dryRun: false,
      apply: true,
      confirmProduction: true,
    });
  });

  it('main invocation without flags stays dry-run', () => {
    const result = spawnSync(process.execPath, [SCRIPT], {
      encoding: 'utf8',
      env: { ...process.env, RECONCILE_CLI_SELFTEST: '1' },
    });
    assert.equal(result.status, 0, result.stderr || result.stdout);
    const jsonLine = result.stdout.split('\n').map(l => l.trim()).find(l => l.startsWith('{'));
    assert.ok(jsonLine, `expected JSON on stdout, got: ${result.stdout}`);
    const payload = JSON.parse(jsonLine);
    assert.deepEqual(payload.cliResolution, {
      dryRun: true,
      apply: false,
      confirmProduction: false,
    });
  });
});