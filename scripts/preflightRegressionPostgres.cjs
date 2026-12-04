#!/usr/bin/env node
'use strict';

/**
 * Disposable-PostgreSQL preflight aligned with full-regression CI (SPEC-120).
 * Fails closed when initdb/pg_ctl are missing instead of silently skipping
 * postgres-backed slices locally.
 *
 * Usage:
 *   node scripts/preflightRegressionPostgres.cjs
 *   npm run test:preflight:regression-postgres
 *
 * Optional: PREFIX PG bindir on PATH (same bins CI installs), e.g.
 *   PATH="/usr/lib/postgresql/18/bin:$PATH" npm run test:preflight:regression-postgres
 */

const { execFileSync, spawnSync } = require('node:child_process');
const { existsSync } = require('node:fs');
const path = require('node:path');

function validatedBindir() {
  try {
    const bindir = execFileSync('pg_config', ['--bindir'], { encoding: 'utf8' }).trim();
    if (!bindir || !existsSync(bindir)) return null;
    for (const name of ['initdb', 'pg_ctl', 'psql']) {
      if (!existsSync(path.join(bindir, name))) return null;
    }
    execFileSync(path.join(bindir, 'initdb'), ['--version'], { stdio: 'ignore' });
    return bindir;
  } catch {
    return null;
  }
}

function onPath(name) {
  try {
    return execFileSync('sh', ['-c', `command -v ${name}`], { encoding: 'utf8' }).trim();
  } catch {
    return null;
  }
}

const bindir = validatedBindir();
if (!bindir && !onPath('initdb')) {
  console.error('preflightRegressionPostgres: PostgreSQL initdb/pg_ctl are required (see .github/actions/setup-postgres-environment/provision.sh).');
  console.error('Install postgresql-client + postgresql locally, or set PATH to the server bindir.');
  process.exit(2);
}

const env = {
  ...process.env,
  ANCHOR_OUTBOUND_TEST_POSTGRES: 'true',
  DATABASE_URL: process.env.DATABASE_URL || 'postgresql://localhost:1/pulseforge_test_only',
  DATABASE_SSL: 'false',
};
if (bindir) {
  env.PATH = `${bindir}${path.delimiter}${env.PATH || ''}`;
}

const slices = [
  ['max HTTP continuity', ['--test', 'test/maxConversationHttpPostgres.test.js']],
  ['anchor daily outbound postgres (parent)', ['--test', 'test/anchorDailyOutboundPostgres.test.js']],
];

let failed = false;
for (const [label, args] of slices) {
  console.error(`\n=== preflight: ${label} ===`);
  const result = spawnSync(process.execPath, args, { stdio: 'inherit', env, cwd: path.join(__dirname, '..') });
  if (result.status !== 0) {
    failed = true;
    console.error(`preflight slice failed: ${label} (exit ${result.status ?? 'signal'})`);
  }
}

process.exit(failed ? 1 : 0);