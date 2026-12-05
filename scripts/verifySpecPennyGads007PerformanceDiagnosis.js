#!/usr/bin/env node
'use strict';

/**
 * SPEC-PENNY-GADS-007 Gate 7 — Production read-only performance diagnosis.
 *
 * Render (after merge/deploy):
 *   cd /app && node scripts/verifySpecPennyGads007PerformanceDiagnosis.js --confirm-production
 *
 * Read-only: Google Ads search + OAuth refresh + SELECT joins.
 * No Ads mutate, no negative keywords, no lead/campaign/DB writes.
 */

require('dotenv').config({ quiet: true });

const pool = require('../db');
const { assertGate7SourcesExcludeMutateEndpoints } = require('../packages/penny-paid-acquisition/gate7SourceSafety');
const {
  runGoogleAdsGate7Audit,
  ANCHOR_CLIENT_ID,
  DEFAULT_WINDOW_DAYS,
  EXPECTED_CUSTOMER_ID,
} = require('../packages/penny-paid-acquisition/googleAdsGate7Audit');
const { PLATFORM, resolveAdAccountsForClient } = require('../packages/penny-paid-acquisition');

function parseArgs(argv = process.argv.slice(2)) {
  const confirmProduction = argv.includes('--confirm-production');
  const windowDaysArg = argv.find((row) => row.startsWith('--window-days='));
  const windowDays = windowDaysArg
    ? Number(windowDaysArg.split('=')[1])
    : DEFAULT_WINDOW_DAYS;
  const help = argv.includes('--help') || argv.includes('-h');
  const unknown = argv.filter(
    (arg) => !['--confirm-production', '--help', '-h'].includes(arg)
      && !arg.startsWith('--window-days=')
  );
  if (unknown.length) throw new Error(`Unknown argument(s): ${unknown.join(', ')}`);
  return { confirmProduction, windowDays, help };
}

function printUsage() {
  console.log(`SPEC-PENNY-GADS-007 Gate 7 — Anchor Google Ads performance diagnosis (tenant ${ANCHOR_CLIENT_ID})

Usage:
  node scripts/verifySpecPennyGads007PerformanceDiagnosis.js --confirm-production
  node scripts/verifySpecPennyGads007PerformanceDiagnosis.js --confirm-production --window-days=30

Safety:
  Refuses without --confirm-production.
  Read-only Google Ads search + read-only DB SELECTs.
  Pass proves diagnostic infrastructure capability — not that Ads performance is good.
`);
}

function assertNoMutateInGate7Code() {
  return assertGate7SourcesExcludeMutateEndpoints();
}

async function run(options = {}) {
  if (options.help) {
    printUsage();
    return { help: true };
  }
  if (!options.confirmProduction) {
    const err = new Error('Refusing to run without --confirm-production.');
    err.code = 'confirm_production_required';
    throw err;
  }
  if (!process.env.DATABASE_URL) {
    const err = new Error('Missing DATABASE_URL.');
    err.code = 'runtime_env_missing';
    throw err;
  }

  assertNoMutateInGate7Code();

  const db = options.pool || pool;
  const accounts = await resolveAdAccountsForClient({
    clientId: ANCHOR_CLIENT_ID,
    platform: PLATFORM.GOOGLE_ADS,
    pool: db,
  });
  const active = accounts.find((row) => row.is_active !== false);
  const customerNorm = String(active?.account_id || '').replace(/-/g, '');
  const customerOk = customerNorm === EXPECTED_CUSTOMER_ID;

  const report = await runGoogleAdsGate7Audit({
    clientId: ANCHOR_CLIENT_ID,
    pool: db,
    http: options.http,
    windowDays: options.windowDays,
    expectedCustomerId: EXPECTED_CUSTOMER_ID,
    linkedCustomerId: customerNorm,
    customerIdMatches: customerOk,
    redact: true,
  });

  return report;
}

module.exports = {
  ANCHOR_CLIENT_ID,
  EXPECTED_CUSTOMER_ID,
  parseArgs,
  assertNoMutateInGate7Code,
  run,
};

if (require.main === module) {
  const options = parseArgs();
  run(options)
    .then((report) => {
      if (report.help) return;
      console.log(JSON.stringify(report, null, 2));
      process.exitCode = report.pass ? 0 : 2;
    })
    .catch((err) => {
      console.log(JSON.stringify({
        spec: 'SPEC-PENNY-GADS-007',
        error: { code: err.code || null, message: err.message },
      }, null, 2));
      process.exitCode = 1;
    })
    .finally(() => pool.end());
}
