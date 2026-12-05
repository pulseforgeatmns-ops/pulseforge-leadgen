#!/usr/bin/env node
'use strict';

/**
 * SPEC-PENNY-GADS-005 Gate 2 — Production read-only attribution audit.
 *
 * Render (after merge/deploy):
 *   cd /app && node scripts/verifySpecPennyGads005Gate2Production.js --confirm-production
 *   cd /app && node scripts/verifySpecPennyGads005Gate2Production.js --confirm-production --summary
 *
 * Read-only: Google Ads googleAds:search + OAuth token refresh + SELECT on agent_actions.
 * No Ads mutate, no website changes, no attribution backfill.
 */

require('dotenv').config({ quiet: true });

const { execFileSync } = require('node:child_process');
const pool = require('../db');
const {
  runGoogleAdsGate2Audit,
  ANCHOR_CLIENT_ID,
  DEFAULT_WINDOW_DAYS,
} = require('../packages/penny-paid-acquisition/googleAdsGate2Audit');
const { PLATFORM, resolveAdAccountsForClient } = require('../packages/penny-paid-acquisition');
const { buildProductionGate2Verdict } = require('../packages/penny-paid-acquisition/gate2ProductionVerdict');
const { buildGate2OperatorSummary } = require('../packages/penny-paid-acquisition/gate2OperatorSummary');

const EXPECTED_CUSTOMER_ID = '4171164743';

function parseArgs(argv = process.argv.slice(2)) {
  const confirmProduction = argv.includes('--confirm-production');
  const summary = argv.includes('--summary');
  const windowDaysArg = argv.find((row) => row.startsWith('--window-days='));
  const windowDays = windowDaysArg
    ? Number(windowDaysArg.split('=')[1])
    : DEFAULT_WINDOW_DAYS;
  const help = argv.includes('--help') || argv.includes('-h');
  const unknown = argv.filter(
    (arg) => !['--confirm-production', '--summary', '--help', '-h'].includes(arg)
      && !arg.startsWith('--window-days=')
  );
  if (unknown.length) throw new Error(`Unknown argument(s): ${unknown.join(', ')}`);
  return { confirmProduction, summary, windowDays, help };
}

function printUsage() {
  console.log(`SPEC-PENNY-GADS-005 Gate 2 — Anchor Google Ads attribution audit (tenant ${ANCHOR_CLIENT_ID})

Usage:
  node scripts/verifySpecPennyGads005Gate2Production.js --confirm-production
  node scripts/verifySpecPennyGads005Gate2Production.js --confirm-production --window-days=30
  node scripts/verifySpecPennyGads005Gate2Production.js --confirm-production --summary

Safety:
  Refuses without --confirm-production.
  Read-only Google Ads search + read-only DB SELECT on agent_actions.
  --summary emits compact operator evidence (no full search-term dump).
`);
}

function assertNoMutateInGate2Code() {
  const targets = [
    'packages/penny-paid-acquisition/adapters/googleAdsGate2Evidence.js',
    'packages/penny-paid-acquisition/googleAdsGate2Audit.js',
    'scripts/verifySpecPennyGads005Gate2Production.js',
  ];
  const mutatePattern = ['googleAds', ':mutate'].join('');
  const out = execFileSync('rg', ['-n', `${mutatePattern}|mutateGoogleAds`, ...targets], {
    encoding: 'utf8',
    stdio: ['pipe', 'pipe', 'ignore'],
  });
  if (out.trim()) {
    throw new Error('Gate 2 sources must not reference googleAds:mutate');
  }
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

  assertNoMutateInGate2Code();

  const db = options.pool || pool;
  const accounts = await resolveAdAccountsForClient({
    clientId: ANCHOR_CLIENT_ID,
    platform: PLATFORM.GOOGLE_ADS,
    pool: db,
  });
  const active = accounts.find((row) => row.is_active !== false);
  const customerNorm = String(active?.account_id || '').replace(/-/g, '');

  const report = await runGoogleAdsGate2Audit({
    clientId: ANCHOR_CLIENT_ID,
    pool: db,
    http: options.http,
    windowDays: options.windowDays,
    redact: true,
  });

  const production = {
    expectedCustomerId: EXPECTED_CUSTOMER_ID,
    linkedCustomerId: customerNorm || null,
    customerIdMatches: customerNorm === EXPECTED_CUSTOMER_ID,
  };

  const verdict = buildProductionGate2Verdict({ ...report, production }, production);

  const fullReport = {
    ...report,
    production,
    ...verdict,
  };

  if (options.summary) {
    return buildGate2OperatorSummary(fullReport, {
      pool: db,
      windowDays: options.windowDays,
    });
  }

  return {
    ...fullReport,
    platformEvidence: fullReport.platformEvidence,
  };
}

module.exports = {
  ANCHOR_CLIENT_ID,
  EXPECTED_CUSTOMER_ID,
  parseArgs,
  run,
  buildProductionGate2Verdict,
};

if (require.main === module) {
  const options = parseArgs();
  run(options)
    .then((report) => {
      if (report.help) return;
      console.log(JSON.stringify(report, null, 2));
      const executionFailed = report.executionStatus === 'FAILED' || report.error;
      const infraPass = report.pass !== false;
      process.exitCode = executionFailed ? 1 : (infraPass ? 0 : 2);
    })
    .catch((err) => {
      console.log(JSON.stringify({
        spec: 'SPEC-PENNY-GADS-005',
        error: { code: err.code || null, message: err.message },
      }, null, 2));
      process.exitCode = 1;
    })
    .finally(() => pool.end());
}