#!/usr/bin/env node
'use strict';

/**
 * Read-only Anchor (tenant 10) replenishment bottleneck audit.
 * Answers post-#1195 yield questions with production evidence — no provider calls.
 *
 *   node scripts/anchorReplenishmentBottleneckAudit.js [--days=7]
 */

require('dotenv').config();
const pool = require('../db');
const { resolveMissionAllowedCities } = require('../utils/missionGeography');
const {
  collectAnchorReplenishmentBottleneckAudit,
  formatAuditFatalError,
  TENANT_ID,
} = require('./anchorReplenishmentBottleneckAuditQueries');

function parseArgs(argv = process.argv.slice(2)) {
  const daysFlag = argv.find(a => a.startsWith('--days='))
    || (argv.includes('--days') ? `--days=${argv[argv.indexOf('--days') + 1]}` : null)
    || '--days=7';
  const days = Number(daysFlag.split('=')[1]);
  return { days: Number.isFinite(days) && days > 0 ? days : 7 };
}

async function readOnly(fn) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN TRANSACTION READ ONLY');
    await client.query("SET LOCAL statement_timeout = '60s'");
    return await fn(client);
  } finally {
    try { await client.query('ROLLBACK'); } catch (_) {}
    client.release();
  }
}

async function main() {
  const { days } = parseArgs();
  const report = {
    generatedAt: new Date().toISOString(),
    tenantId: TENANT_ID,
    windowDays: days,
    readOnly: true,
    sections: {},
  };

  report.sections = await readOnly(async db => collectAnchorReplenishmentBottleneckAudit(db, {
    days,
    resolveMissionAllowedCities,
  }));

  console.log(JSON.stringify(report, null, 2));
}

main().catch(err => {
  console.error(formatAuditFatalError(err));
  process.exit(1);
});