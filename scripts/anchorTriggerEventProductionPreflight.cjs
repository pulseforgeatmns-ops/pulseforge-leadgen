#!/usr/bin/env node
'use strict';

/**
 * Read-only production gates before first trigger-event research dispatch.
 *   node scripts/anchorTriggerEventProductionPreflight.cjs
 */

require('dotenv').config({ quiet: true });

const pool = require('../db');
const { inspectAnchorTriggerEventPreflight } = require('../services/anchorTriggerEventProductionPreflight');

async function main() {
  const report = await inspectAnchorTriggerEventPreflight(pool);
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
  if (!report.ready) process.exitCode = 2;
}

main()
  .catch((err) => {
    console.error(err.code || err.message || err);
    process.exitCode = 1;
  })
  .finally(() => pool.end().catch(() => {}));

module.exports = { inspectAnchorTriggerEventPreflight };