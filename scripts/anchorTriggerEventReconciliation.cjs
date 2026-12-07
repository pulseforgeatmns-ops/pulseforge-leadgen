#!/usr/bin/env node
'use strict';

/**
 * Read-only post-cycle reconciliation for ANCHOR-ACQ-TARGET-002.
 *
 *   node scripts/anchorTriggerEventReconciliation.cjs --cycle-id <cycleId>
 */

require('dotenv').config({ quiet: true });

const pool = require('../db');
const { buildAnchorTriggerEventReconciliationReport } = require('../services/anchorTriggerEventReconciliationReport');

function parseArgs(argv) {
  const out = {
    tenantId: process.env.ANCHOR_TRIGGER_EVENT_TENANT_ID || '10',
    missionId: process.env.ANCHOR_TRIGGER_EVENT_MISSION_ID
      || 'mission_anchor_trigger_events_d4485c27a777a54f886d',
    targetingHash: process.env.ANCHOR_TRIGGER_EVENT_TARGETING_HASH
      || '12054f414cd97b4897a2aad1f45f2ae8d7fa93c59fac383b1d1517914a16ac26',
    cycleId: null,
  };
  for (let i = 2; i < argv.length; i += 1) {
    if (argv[i] === '--cycle-id' && argv[i + 1]) { out.cycleId = argv[++i]; continue; }
    if (argv[i] === '--mission-id' && argv[i + 1]) { out.missionId = argv[++i]; continue; }
    if (argv[i] === '--targeting-hash' && argv[i + 1]) { out.targetingHash = argv[++i]; continue; }
    if (argv[i] === '--tenant-id' && argv[i + 1]) { out.tenantId = argv[++i]; continue; }
  }
  return out;
}

async function main() {
  const scope = parseArgs(process.argv);
  const report = await buildAnchorTriggerEventReconciliationReport(pool, scope);
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
}

main()
  .catch((err) => {
    console.error(err.code || err.message || err);
    process.exitCode = 1;
  })
  .finally(() => pool.end().catch(() => {}));