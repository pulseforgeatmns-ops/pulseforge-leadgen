#!/usr/bin/env node
'use strict';

/**
 * ANCHOR-ACQ-TARGET-002 — one synchronous bounded Max→Scout control cycle (tenant 10).
 * No retries, no tenant fan-out. Preserves governed control advisory locking.
 *
 *   node scripts/anchorTriggerEventBoundedDispatch.cjs
 *
 * Requires production env (DATABASE_URL, preparation gate, discovery memory, etc.).
 * Does not enable outbound, workers, or procurement live search.
 */

require('dotenv').config({ quiet: true });

const pool = require('../db');
const { runBoundedMaxOutboundControl } = require('../services/governedOutboundControlDispatch');

const TENANT_ID = '10';

async function main() {
  const result = await runBoundedMaxOutboundControl({
    pool,
    tenantId: TENANT_ID,
    execute: true,
    logger: console,
  });
  const receipt = {
    tenantId: TENANT_ID,
    cycleId: result.cycleId || result.halted ? result.cycleId : null,
    halted: result.halted || null,
    programId: result.programId || null,
    mode: result.mode || null,
    discoveryBlockedReason: result.discoveryBlockedReason || null,
    replenishment: result.replenishment || null,
    triggerEvent: result.scout?.triggerEvent || null,
    scoutReplenishmentDecision: result.scout?.replenishmentDecision || result.plan?.scoutReplenishmentDecision || null,
    result,
  };
  process.stdout.write(`${JSON.stringify(receipt, null, 2)}\n`);
  if (result.halted) process.exitCode = 2;
}

main()
  .catch((err) => {
    console.error(err.code || err.message || err);
    process.exitCode = 1;
  })
  .finally(() => pool.end().catch(() => {}));