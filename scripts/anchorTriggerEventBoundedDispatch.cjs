#!/usr/bin/env node
'use strict';

/**
 * ANCHOR-ACQ-TARGET-002 — one synchronous bounded Max→Scout control cycle (tenant 10).
 * No retries, no tenant fan-out. Preserves governed control advisory locking.
 * Fail-closed production preflight runs before any research execution.
 *
 *   node scripts/anchorTriggerEventBoundedDispatch.cjs
 */

require('dotenv').config({ quiet: true });

const pool = require('../db');
const { runBoundedMaxOutboundControl } = require('../services/governedOutboundControlDispatch');
const { assertAnchorTriggerEventPreflightReady } = require('../services/anchorTriggerEventProductionPreflight');

const TENANT_ID = '10';

async function main() {
  const preflight = await assertAnchorTriggerEventPreflightReady(pool, { tenantId: TENANT_ID });
  const result = await runBoundedMaxOutboundControl({
    pool,
    tenantId: TENANT_ID,
    execute: true,
    logger: console,
  });
  const receipt = {
    tenantId: TENANT_ID,
    preflight: {
      ready: true,
      inspectedAt: preflight.inspectedAt,
      programMode: preflight.programMode,
      mission: preflight.mission ? {
        missionIdMatchesExpected: preflight.mission.missionIdMatchesExpected,
        targetingHashMatchesExpected: preflight.mission.targetingHashMatchesExpected,
        revisionSatisfied: preflight.mission.revisionSatisfied,
      } : null,
    },
    cycleId: result.cycleId || result.halted ? result.cycleId : null,
    halted: result.halted || null,
    programId: result.programId || null,
    mode: result.mode || null,
    discoveryBlockedReason: result.discoveryBlockedReason || null,
    replenishment: result.replenishment || null,
    triggerEvent: result.scout?.triggerEvent || null,
    scoutReplenishmentDecision: result.scout?.replenishmentDecision || result.plan?.scoutReplenishmentDecision || null,
    cycleStartedAt: result.cycleStartedAt || null,
    cycleCompletedAt: result.cycleCompletedAt || null,
    result,
  };
  process.stdout.write(`${JSON.stringify(receipt, null, 2)}\n`);
  if (result.halted) process.exitCode = 2;
}

main()
  .catch((err) => {
    if (err.code === 'anchor_trigger_event_preflight_blocked') {
      process.stderr.write(`${JSON.stringify({ code: err.code, blockers: err.blockers, report: err.report }, null, 2)}\n`);
      process.exitCode = 2;
      return;
    }
    console.error(err.code || err.message || err);
    process.exitCode = 1;
  })
  .finally(() => pool.end().catch(() => {}));