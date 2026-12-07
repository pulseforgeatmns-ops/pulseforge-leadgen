#!/usr/bin/env node
'use strict';

/**
 * Read-only post-cycle reconciliation for ANCHOR-ACQ-TARGET-002.
 *
 *   node scripts/anchorTriggerEventReconciliation.cjs --cycle-id <cycleId>
 *
 * Parameters via env or flags:
 *   --mission-id, --targeting-hash, --tenant-id (default 10)
 */

require('dotenv').config({ quiet: true });

const pool = require('../db');
const cycleMod = require('../services/anchorTriggerEventCycle');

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
  const program = (await pool.query(
    `SELECT * FROM acquisition_outbound_programs
     WHERE tenant_id=$1 AND mode<>'revoked' ORDER BY authorized_at DESC LIMIT 1`,
    [scope.tenantId],
  )).rows[0];
  const source = program
    ? (await pool.query('SELECT * FROM acquisition_missions WHERE tenant_id=$1 AND id=$2',
      [scope.tenantId, scope.missionId])).rows[0]
    : null;

  const ledgerByKind = (await pool.query(
    `SELECT record_kind, primary_trigger_category, count(*)::int AS n
     FROM anchor_trigger_event_records
     WHERE tenant_id=$1 AND mission_id=$2 AND targeting_hash=$3 AND invalidated_at IS NULL
     GROUP BY record_kind, primary_trigger_category ORDER BY 1, 2`,
    [scope.tenantId, scope.missionId, scope.targetingHash],
  )).rows;

  const cycleRows = scope.cycleId
    ? (await pool.query(
      `SELECT record_kind, organization_key, primary_trigger_category, reason, created_at
       FROM anchor_trigger_event_records
       WHERE tenant_id=$1 AND mission_id=$2 AND targeting_hash=$3 AND cycle_id=$4
       ORDER BY created_at`,
      [scope.tenantId, scope.missionId, scope.targetingHash, scope.cycleId],
    )).rows
    : [];

  const invalidated = (await pool.query(
    `SELECT count(*)::int AS n FROM anchor_trigger_event_records
     WHERE tenant_id=$1 AND mission_id=$2 AND targeting_hash=$3 AND invalidated_at IS NOT NULL`,
    [scope.tenantId, scope.missionId, scope.targetingHash],
  )).rows[0].n;

  const apiUsage = (await pool.query(
    `SELECT provider, operation, count(*)::int AS calls, coalesce(sum(usage),0)::numeric AS usage_sum
     FROM api_usage_events
     WHERE tenant_id=$1 AND created_at > now() - interval '6 hours'
     GROUP BY provider, operation ORDER BY provider, operation`,
    [scope.tenantId],
  )).rows;

  const outbound = (await pool.query(
    `SELECT count(*) FILTER (WHERE i.status = 'sent')::int AS sent_items,
            count(*) FILTER (WHERE i.status IN ('pending','attempted','uncertain'))::int AS prepared_items,
            count(*) FILTER (WHERE e.status IN ('open','executing'))::int AS open_envelopes
     FROM acquisition_outbound_envelopes e
     LEFT JOIN acquisition_outbound_items i ON i.envelope_id = e.id AND i.tenant_id = e.tenant_id
     WHERE e.tenant_id=$1`,
    [scope.tenantId],
  )).rows[0];

  let maxReporting = null;
  if (source) {
    maxReporting = await cycleMod.buildMaxTriggerEventReporting(pool, source);
  }

  const deliveredQualified = maxReporting?.allocation?.qualifiedTotal ?? null;
  const inventoryPendingCount = Array.isArray(maxReporting?.inventoryPending)
    ? maxReporting.inventoryPending.length
    : ledgerByKind.filter(r => r.record_kind === 'inventory_pending')
      .reduce((s, r) => s + r.n, 0);

  const report = {
    scope,
    program: program ? { id: program.id, mode: program.mode, source_mission_id: program.source_mission_id } : null,
    ledgerByKind,
    cycleScopedRows: cycleRows,
    invalidatedCount: invalidated,
    fulfillment: {
      deliveredQualifiedOrganizations: deliveredQualified,
      inventoryPendingNotCountedInDelivered: inventoryPendingCount,
      missionComplete: maxReporting?.complete ?? false,
      categoryDeficits: maxReporting?.allocation?.deficits ?? null,
      hiringShortageShare: maxReporting?.allocation?.hiringShortageShare ?? null,
    },
    providerUsage: apiUsage,
    outboundInvariants: outbound,
    triggerEventResearchObjectives: maxReporting?.triggerEventResearch || null,
  };

  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
}

main()
  .catch((err) => {
    console.error(err.code || err.message || err);
    process.exitCode = 1;
  })
  .finally(() => pool.end().catch(() => {}));