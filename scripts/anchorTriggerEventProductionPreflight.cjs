#!/usr/bin/env node
'use strict';

/**
 * Read-only production gates before first trigger-event research dispatch.
 *   node scripts/anchorTriggerEventProductionPreflight.cjs
 */

require('dotenv').config({ quiet: true });

const pool = require('../db');
const cfg = require('../config/anchorTriggerEventTargeting');
const { evaluateRevisionSatisfaction } = require('../services/anchorTriggerEventActivationIdempotency');
const { productionFixtureLaneDisabled } = require('../services/anchorGovernmentProcurementDiscovery');
const { estimateCanonicalMaxOutboundControlCycle } = require('../services/anchorTriggerEventCycleBudgetEstimate');
const { governedOutboundPreparationEnabledForTenant, governedOutboundEnabledForTenant } = require('../services/governedOutboundTenant');

const TENANT_ID = '10';
const MISSION_ID = process.env.ANCHOR_TRIGGER_EVENT_MISSION_ID
  || 'mission_anchor_trigger_events_d4485c27a777a54f886d';
const TARGETING_HASH = process.env.ANCHOR_TRIGGER_EVENT_TARGETING_HASH
  || '12054f414cd97b4897a2aad1f45f2ae8d7fa93c59fac383b1d1517914a16ac26';

async function inspectResearchOnlyGrant() {
  try {
    const { rows } = await pool.query(`SELECT id, grant_hash, revoked_at, expires_at
      FROM scout_research_only_grants
      WHERE tenant_id=$1 AND revoked_at IS NULL AND expires_at > now()
      ORDER BY created_at DESC LIMIT 1`, [TENANT_ID]);
    return { active: rows.length > 0, grant: rows[0] || null };
  } catch {
    return { active: false, grant: null, schemaUnavailable: true };
  }
}

async function main() {
  const report = { tenantId: TENANT_ID, inspectedAt: new Date().toISOString(), blockers: [], warnings: [] };

  const program = (await pool.query(
    `SELECT id, mode, source_mission_id FROM acquisition_outbound_programs
     WHERE tenant_id=$1 AND mode<>'revoked' ORDER BY authorized_at DESC LIMIT 1`,
    [TENANT_ID],
  )).rows[0];
  if (!program) report.blockers.push('anchor_program_not_found');
  const mission = program
    ? (await pool.query('SELECT * FROM acquisition_missions WHERE tenant_id=$1 AND id=$2', [TENANT_ID, program.source_mission_id])).rows[0]
    : null;
  if (program && !mission) report.blockers.push('anchor_source_mission_not_found');

  if (mission) {
    const revision = evaluateRevisionSatisfaction(mission);
    report.mission = {
      programSourceMissionId: program.source_mission_id,
      expectedMissionId: MISSION_ID,
      missionIdMatchesExpected: program.source_mission_id === MISSION_ID,
      revisionSatisfied: revision.satisfied,
      revisionReason: revision.reason,
      targetingStrategyHash: revision.activeTargetingHash,
      expectedTargetingHash: TARGETING_HASH,
      targetingHashMatchesExpected: revision.activeTargetingHash === TARGETING_HASH,
    };
    if (program.source_mission_id !== MISSION_ID) {
      report.warnings.push('program_source_mission_id differs from expected constant (verify manually)');
    }
  }

  const recovery = await require('../services/anchorEmailRecovery').loadRecoveryState(pool, { now: new Date() });
  report.recovery = recovery;
  if (!['legacy', 'scoped_resume'].includes(recovery.mode)) {
    report.blockers.push(`recovery_mode_${recovery.mode}`);
  }

  let researchPause = null;
  try {
    require('../utils/anchorResearchProviderPause').assertResearchProviderAllowed('research', TENANT_ID);
    researchPause = 'allowed';
  } catch (e) {
    researchPause = e.code || e.message;
    report.blockers.push(researchPause);
  }
  report.researchProvider = researchPause;

  const grant = await inspectResearchOnlyGrant();
  report.researchOnlyGrant = grant;
  if (grant.active) {
    report.blockers.push('research_only_grant_active_bypasses_trigger_path');
  }

  report.preparationGate = {
    sendingEnabled: governedOutboundEnabledForTenant(TENANT_ID),
    preparationEnabled: governedOutboundPreparationEnabledForTenant(TENANT_ID),
  };
  if (!report.preparationGate.preparationEnabled) {
    report.blockers.push('anchor_preparation_gate_closed');
  }

  report.procurement = {
    liveSearchEnv: process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH === 'true',
    productionFixtureLaneDisabled: productionFixtureLaneDisabled(),
  };

  const ledger = await pool.query(
    `SELECT record_kind, count(*)::int AS n FROM anchor_trigger_event_records
     WHERE tenant_id=$1 AND mission_id=$2 AND targeting_hash=$3 AND invalidated_at IS NULL
     GROUP BY record_kind`,
    [TENANT_ID, MISSION_ID, TARGETING_HASH],
  ).catch(() => ({ rows: [] }));
  report.allocationLedger = ledger.rows;

  report.cycleBudgetEstimate = estimateCanonicalMaxOutboundControlCycle({
    liveProcurementEnabled: report.procurement.liveSearchEnv,
  });

  report.ready = report.blockers.length === 0;
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
  if (!report.ready) process.exitCode = 2;
}

main()
  .catch((err) => {
    console.error(err.code || err.message || err);
    process.exitCode = 1;
  })
  .finally(() => pool.end().catch(() => {}));