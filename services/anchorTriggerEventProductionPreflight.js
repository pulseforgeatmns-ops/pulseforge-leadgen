'use strict';

const { evaluateRevisionSatisfaction } = require('./anchorTriggerEventActivationIdempotency');
const { productionFixtureLaneDisabled } = require('./anchorGovernmentProcurementDiscovery');
const { estimateCanonicalMaxOutboundControlCycle } = require('./anchorTriggerEventCycleBudgetEstimate');
const {
  governedOutboundPreparationEnabledForTenant,
  governedOutboundEnabledForTenant,
} = require('./governedOutboundTenant');
const { durableSchedulingEnabled } = require('./governedOutboundStageScheduler');
const { isTenantDiscoveryMemoryEnabled } = require('./scoutTenantDiscoveryMemory');

async function inspectAnchorTriggerEventPreflight(pool, options = {}) {
  const env = options.env || process.env;
  const TENANT_ID = String(options.tenantId || '10');
  const MISSION_ID = options.missionId
    || env.ANCHOR_TRIGGER_EVENT_MISSION_ID
    || 'mission_anchor_trigger_events_d4485c27a777a54f886d';
  const TARGETING_HASH = options.targetingHash
    || env.ANCHOR_TRIGGER_EVENT_TARGETING_HASH
    || '12054f414cd97b4897a2aad1f45f2ae8d7fa93c59fac383b1d1517914a16ac26';

  const report = {
    tenantId: TENANT_ID,
    inspectedAt: new Date().toISOString(),
    blockers: [],
    warnings: [],
  };

  const program = (await pool.query(
    `SELECT id, mode, source_mission_id FROM acquisition_outbound_programs
     WHERE tenant_id=$1 AND mode<>'revoked' ORDER BY authorized_at DESC LIMIT 1`,
    [TENANT_ID],
  )).rows[0];
  if (!program) report.blockers.push('anchor_program_not_found');
  if (program) {
    report.programMode = { mode: program.mode, shadowRequired: true };
    if (program.mode !== 'shadow') {
      report.blockers.push(`anchor_program_not_shadow_${program.mode}`);
    }
  }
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
      report.blockers.push('trigger_event_mission_id_mismatch');
    }
    if (revision.activeTargetingHash && revision.activeTargetingHash !== TARGETING_HASH) {
      report.blockers.push('trigger_event_targeting_hash_mismatch');
    }
    if (!revision.satisfied) {
      report.blockers.push(`trigger_event_revision_unsatisfied_${revision.reason || 'unknown'}`);
    }
  }

  const recovery = await require('./anchorEmailRecovery').loadRecoveryState(pool, { now: new Date() });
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

  let grant = { active: false, grant: null };
  try {
    const { rows } = await pool.query(`SELECT id, grant_hash, revoked_at, expires_at
      FROM scout_research_only_grants
      WHERE tenant_id=$1 AND revoked_at IS NULL AND expires_at > now()
      ORDER BY created_at DESC LIMIT 1`, [TENANT_ID]);
    grant = { active: rows.length > 0, grant: rows[0] || null };
  } catch {
    grant = { active: false, grant: null, schemaUnavailable: true };
  }
  report.researchOnlyGrant = grant;
  if (grant.active) {
    report.blockers.push('research_only_grant_active_bypasses_trigger_path');
  }

  const sendingEnabled = governedOutboundEnabledForTenant(TENANT_ID);
  report.preparationGate = {
    sendingEnabled,
    outboundDisabled: !sendingEnabled,
    preparationEnabled: governedOutboundPreparationEnabledForTenant(TENANT_ID, sendingEnabled),
  };
  if (!report.preparationGate.preparationEnabled) {
    report.blockers.push('anchor_preparation_gate_closed');
  }
  if (sendingEnabled) {
    report.blockers.push('anchor_outbound_send_enabled');
  }

  report.durableScheduling = {
    enabled: durableSchedulingEnabled(),
    requiredDisabled: true,
  };
  if (durableSchedulingEnabled()) {
    report.blockers.push('governed_outbound_durable_scheduling_enabled');
  }

  report.discoveryMemory = {
    anchorDiscoveryMemoryEnabled: isTenantDiscoveryMemoryEnabled(TENANT_ID, env),
    envFlag: env.SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED || null,
  };
  if (!report.discoveryMemory.anchorDiscoveryMemoryEnabled) {
    report.blockers.push('scout_anchor_discovery_memory_required');
  }

  report.procurement = {
    liveSearchEnv: env.ANCHOR_PROCUREMENT_LIVE_SEARCH === 'true',
    productionFixtureLaneDisabled: productionFixtureLaneDisabled(),
  };
  if (report.procurement.liveSearchEnv) {
    report.blockers.push('anchor_procurement_live_search_enabled');
  }

  try {
    const reg = await pool.query("SELECT to_regclass('public.anchor_trigger_event_records') AS rel");
    const allocationSchemaAvailable = Boolean(reg.rows[0]?.rel);
    report.allocationSchema = { available: allocationSchemaAvailable };
    if (!allocationSchemaAvailable) {
      report.blockers.push('anchor_trigger_allocation_schema_missing');
    } else {
      const ledger = await pool.query(
        `SELECT record_kind, count(*)::int AS n FROM anchor_trigger_event_records
         WHERE tenant_id=$1 AND mission_id=$2 AND targeting_hash=$3 AND invalidated_at IS NULL
         GROUP BY record_kind`,
        [TENANT_ID, MISSION_ID, TARGETING_HASH],
      );
      report.allocationLedger = ledger.rows;
    }
  } catch (error) {
    report.allocationSchema = { available: false, error: error.code || error.message };
    report.blockers.push('anchor_trigger_allocation_schema_unavailable');
  }

  report.cycleBudgetEstimate = estimateCanonicalMaxOutboundControlCycle({
    liveProcurementEnabled: report.procurement.liveSearchEnv,
  });

  report.ready = report.blockers.length === 0;
  return report;
}

async function assertAnchorTriggerEventPreflightReady(pool, options = {}) {
  const report = await inspectAnchorTriggerEventPreflight(pool, options);
  if (!report.ready) {
    throw Object.assign(new Error('anchor_trigger_event_preflight_blocked'), {
      code: 'anchor_trigger_event_preflight_blocked',
      blockers: report.blockers,
      report,
    });
  }
  return report;
}

module.exports = {
  inspectAnchorTriggerEventPreflight,
  assertAnchorTriggerEventPreflightReady,
};