'use strict';

const { PLACES_UPPER_BOUND } = require('../utils/apiPricing');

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

  const authority = require('../config/anchorProcurementAuthority').authorityStatus();
  report.procurement = {
    liveSearchEnv: env.ANCHOR_PROCUREMENT_LIVE_SEARCH === 'true',
    productionFixtureLaneDisabled: productionFixtureLaneDisabled(),
    // A live result can qualify only through the page verifier, and the verifier
    // refuses every page until the operator approves the authority allowlist.
    // The lane itself stays blocked below until separately authorized.
    qualifiableViaLiveSearch: authority.approved && authority.verifiedHosts.length > 0,
    authority,
    procurementSerpSubcap: authority.subcap,
  };
  if (report.procurement.liveSearchEnv) {
    report.blockers.push('anchor_procurement_live_search_enabled');
  }

  report.triggerEventPublicWeb = {
    independentOfProcurementLiveSearch: true,
    note: 'trigger_event_public_web discovery uses trigger_event_serp_query; not gated on ANCHOR_PROCUREMENT_LIVE_SEARCH',
  };

  let serpSpendProviderReady = false;
  try {
    const { rows } = await pool.query(
      `SELECT provider, paused FROM api_spend_policies WHERE provider IN ('serpapi') LIMIT 1`,
    );
    serpSpendProviderReady = rows.length > 0;
    report.serpApiSpendProvider = { migrationApplied: serpSpendProviderReady, policy: rows[0] || null };
  } catch {
    report.serpApiSpendProvider = {
      migrationApplied: false,
      requiredMigration: 'migrations/2026-12-07-serpapi-api-spend-provider.sql',
    };
    report.warnings.push('serpapi_api_spend_provider_schema_unverified');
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

  const missionBudget = mission?.payload?.structuredMission?.triggerEventResearchBudget
    || mission?.structuredMission?.triggerEventResearchBudget
    || null;
  const authorizedLimits = missionBudget?.limits || {
    cycleUsd: 2,
    serpQueries: 8,
    google_places: { text_search: 3, place_details: 20 },
    contactEnrichment: { hunter: 0, prospeo: 0, bouncer: 0 },
  };
  report.authorizedResearchBudget = {
    missionPayload: Boolean(missionBudget),
    authorized: missionBudget?.authorized !== false,
    targetingHash: missionBudget?.targetingHash || null,
    limits: authorizedLimits,
    contactEnrichmentDisabled: (
      Number(authorizedLimits.contactEnrichment?.hunter || 0) === 0
      && Number(authorizedLimits.contactEnrichment?.prospeo || 0) === 0
      && Number(authorizedLimits.contactEnrichment?.bouncer || 0) === 0
    ),
    enforcement: {
      cycleUsdCeiling: `anchorTriggerEventResearchBudget + api_usage_events (scope cycle, budgetScope trigger_event_research)`,
      sharedSerpCeiling: `trigger_event_serp_query and procurement_serp_query share serpQueries=${authorizedLimits.serpQueries ?? 8}`,
      serpMeteringMigration: 'migrations/2026-12-07-serpapi-api-spend-provider.sql',
      reservationRetries: 'failed Serp reservations remain committed; retries require new admission',
      publicWebIndependentOfProcurementFlag: true,
    },
  };
  {
    const { normalizeLimits, DEFAULT_SERP_PER_QUERY_USD } = require('./anchorTriggerEventResearchBudget');
    const limits = normalizeLimits(authorizedLimits);
    const serpUsd = limits.serpQueries * DEFAULT_SERP_PER_QUERY_USD;
    const placesUsd = limits.google_places.text_search * PLACES_UPPER_BOUND.text_search
      + limits.google_places.place_details * PLACES_UPPER_BOUND.place_details;
    report.authorizedResearchBudget.worstCase = {
      serpUsd: Number(serpUsd.toFixed(4)),
      placesUsd: Number(placesUsd.toFixed(4)),
      cycleUsd: limits.cycleUsd,
      // Admission reserves the Serp share, so Places can never starve the authorized Serp queries.
      serpHeadroomEnforced: true,
      placesLimitedByHeadroom: serpUsd + placesUsd > limits.cycleUsd + 1e-9,
    };
  }
  if (missionBudget && missionBudget.authorized === false) {
    report.blockers.push('trigger_event_research_budget_not_authorized');
  }

  report.cycleBudgetEstimate = estimateCanonicalMaxOutboundControlCycle({
    liveProcurementEnabled: report.procurement.liveSearchEnv,
    triggerEventBudgetLimits: authorizedLimits,
  });
  report.cycleBudgetEstimate.notes = [
    'Authoritative caps are mission payload triggerEventResearchBudget.limits (see authorizedResearchBudget).',
    'Place-details count follows ticket queue depth on the replenishment path.',
    'Contact enrichment caps at zero skip Hunter/Prospeo on the canonical MOC path.',
  ];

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