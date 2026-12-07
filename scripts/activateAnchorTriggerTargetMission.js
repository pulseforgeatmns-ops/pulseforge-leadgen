'use strict';

/**
 * Proposes an immutable successor to Anchor's approved facility-buyer mission
 * that records the operator-approved trigger-led acquisition mix. It preserves
 * the same geography and facility/FOH membership, grants no research,
 * enrichment, preparation or send authority, and works against an active or
 * shadow program only after all prepared outbound items have drained.
 *
 * Review: node scripts/activateAnchorTriggerTargetMission.js
 * Apply:  node scripts/activateAnchorTriggerTargetMission.js --apply --confirm=anchor-trigger-target-revision-2026-12-07
 */
require('dotenv').config();
const pool = require('../db');
const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { plan, apply } = require('./activateAnchorInventoryCapacityMission');
const { facilityBuyerSuccessorMission, ELIGIBLE_SUBSEGMENTS, SERVICE_CITIES } = require('./activateAnchorFacilityBuyerMission');

const TENANT_ID = '10';
const VERSION = '2026-12-07';
const CONFIRMATION = 'anchor-trigger-target-revision-2026-12-07';
const TARGET_LANES = Object.freeze([
  Object.freeze({ id: 'active_purchasing_or_renewal', target: 8, evidence: ['rfp', 'bid', 'contract_renewal', 'vendor_transition'] }),
  Object.freeze({ id: 'opening_or_expansion', target: 7, evidence: ['opening', 'expansion', 'new_location', 'lease', 'facility_growth'] }),
  Object.freeze({ id: 'regulatory_or_compliance', target: 5, evidence: ['inspection', 'compliance', 'health_safety', 'facility_requirement'] }),
  Object.freeze({ id: 'construction_or_turnover', target: 5, evidence: ['construction', 'renovation', 'turnover', 'occupancy_change'] }),
  Object.freeze({ id: 'hiring_shortage', target: 5, evidence: ['cleaning_hiring', 'janitorial_hiring', 'facility_staffing'] }),
]);
const PRIORITY_VERTICALS = Object.freeze([
  'managed_facilities', 'schools_campuses', 'commercial_property_management',
  'manufacturers_warehouses', 'dealerships', 'multi_location_operators', 'restaurant_foh',
]);

function triggerTargetRevisionMission(row) {
  const now = new Date().toISOString();
  const base = facilityBuyerSuccessorMission(row);
  const structured = base.structuredMission || {};
  const targetProfile = {
    version: 'anchor-trigger-target-v1',
    totalTarget: 30,
    lanes: TARGET_LANES.map(lane => ({ ...lane })),
    hiringShareCap: 0.2,
    priorityVerticals: [...PRIORITY_VERTICALS],
    governmentProcurement: {
      included: true,
      mode: 'research_only',
      excludes: ['automated_bid_submission', 'automated_outreach'],
    },
    operatingRule: 'A candidate remains unsendable until the existing identity, buyer-evidence, verification, ownership, suppression and operator controls pass.',
  };
  const id = `mission_anchor_trigger_targets_${hash([row.id, targetProfile, VERSION]).slice(0, 20)}`;
  const constraints = [...new Set([
    ...(base.constraints || []),
    'Target acquisition uses a 30-record trigger mix: 8 active purchasing/renewal, 7 opening/expansion, 5 regulatory/compliance, 5 construction/turnover, 5 hiring-shortage.',
    'Hiring-shortage signals are capped at 20% of target mix and do not establish buying intent by themselves.',
    'Government procurement is research-only; no bid submission or outreach is automated.',
  ])];
  return {
    ...base,
    id,
    title: `${base.title} — trigger targets`,
    objective: `${base.objective} Revised ${VERSION}: use the approved trigger-led target mix and research government procurement without creating outreach authority.`,
    createdBy: 'operator_authorized_anchor_trigger_target_revision',
    structuredMission: { ...structured, targeting: targetProfile, immutable: true },
    constraints,
    predecessorMissionId: row.id,
    authorizationEvidence: {
      kind: 'operator_instruction',
      receivedAt: now,
      scope: 'Anchor trigger-led target revision: 8 purchasing/renewal, 7 opening/expansion, 5 compliance, 5 turnover, 5 hiring-shortage; government procurement research-only; existing managed-facility and restaurant-FOH scope retained.',
    },
    createdAt: now,
    updatedAt: now,
  };
}

if (require.main === module) {
  const doApply = process.argv.includes('--apply');
  const confirm = process.argv.find(arg => arg.startsWith('--confirm='))?.split('=')[1];
  if (doApply && confirm !== CONFIRMATION) throw new Error(`Refusing apply without --confirm=${CONFIRMATION}`);
  (doApply ? apply(pool, triggerTargetRevisionMission) : plan(pool, triggerTargetRevisionMission).then(row => ({
    apply: false,
    currentMissionId: row.source.id,
    successorMissionId: row.mission.id,
    mode: row.program.mode,
    eligibleSubsegments: row.mission.structuredMission.market.eligibleSubsegments,
    cities: row.mission.structuredMission.geography.cities,
    targeting: row.mission.structuredMission.targeting,
    pending: row.pending,
    policyHash: row.policyHash,
    scopeHash: row.scopeHash,
  })))
    .then(result => console.log(JSON.stringify(result, null, 2)))
    .catch(err => { console.error(err.message || err); process.exitCode = 1; })
    .finally(() => pool.end().catch(() => {}));
}

module.exports = {
  TENANT_ID, VERSION, CONFIRMATION, TARGET_LANES, PRIORITY_VERTICALS,
  ELIGIBLE_SUBSEGMENTS, SERVICE_CITIES, triggerTargetRevisionMission,
};
