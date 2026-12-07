'use strict';

const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const {
  targetingStrategyHash,
  assertAllocationShape,
} = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const cfg = require('../config/anchorTriggerEventTargeting');

const ELIGIBLE_SUBSEGMENTS = Object.freeze(['managed_facilities', 'restaurant_foh']);
const SERVICE_CITIES = Object.freeze([
  'Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack',
]);
const RETIRED_SUBSEGMENTS = Object.freeze(['realtor', 'str_manager', 'property_manager', 'commercial_office']);

function facilityBuyerSuccessorMission(row) {
  const now = new Date().toISOString();
  const payload = structuredClone(row.payload || {});
  const structured = payload.structuredMission || {};
  const market = structured.market || {};
  const geography = structured.geography || {};
  const constraints = [...new Set([
    ...(Array.isArray(payload.constraints) ? payload.constraints : []),
    'Priority: schools/campuses/large facilities; commercial property managers with facility-service purchasing responsibility; manufacturers, warehouses and distribution centers; multi-location operators and dealerships.',
    'Residential real estate agents and brokerage offices are not targeted.',
    'Short-term-rental hosts and small offices without meaningful recurring contract potential are not targeted.',
    'Restaurant acquisition is front-of-house only.',
    'Service geography: Manchester, Bedford, Londonderry, Hooksett, Auburn, Goffstown, Nashua and Merrimack, NH.',
  ])];
  const version = '2026-10-28';
  const id = `mission_anchor_facility_buyers_${hash([row.id, ELIGIBLE_SUBSEGMENTS, SERVICE_CITIES, version]).slice(0, 20)}`;
  return {
    id,
    tenantId: '10',
    clientId: row.client_id,
    stage: row.stage,
    status: row.status,
    objective: `${row.objective} Revised ${version}: prioritize institutional, commercial-property, industrial and multi-site facility buyers with recurring cleaning contracts across the full Anchor service geography.`,
    targetSegment: row.target_segment,
    campaign: row.campaign,
    title: `${row.title || 'Anchor acquisition'} — facility buyers`,
    priority: row.priority,
    confidence: row.confidence,
    owner: row.owner,
    createdBy: 'operator_authorized_facility_buyer_icp',
    orchestrationMissionId: row.orchestration_mission_id,
    structuredMission: {
      ...structured,
      market: { ...market, eligibleSubsegments: [...ELIGIBLE_SUBSEGMENTS], retiredSubsegments: [...RETIRED_SUBSEGMENTS] },
      geography: { ...geography, cities: [...SERVICE_CITIES] },
      immutable: true,
    },
    constraints,
    predecessorMissionId: row.id,
    authorizationEvidence: {
      kind: 'operator_instruction',
      receivedAt: now,
      scope: 'Anchor P0 facility-buyer ICP: managed facilities and restaurant FOH across eight NH service cities; realtor/STR retired',
    },
    createdAt: now,
    updatedAt: now,
  };
}

function buildTargetingStrategy() {
  return {
    specId: cfg.SPEC_ID,
    version: cfg.TARGETING_VERSION,
    enabled: true,
    batchSize: cfg.BATCH_SIZE,
    hiringShortageMaxShare: cfg.HIRING_SHORTAGE_MAX_SHARE,
    triggerCategoryAllocation: { ...cfg.TRIGGER_CATEGORY_ALLOCATION },
    verticalPriorities: { tier1: [...cfg.VERTICAL_PRIORITY_TIER_1], tier2: [...cfg.VERTICAL_PRIORITY_TIER_2] },
    excludedSegments: [...cfg.EXCLUDED_SEGMENTS],
    discoveryLanes: { governmentProcurement: true, publicBusinessData: true },
    relationshipPipelinePreserved: true,
    geography: { cities: [...cfg.SERVICE_CITIES], state: 'NH' },
    completionCriteria: {
      qualifiedEvidenceRequired: true,
      uniqueOrganizations: true,
      minQualifiedCount: cfg.BATCH_SIZE,
    },
  };
}

function triggerEventSuccessorMission(row) {
  const facilityBase = facilityBuyerSuccessorMission(row);
  const targetingStrategy = buildTargetingStrategy();
  const shape = assertAllocationShape({ ...targetingStrategy, batchSize: cfg.BATCH_SIZE });
  if (!shape.ok) throw new Error(`targeting_allocation_invalid:${shape.reason}`);
  const id = `mission_anchor_trigger_events_${hash([row.id, targetingStrategyHash(targetingStrategy), cfg.TARGETING_VERSION]).slice(0, 20)}`;
  const structuredMission = {
    ...facilityBase.structuredMission,
    successMetric: { type: 'recurring_clients', metric: 'recurring_clients', target: cfg.BATCH_SIZE },
    targetingStrategy,
    market: {
      ...facilityBase.structuredMission.market,
      eligibleSubsegments: [...cfg.RELATIONSHIP_PIPELINE_SUBSEGMENTS],
    },
    geography: {
      ...facilityBase.structuredMission.geography,
      cities: [...cfg.SERVICE_CITIES],
    },
  };
  return {
    ...facilityBase,
    id,
    title: `${facilityBase.title || 'Anchor acquisition'} — trigger-event targeting`,
    objective: `${facilityBase.objective} ANCHOR-ACQ-TARGET-002: evidence-driven trigger-event prospecting (30 qualified organizations) alongside the relationship pipeline; government procurement lane enabled.`,
    structuredMission,
    createdBy: 'operator_authorized_anchor_acq_target_002',
    authorizationEvidence: {
      kind: 'operator_instruction',
      receivedAt: facilityBase.authorizationEvidence?.receivedAt || new Date().toISOString(),
      specId: cfg.SPEC_ID,
      scope: 'Trigger-event acquisition targeting revision; research/preparation only; outbound unchanged',
    },
    predecessorMissionId: row.id,
    idempotencyKey: hash(['anchor-acq-target-002', row.id, cfg.TARGETING_VERSION]),
  };
}

module.exports = {
  buildTargetingStrategy,
  triggerEventSuccessorMission,
  CONFIRMATION: 'anchor-acq-target-002-2026-12-07',
  TENANT_ID: '10',
};