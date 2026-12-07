'use strict';

/**
 * ANCHOR-ACQ-TARGET-002 — resolve and validate trigger-event targeting on acquisition missions.
 * Backward compatible: missions without targetingStrategy behave unchanged.
 */

const config = require('../../config/anchorTriggerEventTargeting');
const { asText } = require('./types');
const { hash } = require('./DailyOutboundPolicy');

function allocationTotal(allocation) {
  return Object.values(allocation || {}).reduce((sum, n) => sum + Number(n || 0), 0);
}

function normalizeTriggerCategoryAllocation(input = {}) {
  const out = {};
  for (const key of Object.values(config.TRIGGER_CATEGORIES)) {
    const n = Number(input[key]);
    out[key] = Number.isFinite(n) && n >= 0 ? Math.floor(n) : config.TRIGGER_CATEGORY_ALLOCATION[key];
  }
  return out;
}

function normalizeTargetingStrategy(input = {}) {
  if (!input || typeof input !== 'object') return null;
  if (asText(input.specId) !== config.SPEC_ID && asText(input.version) !== config.TARGETING_VERSION) {
    if (input.enabled !== true) return null;
  }
  const cities = Array.isArray(input.geography?.cities)
    ? input.geography.cities.map(asText).filter(Boolean)
    : [...config.SERVICE_CITIES];
  const allocation = normalizeTriggerCategoryAllocation(input.triggerCategoryAllocation || {});
  const batchSize = Number(input.batchSize);
  return {
    specId: config.SPEC_ID,
    version: asText(input.version) || config.TARGETING_VERSION,
    enabled: true,
    batchSize: Number.isFinite(batchSize) && batchSize > 0 ? Math.floor(batchSize) : config.BATCH_SIZE,
    hiringShortageMaxShare: Number(input.hiringShortageMaxShare) || config.HIRING_SHORTAGE_MAX_SHARE,
    triggerCategoryAllocation: allocation,
    verticalPriorities: {
      tier1: Array.isArray(input.verticalPriorities?.tier1)
        ? input.verticalPriorities.tier1.map(asText).filter(Boolean)
        : [...config.VERTICAL_PRIORITY_TIER_1],
      tier2: Array.isArray(input.verticalPriorities?.tier2)
        ? input.verticalPriorities.tier2.map(asText).filter(Boolean)
        : [...config.VERTICAL_PRIORITY_TIER_2],
    },
    excludedSegments: Array.isArray(input.excludedSegments)
      ? input.excludedSegments.map(asText).filter(Boolean)
      : [...config.EXCLUDED_SEGMENTS],
    discoveryLanes: {
      governmentProcurement: input.discoveryLanes?.governmentProcurement !== false,
      publicBusinessData: input.discoveryLanes?.publicBusinessData !== false,
    },
    relationshipPipelinePreserved: input.relationshipPipelinePreserved !== false,
    geography: { cities, state: asText(input.geography?.state) || 'NH' },
    completionCriteria: {
      qualifiedEvidenceRequired: true,
      uniqueOrganizations: true,
      minQualifiedCount: Number.isFinite(batchSize) ? Math.floor(batchSize) : config.BATCH_SIZE,
    },
  };
}

function resolveTriggerEventTargeting(missionOrPayload) {
  const payload = missionOrPayload?.payload || missionOrPayload || {};
  const structured = payload.structuredMission || missionOrPayload?.structuredMission || {};
  const raw = structured.targetingStrategy;
  if (!raw) return null;
  const normalized = normalizeTargetingStrategy(raw);
  if (!normalized) return null;
  return normalized;
}

function validateGeographyAgainstPersisted(targeting, persistedCities = []) {
  const expected = [...config.SERVICE_CITIES].sort();
  const persisted = [...new Set((persistedCities || []).map(c => asText(c)).filter(Boolean))].sort();
  const targetingCities = [...(targeting?.geography?.cities || [])].sort();
  const discrepancies = [];
  if (JSON.stringify(persisted) !== JSON.stringify(expected) && persisted.length > 0) {
    discrepancies.push({ kind: 'persisted_mission_geography', expected, observed: persisted });
  }
  if (JSON.stringify(targetingCities) !== JSON.stringify(expected)) {
    discrepancies.push({ kind: 'revision_geography', expected, observed: targetingCities });
  }
  return { valid: discrepancies.length === 0, discrepancies, canonicalCities: expected };
}

function targetingStrategyHash(targeting) {
  if (!targeting) return null;
  return hash({
    specId: targeting.specId,
    version: targeting.version,
    allocation: targeting.triggerCategoryAllocation,
    cities: targeting.geography?.cities,
    batchSize: targeting.batchSize,
  });
}

function assertAllocationShape(targeting) {
  if (!targeting) return { ok: false, reason: 'targeting_missing' };
  const total = allocationTotal(targeting.triggerCategoryAllocation);
  if (total !== targeting.batchSize) {
    return { ok: false, reason: 'allocation_total_mismatch', expected: targeting.batchSize, observed: total };
  }
  return { ok: true };
}

module.exports = {
  normalizeTargetingStrategy,
  resolveTriggerEventTargeting,
  validateGeographyAgainstPersisted,
  targetingStrategyHash,
  assertAllocationShape,
  allocationTotal,
};