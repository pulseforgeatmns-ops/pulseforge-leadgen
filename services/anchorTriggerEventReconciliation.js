'use strict';

const { resolveTriggerEventTargeting, targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { reconcileQualifiedBatch } = require('./anchorTriggerEventAllocation');
const { qualifyTriggerEventCandidate } = require('./anchorTriggerEventQualification');

function buildTargetingOperationalReadModel(source, rows = [], meta = {}) {
  const payload = source?.payload || source || {};
  const missionId = source?.id || payload.id || null;
  const targeting = resolveTriggerEventTargeting(source);
  if (!targeting) return null;

  const qualifiedRows = [];
  const unqualified = [];
  const duplicates = [];
  const excluded = [];
  const seen = new Set();

  for (const candidate of rows) {
    const result = qualifyTriggerEventCandidate(candidate, {
      targeting,
      missionCities: targeting.geography.cities,
      missionRevisionId: missionId,
    });
    if (!result.qualified) {
      if (result.reason === 'duplicate') duplicates.push(candidate);
      else if (result.reason === 'excluded_segment' || result.reason === 'out_of_territory') excluded.push({ candidate, reason: result.reason });
      else unqualified.push({ candidate, reason: result.reason });
      continue;
    }
    const key = result.organizationKey;
    if (seen.has(key)) { duplicates.push(candidate); continue; }
    seen.add(key);
    qualifiedRows.push({ ...candidate, ...result });
  }

  const reconciliation = reconcileQualifiedBatch(qualifiedRows, targeting);

  return {
    missionRevisionId: missionId,
    parentMissionId: payload.predecessorMissionId || null,
    authorizationProvenance: payload.authorizationEvidence || null,
    targetingStrategyVersion: targeting.version,
    targetingStrategyHash: targetingStrategyHash(targeting),
    researchOnlyExecutionStatus: meta.researchOnly === true ? 'research_only' : 'governed_preparation',
    targetByCategory: targeting.triggerCategoryAllocation,
    qualifiedByCategory: reconciliation.allocation.qualifiedByCategory,
    governmentProcurementDiscovered: rows.filter(r => r.discoveryChannel === 'government_procurement'
      || r.discoverySource === 'government_procurement').length,
    evidenceQualifiedCount: reconciliation.accepted.length,
    unqualifiedCount: unqualified.length,
    duplicateRejectedCount: duplicates.length,
    excludedRejectedCount: excluded.length,
    hiringShortagePercentage: reconciliation.allocation.hiringShortageShare,
    allocationDeficits: reconciliation.allocation.deficits,
    overflowCount: reconciliation.allocation.overflowCount,
    researchBudgetConsumption: meta.researchBudget || null,
    blockers: reconciliation.allocation.complete ? [] : ['allocation_incomplete'],
    incompleteReasons: reconciliation.outstanding,
    outboundDisabled: true,
  };
}

module.exports = { buildTargetingOperationalReadModel };