'use strict';

/**
 * Production entry point for ANCHOR-ACQ-TARGET-002 cross-cycle research.
 */

const {
  loadMissionAllocationState,
  processTriggerEventResearchCycle,
  invalidateOrganization,
} = require('./anchorTriggerEventAllocationStore');
const { resolveMissionResearchObjectives } = require('./anchorTriggerEventResearchObjectives');
const { resolveTriggerEventTargeting } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');

async function resolveAuthorizedTriggerEventMission(pool, program, tenantId = '10') {
  const { loadSource } = require('./maxOutboundControlLoop');
  const source = await loadSource(pool, program, tenantId);
  const targeting = resolveTriggerEventTargeting(source);
  if (!targeting) return null;
  return { source, targeting };
}

async function buildMaxTriggerEventReporting(pool, source, meta = {}) {
  const state = await loadMissionAllocationState(pool, source);
  return {
    ...state,
    // Outstanding research is measured against delivered organizations only.
    triggerEventResearch: resolveMissionResearchObjectives(source, state.deliveredAllocation || state.allocation),
    missionComplete: state.complete,
    blockers: state.complete ? [] : ['allocation_incomplete', ...(meta.blockers || [])],
    researchOnlyExecutionStatus: meta.researchOnly ? 'research_only' : 'governed_preparation',
  };
}

module.exports = {
  resolveAuthorizedTriggerEventMission,
  loadMissionAllocationState,
  processTriggerEventResearchCycle,
  invalidateOrganization,
  buildMaxTriggerEventReporting,
};