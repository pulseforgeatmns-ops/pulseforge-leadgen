'use strict';

function anchorAcquisitionGatesActive(tenantId, mission = {}, program = {}) {
  if (String(tenantId) !== '10') return false;
  const policy = program.policy || {};
  if (policy.anchorAcquisitionGates === false) return false;
  const missionKind = policy.missionKind || mission.missionKind;
  if (missionKind && missionKind !== 'facility_buyer') return false;
  if (missionKind === 'facility_buyer') return true;
  const objective = String(mission.objective || mission.targetSegment || '').toLowerCase();
  if (/facility buyer|facility_buyer|janitorial acquisition|acquire facility/.test(objective)) return true;
  return policy.preparationOnly === true && program.mode === 'shadow';
}

module.exports = {
  anchorAcquisitionGatesActive,
};