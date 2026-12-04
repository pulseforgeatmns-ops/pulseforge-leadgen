'use strict';

function anchorAcquisitionGatesActive(tenantId, mission = {}, program = {}) {
  if (String(tenantId) !== '10') return false;
  const policy = program.policy || mission.policy || {};
  if (policy.anchorAcquisitionGates === false) return false;
  if (policy.anchorAcquisitionGates === true) return true;
  const missionKind = policy.missionKind || mission.missionKind;
  if (missionKind && missionKind !== 'facility_buyer') return false;
  if (missionKind === 'facility_buyer') return true;
  return policy.preparationOnly === true && program.mode === 'shadow';
}

module.exports = {
  anchorAcquisitionGatesActive,
};