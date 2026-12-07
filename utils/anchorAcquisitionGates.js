'use strict';

function anchorAcquisitionGatesActive(tenantId, mission = {}, program = {}) {
  if (String(tenantId) !== '10') return false;
  // Every governed Anchor execution is first-touch facility-buyer outreach.
  // A send-capable grant must not bypass qualification simply because its
  // historical policy predates missionKind/preparationOnly metadata.
  if (program?.id && String(program.tenant_id || program.policy?.tenantId || '10') === '10') return true;
  if (mission?.orchestrationMissionId) return true;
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
