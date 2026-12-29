'use strict';

function anchorAcquisitionGatesActive(tenantId, mission = {}, program = {}) {
  if (String(tenantId) !== '10') return false;
  if (mission.structuredMission?.anchorV3 || program.policy?.anchorV3) return true;
  // The reviewed trigger-event source predates the missionKind marker. Bind
  // that source explicitly; unrelated historical CRM programs keep their
  // established qualification contract.
  const reviewedSource = 'mission_anchor_trigger_events_d4485c27a777a54f886d';
  if (program?.source_mission_id === reviewedSource
    || mission?.id === reviewedSource
    || mission?.orchestrationMissionId === reviewedSource) return true;
  const policy = program.policy || mission.policy || {};
  if (policy.anchorAcquisitionGates === false) return false;
  if (policy.anchorAcquisitionGates === true) return true;
  const missionKind = policy.missionKind || mission.missionKind;
  return missionKind === 'facility_buyer';
}

module.exports = {
  anchorAcquisitionGatesActive,
};
