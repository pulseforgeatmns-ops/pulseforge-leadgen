'use strict';

// Both callers supply an already reviewed immutable Anchor revision.
module.exports = async function insertAnchorMission(db,mission) {
  const TENANT_ID = '10';
  if (String(mission.tenantId)!==TENANT_ID) throw Error('anchor_mission_tenant');
  return db.query(`INSERT INTO acquisition_missions (
      id,tenant_id,client_id,stage,status,objective,target_segment,campaign,title,priority,
      confidence,owner,created_by,orchestration_mission_id,payload,created_at,updated_at
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15::jsonb,$16,$17)
    ON CONFLICT (id) DO NOTHING`, [
    mission.id, TENANT_ID, mission.clientId, mission.stage,
    mission.status, mission.objective, mission.targetSegment,
    mission.campaign, mission.title, mission.priority,
    mission.confidence, mission.owner, mission.createdBy,
    mission.orchestrationMissionId, JSON.stringify(mission),
    mission.createdAt, mission.updatedAt,
  ]);
};
