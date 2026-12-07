'use strict';

/**
 * ANCHOR-ACQ-TARGET-002 — operator admission / activation CLI.
 * See services/anchorTriggerEventMissionRevision.js for the revision payload.
 */

try { require('dotenv').config(); } catch { /* optional */ }
const pool = require('../db');
const {
  validateGeographyAgainstPersisted,
  targetingStrategyHash,
  resolveTriggerEventTargeting,
} = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const cfg = require('../config/anchorTriggerEventTargeting');
const {
  triggerEventSuccessorMission,
  CONFIRMATION,
  TENANT_ID,
  buildTargetingStrategy,
} = require('../services/anchorTriggerEventMissionRevision');
const { apply: capacityApply } = require('./activateAnchorInventoryCapacityMission');
const { evaluateRevisionSatisfaction } = require('../services/anchorTriggerEventActivationIdempotency');

async function countPendingPreparedEnvelope(db, programId) {
  const pending = (await db.query(`SELECT count(*)::int AS n FROM acquisition_outbound_items i
    JOIN acquisition_outbound_envelopes e ON e.id=i.envelope_id
    WHERE i.tenant_id=$1 AND e.program_id=$2 AND i.status IN ('pending','attempted','uncertain')`, [TENANT_ID, programId])).rows[0]?.n || 0;
  return pending;
}

async function plan(db = pool, build = triggerEventSuccessorMission) {
  const program = (await db.query(`SELECT * FROM acquisition_outbound_programs
    WHERE tenant_id=$1 AND mode<>'revoked' ORDER BY authorized_at DESC LIMIT 1`, [TENANT_ID])).rows[0];
  if (!program) throw new Error('anchor_program_not_found');
  const source = (await db.query('SELECT * FROM acquisition_missions WHERE tenant_id=$1 AND id=$2', [TENANT_ID, program.source_mission_id])).rows[0];
  if (!source) throw new Error('anchor_source_mission_not_found');
  const revision = evaluateRevisionSatisfaction(source);
  const mission = revision.satisfied ? null : build(source);
  const activeTargeting = revision.satisfied
    ? resolveTriggerEventTargeting(source)
    : mission.structuredMission.targetingStrategy;
  const geoCheck = validateGeographyAgainstPersisted(
    activeTargeting,
    source.payload?.structuredMission?.geography?.cities || [],
  );
  const successorMissionId = revision.satisfied ? source.id : mission.id;
  const existing = (await db.query('SELECT id FROM acquisition_missions WHERE tenant_id=$1 AND id=$2', [TENANT_ID, successorMissionId])).rows[0];
  const pendingPrepared = await countPendingPreparedEnvelope(db, program.id);
  return {
    apply: false,
    specId: cfg.SPEC_ID,
    programMode: program.mode,
    programId: program.id,
    currentMissionId: source.id,
    successorMissionId,
    revisionSatisfied: revision.satisfied,
    revisionSatisfiedReason: revision.reason,
    targetingStrategy: activeTargeting,
    targetingStrategyHash: revision.satisfied
      ? revision.activeTargetingHash
      : targetingStrategyHash(mission.structuredMission.targetingStrategy),
    geographyValidation: geoCheck,
    eligibleSubsegments: revision.satisfied
      ? (source.payload?.structuredMission?.market?.eligibleSubsegments || mission.structuredMission.market.eligibleSubsegments)
      : mission.structuredMission.market.eligibleSubsegments,
    cities: revision.satisfied
      ? (activeTargeting?.geography?.cities || [])
      : mission.structuredMission.geography.cities,
    alreadyAdmitted: Boolean(existing),
    pendingPreparedEnvelope: pendingPrepared,
    outboundEligible: false,
    shadowProgramUnchanged: program.mode === 'shadow',
  };
}

async function admit(db = pool, build = triggerEventSuccessorMission) {
  const review = await plan(db, build);
  if (review.revisionSatisfied) {
    return {
      admitted: false,
      idempotent: true,
      revisionSatisfied: true,
      successorMissionId: review.successorMissionId,
      outboundEligible: false,
    };
  }
  const mission = build((await db.query('SELECT * FROM acquisition_missions WHERE tenant_id=$1 AND id=$2',
    [TENANT_ID, review.currentMissionId])).rows[0]);
  await db.query(`INSERT INTO acquisition_missions (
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
  const row = (await db.query('SELECT id FROM acquisition_missions WHERE tenant_id=$1 AND id=$2', [TENANT_ID, mission.id])).rows[0];
  return {
    admitted: Boolean(row),
    idempotent: review.alreadyAdmitted,
    successorMissionId: mission.id,
    outboundEligible: false,
  };
}

async function activateProgram(db = pool, build = triggerEventSuccessorMission) {
  const review = await plan(db, build);
  if (review.revisionSatisfied) {
    return {
      activated: false,
      idempotent: true,
      revisionSatisfied: true,
      sourceMissionId: review.currentMissionId,
      pending: review.pendingPreparedEnvelope,
    };
  }
  return capacityApply(db, build);
}

if (require.main === module) {
  const confirm = process.argv.find(arg => arg.startsWith('--confirm='))?.split('=')[1];
  const doAdmit = process.argv.includes('--admit');
  const doActivate = process.argv.includes('--activate');
  if ((doAdmit || doActivate) && confirm !== CONFIRMATION) {
    throw new Error(`Refusing without --confirm=${CONFIRMATION}`);
  }
  const run = doActivate ? activateProgram(pool) : doAdmit ? admit(pool) : plan(pool);
  run
    .then(result => console.log(JSON.stringify(result, null, 2)))
    .catch(err => { console.error(err.message || err); process.exitCode = 1; })
    .finally(() => pool.end().catch(() => {}));
}

module.exports = {
  CONFIRMATION,
  TENANT_ID,
  buildTargetingStrategy,
  triggerEventSuccessorMission,
  plan,
  admit,
  activateProgram,
};