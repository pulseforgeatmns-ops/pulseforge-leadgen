'use strict';

// This grant is for one immutable queue successor. It never amends the
// predecessor, makes a research candidate eligible or creates a cycle.
const { hash, error } = require('./scoutBoundedAcquisitionBudget');
const { hash: ledgerHash, missionScope } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { outboundProgramId } = require('./governedOutboundStore');
const { resolveTriggerEventResearchBudgetAuthorization: resolve } = require('./anchorTriggerEventResearchBudget');

const {actor,retired,predecessor,targetingHash,digest} = require('../config/scoutQueueSuccessor');
const successor = 'mission_anchor_scout_queue_' + digest.slice(0,20);
const event = 'scout_queue_successor';
const limits = {contactEnrichment:{hunter:1,prospeo:0,bouncer:1},cycleUsd:0.4,
  google_places:{text_search:0,place_details:0},serpQueries:0,procurementSerpQueries:0};
const policy = {tenantId:'10',sourceMissionId:successor,scoutQueueOnly:true,proposal:digest,
  dailyCap:0,totalCap:0,preparationEnabled:false,sendingEnabled:false};
function need(ok,code) { if (!ok) throw error('scout_queue_'+code); }

function proposal(source, prior) {
  const m = resolve(source,{tenantId:'10'});
  need(source?.id === predecessor && source.payload?.id === predecessor &&
    String(source.payload.tenantId) === '10' && source.payload.structuredMission?.immutable === true &&
    m.ok && m.targetingHash === targetingHash && m.deferContactEnrichment &&
    prior?.tenant_id === '10' && prior.id === retired && prior.source_mission_id === predecessor &&
    prior.policy?.exactCanary && ledgerHash(prior.policy) === prior.policy_hash &&
    prior.scope_hash === '00ebf5464f27476e5514fdea5db23bb9a9fcf3b792544fa30ff55920d036fa97','predecessor');
  need(hash({predecessor,sourceHash:hash(source),policyHash:prior.policy_hash,targetingHash,
    limits,deferContactEnrichment:true}) === digest,'proposal');
}

// Deferral asks for a prior cycle, not a new buyer. A real duplicate
// observation + independently recorded completion proves a completed cycle.
// Neither a bare rejection nor an uncorroborated ledger entry is enough.
async function witness(db, pinned = null) {
  const {rows} = await db.query(`SELECT a.id,a.organization_key,a.cycle_id,a.evidence,a.provenance,
    b.id AS control_id,b.program_id,b.payload
    FROM anchor_trigger_event_records a JOIN acquisition_outbound_events b
      ON b.tenant_id=a.tenant_id AND b.event_type='max_outbound_control'
      AND b.payload->>'sourceMissionId'=a.mission_id AND b.payload->>'cycleId'=a.cycle_id
    WHERE a.tenant_id='10' AND a.mission_id=$1 AND a.targeting_hash=$2
      AND a.invalidated_at IS NULL AND a.record_kind='duplicate'
      AND a.provenance->>'cycleId'=a.cycle_id AND trim(a.cycle_id)<>''
      AND coalesce(a.provenance->>'researchOnly','false')='false'
      AND jsonb_typeof(a.evidence)='object' AND a.evidence<>'{}'::jsonb
      AND ($3::text IS NULL OR a.id=$3) ORDER BY a.created_at,a.id`,
  [predecessor,targetingHash,pinned?.recordId ?? null]);
  for (const r of rows) {
    const p = r.payload;
    if (!r.organization_key || !r.program_id || p.programId !== r.program_id || p.researchOnly ||
        !Number.isFinite(Date.parse(p.cycleCompletedAt)) ||
        r.id !== ledgerHash(['duplicate',predecessor,r.organization_key,r.cycle_id]) ||
        r.control_id !== ledgerHash(['max_outbound_control',[r.program_id,r.cycle_id]])) continue;
    const proof = {recordId:r.id,controlId:r.control_id,cycleId:r.cycle_id,proofHash:hash(r)};
    if (!pinned || hash(proof) === hash(pinned)) return proof;
  }
  throw error('scout_queue_cycle_evidence');
}

function build(source, proof, at) {
  const base = source.payload;
  const payload = {...base,id:successor,tenantId:'10',clientId:10,
    objective:source.objective,targetSegment:source.target_segment,status:source.status,
    title:'Anchor Cleaning · Scout queue only',createdBy:'operator_authorized_scout_queue',
    predecessorMissionId:predecessor,createdAt:at,updatedAt:at,idempotencyKey:digest,
    outboundEligible:false,scoutQueueOnly:true,
    authorizationEvidence:{kind:'operator_instruction',actor,scope:'scout_queue_only',digest,proof},
    structuredMission:{...base.structuredMission,triggerEventResearchBudget:{
      authorized:true,targetingHash,limits,deferContactEnrichment:true}}};
  const scopeHash = ledgerHash(missionScope(payload));
  const programId = outboundProgramId(policy,scopeHash,actor);
  const mission = {...source,id:successor,payload};
  const budget = resolve(mission,{tenantId:'10'});
  need(budget.ok && budget.targetingHash===targetingHash && budget.deferContactEnrichment &&
    hash(budget.limits)===hash(limits),'targeting');
  return {mission,scopeHash,policy:structuredClone(policy),receipt:{
    actor,retired,predecessor,programId,missionId:successor,targetingHash,digest,proof,at,
    missionHash:hash(mission),policyHash:ledgerHash(policy),scopeHash}};
}

async function prepare(db, retiring) {
  const lock = retiring ? ' FOR UPDATE' : '';
  const prior = (await db.query("SELECT * FROM acquisition_outbound_programs WHERE tenant_id='10' AND id=$1"+lock,[retired])).rows[0];
  const source = (await db.query("SELECT id,objective,target_segment,status,payload FROM acquisition_missions WHERE tenant_id='10' AND client_id=10 AND id=$1"+lock,[predecessor])).rows[0];
  proposal(source,prior);
  return {prior,source};
}

// No caller-supplied parent, witness or boolean can enable the exception.
async function continuity(db,program,source) {
  if (!program.policy?.scoutQueueOnly && !source.payload.scoutQueueOnly &&
      !source.id.startsWith('mission_anchor_scout_queue_')) return false;
  need(program.tenant_id==='10' && program.mode==='shadow' && program.authorized_by===actor &&
    program.source_mission_id===successor && source.id===successor,'lineage');
  need((await db.query("SELECT 1 FROM acquisition_missions WHERE tenant_id='10' AND client_id=10 AND id=$1",[successor])).rowCount===1,'lineage');
  const {prior,source:parent} = await prepare(db,false);
  const audit = (await db.query(`SELECT payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND id=$1 AND event_type=$2 AND program_id=$3`,
  [ledgerHash([event,digest]),event,program.id])).rows[0]?.payload;
  need(prior.mode==='revoked' && audit?.proof?.recordId && Number.isFinite(Date.parse(audit.at)),'receipt');
  const proof = await witness(db,audit.proof);
  const expected = build(parent,proof,audit.at);
  need(hash(audit)===hash(expected.receipt) && program.id===audit.programId &&
    hash(source)===audit.missionHash && ledgerHash(program.policy)===audit.policyHash &&
    program.policy_hash===audit.policyHash && program.scope_hash===audit.scopeHash,'lineage');
  return true;
}

module.exports = {actor,retired,successor,digest,event,prepare,build,witness,continuity};
