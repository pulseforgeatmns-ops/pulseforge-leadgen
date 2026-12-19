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

function build(source, proof, at, next=null) {
  const revision=next?.digest || digest;
  const missionId='mission_anchor_scout_queue_' + revision.slice(0,20);
  const programPolicy=next ? {...policy,sourceMissionId:missionId,proposal:revision,scoutWindow:next.window} : policy;
  const base = source.payload;
  const payload = {...base,id:missionId,tenantId:'10',clientId:10,
    objective:source.objective,targetSegment:source.target_segment,status:source.status,
    title:'Anchor Cleaning · Scout queue only',createdBy:'operator_authorized_scout_queue',
    predecessorMissionId:source.id,createdAt:at,updatedAt:at,idempotencyKey:revision,
    outboundEligible:false,scoutQueueOnly:true,
    authorizationEvidence:{kind:'operator_instruction',actor,scope:'scout_queue_only',digest:revision,proof},
    structuredMission:{...base.structuredMission,triggerEventResearchBudget:{
      authorized:true,targetingHash,limits,deferContactEnrichment:true}}};
  const scopeHash = ledgerHash(missionScope(payload));
  const programId = outboundProgramId(programPolicy,scopeHash,actor);
  const mission = {...source,id:missionId,payload};
  const budget = resolve(mission,{tenantId:'10'});
  need(budget.ok && budget.targetingHash===targetingHash && budget.deferContactEnrichment &&
    hash(budget.limits)===hash(limits),'targeting');
  return {mission,scopeHash,policy:structuredClone(programPolicy),receipt:{
    actor,retired:next?.retired || retired,predecessor:source.id,programId,missionId,targetingHash,digest:revision,proof,at,
    missionHash:hash(mission),policyHash:ledgerHash(programPolicy),scopeHash}};
}

async function prepare(db, retiring) {
  const lock = retiring ? ' FOR UPDATE' : '';
  const prior = (await db.query("SELECT * FROM acquisition_outbound_programs WHERE tenant_id='10' AND id=$1"+lock,[retired])).rows[0];
  const source = (await db.query("SELECT id,objective,target_segment,status,payload FROM acquisition_missions WHERE tenant_id='10' AND client_id=10 AND id=$1"+lock,[predecessor])).rows[0];
  proposal(source,prior);
  return {prior,source};
}

// No caller-supplied parent, witness or boolean can enable the exception.
async function continuity(db,program,source,visited=new Set(),closedAuthority=null) {
  const current=visited.size===0;
  need(!visited.has(program.id),'lineage');
  visited.add(program.id);
  if (!program.policy?.scoutQueueOnly && !source.payload.scoutQueueOnly &&
      !source.id.startsWith('mission_anchor_scout_queue_')) {
    need(current && !(await db.query("SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type=$1 LIMIT 1",[event])).rowCount,'lineage');
    return false;
  }
  const window=program.policy.scoutWindow;
  const revision=program.policy.proposal;
  const expectedMode=closedAuthority ? 'paused' : (current ? 'shadow' : 'revoked');
  if(closedAuthority) need(current && !window && program.mode==='paused' &&
    (await require('./scoutQueueWindow').closeProof(db,program,closedAuthority)).abbreviated,'closure');
  need(program.tenant_id==='10' && program.mode===expectedMode &&
    program.authorized_by===actor && program.source_mission_id===source.id &&
    source.id==='mission_anchor_scout_queue_'+revision?.slice(0,20),'lineage');
  need((await db.query("SELECT 1 FROM acquisition_missions WHERE tenant_id='10' AND client_id=10 AND id=$1",[source.id])).rowCount===1,'lineage');
  const audit = (await db.query(`SELECT payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND id=$1 AND event_type=$2 AND program_id=$3`,
  [ledgerHash([event,revision]),event,program.id])).rows[0]?.payload;
  need(audit?.proof && Number.isFinite(Date.parse(audit.at)),'receipt');
  let expected;
  if (window) {
    const W=require('./scoutQueueWindow');
    const previous=(await db.query("SELECT * FROM acquisition_outbound_programs WHERE tenant_id='10' AND id=$1",[audit.retired])).rows[0];
    const parent=(await db.query("SELECT id,objective,target_segment,status,payload FROM acquisition_missions WHERE tenant_id='10' AND client_id=10 AND id=$1",[audit.predecessor])).rows[0];
    need(previous && parent && await continuity(db,previous,parent,visited),'lineage');
    const prior=await W.closeProof(db,previous,window.history.at(-1)?.authority);
    const history=[...(previous.policy.scoutWindow?.history || []),{programId:previous.id,...prior}];
    const calendar=await W.schedule(db,window.start);
    need(hash(history)===hash(window.history) && hash({...window,...calendar})===hash(window) &&
      Date.parse(prior.closedAt || prior.expiresAt)<=Date.parse(audit.at) && Date.parse(audit.at)<Date.parse(calendar.opensAt),'prior_receipt');
    const description=W.describe(previous,parent,window);
    expected=build(parent,description.proof,audit.at,{...description,window,retired:previous.id});
    if (current) {
      // No historical debit or claim can disappear behind an unrecognized authority.
      const programs=history.map(x=>x.programId), authorities=history.map(x=>x.authority);
      const unknown=await db.query(`SELECT 1 FROM acquisition_outbound_events
        WHERE tenant_id='10' AND event_type=ANY($1::text[]) AND program_id IS DISTINCT FROM $2
          AND (program_id IS NULL OR NOT (program_id=ANY($3::text[])))
        UNION ALL SELECT 1 FROM api_usage_events WHERE tenant_id=10 AND usage->>'budgetScope'=$4
          AND (usage->>'authority' IS NULL OR NOT (usage->>'authority'=ANY($5::text[])))
          AND (mission_id IS DISTINCT FROM $6 OR usage->>'authority' IS NULL) LIMIT 1`,
      [W.receiptTypes,program.id,programs,W.budgetScope,authorities,source.id]);
      need(!unknown.rowCount,'authority_changed');
    }
  } else {
    const {prior,source:parent}=await prepare(db,false);
    need(prior.mode==='revoked' && audit.proof.recordId && revision===digest,'receipt');
    expected=build(parent,await witness(db,audit.proof),audit.at);
  }
  need(hash(audit)===hash(expected.receipt) && program.id===audit.programId &&
    hash(source)===audit.missionHash && ledgerHash(program.policy)===audit.policyHash &&
    program.policy_hash===audit.policyHash && program.scope_hash===audit.scopeHash,'lineage');
  return true;
}

module.exports = {actor,retired,successor,digest,event,prepare,build,witness,continuity};
