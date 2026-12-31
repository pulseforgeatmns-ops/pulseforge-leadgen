'use strict';
// Only attach evidence to the original deferred row after manager confirmation.
// Separate verified queue admission. Neither action grants sending authority.
const {hash,transaction}=require('./scoutBoundedAcquisitionBudget');
const {need}=require('./anchorV3');
const T=require('./anchorDirectoryGrant');
const fresh=require('../utils/freshConfirmation');
const review=require('./scoutQueueReview');
const admission=require('./scoutQueueAdmission');
const B=require('./scoutFacilityBuyerEvidenceCompletion');
const P=require('./scoutQueueRecoveryPolicy');
const {statementHash}=require('./paigeGovernancePolicy');
const {resolveOfficialEnrichmentDomain}=require('../utils/canonicalEmailEligibility');
const purpose='anchor_search_evidence_v1';
const marker=id=>hash([purpose,id]);

function prepare(row,result,captures,now){
  need(row.client_id===10 && result.queueId===row.id && result.rowHash===hash(row) &&
    result.domain===resolveOfficialEnrichmentDomain(row) && result.transfer===T.key &&
    result.reason==='manager_admission_required' && B.shouldAttemptResearch(B.parseCompletionState(row.notes)),
    'anchor_search_changed');
  const statements=result.statements;
  const merged=B.mergeBusinessEvidenceIntoNotes(row.notes,statements);
  const updated={...row,notes:merged.notes};
  need(merged.added>0 && !require('../utils/scoutUnenrichedQueueHygiene').deferPaidVerificationBeforeBouncer(updated) &&
    hash(B.readPendingContactResolution(row.notes)??null)===hash(B.readPendingContactResolution(updated.notes)??null),
    'anchor_search_held');
  const pages=[],texts=[],seen=new Set();
  for(const [i,s] of result.sources.entries()){
    need(!s.failure && s.final && captures[i],'anchor_search_incomplete');
    if(seen.has(s.final))continue;
    seen.add(s.final);
    const selected=merged.evidence.filter(x=>(x.source_url||x.sourceUrl)===s.final);
    if(!selected.length)continue;
    pages.push({sourceSystem:'company_website',sourceUrl:s.final,snapshotSha256:s.digest,capturedAt:s.at,
      sourceRecordId:'capture_'+hash([s.final,s.at,s.digest]),statements:selected.map(x=>statementHash(x.statement))});
    texts.push(captures[i]);
  }
  const spec={key:P.subjectKey(row.id),queueHash:hash(updated),classification:row.vertical,verifiedAt:result.verifiedAt,pages};
  review.validateSpec(updated,spec,now);
  const {evidence}=admission.materialize(updated,{...spec,tenantId:'10'},texts);
  const gate=require('../utils/targetingRationaleGate');
  const {rationale}=gate.facilityBuyerRationaleFromRecord({evidence});
  const decision=require('./acquisitionFacilityBuyerQualification').evaluateFacilityBuyerCandidate({
    candidateId:row.id,name:row.company,location:row.location,vertical:row.vertical,
    targetingAlignment:{facilityBuyer:true},rationale,evidence});
  need(decision.eligible && gate.evaluateTargetingRationale(decision,row).allowed,'anchor_search_qualification');
  return {spec,notes:updated.notes};
}
async function current(db){
  const I=require('./anchorInventoryWorker'),R=require('./anchorRampGrant');
  const {now,revision}=await I.context(db);
  const p=await require("./anchorMissionTransfer").receipt(db),prior=await require('./anchorReleaseTransfer').receipt(db);
  need(prior && require("./anchorMissionTransfer").linked(p,prior,revision),'anchor_search_release');
  await I.current(db,p.inventory);
  const r=await R.latest(db);
  need(r?.id===p.ramp,'anchor_search_ramp');
  R.validate(r,prior.from,now);
  return {now,revision};
}
async function list(pool){
  const {now}=await current(pool);
  const {readDecision,worklist}=require('./anchorCommercialQualification');
  const cohort=require('./anchorThirtyReview');
  const originals=await require('./anchorReleaseTransfer').receipt(pool);
  const subjects=await cohort.cohort(pool);
  const plan=await require('./anchorInventory').inventory(pool);
  function qualification(p){
    if(!Number.isInteger(p.index)||p.index<0||p.index>=30)return null;
    const row=subjects[p.index];
    const state=plan.find(x=>x.id===String(p.queueId))?.state;
    const blocked=!row || row.id!==p.queueId || p.domain!==T.domains[p.index] ||
      cohort.fingerprint(row)!==originals.rows[p.index] || state!=='qualification_evidence_deferred';
    return readDecision(p,row,row&&resolveOfficialEnrichmentDomain(row),now,blocked);
  }
  const {rows}=await pool.query(`SELECT id,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type='anchor_search_result' AND payload->>'transfer'=$1
    ORDER BY created_at,id`,[T.key]);
  const saved=await pool.query("SELECT id FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type='anchor_search_evidence'");
  const ids=new Set(saved.rows.map(r=>r.id));
  const results=rows.map(({id,payload:p})=>({id,domain:p.domain,index:p.index,qualification:qualification(p),
    reason:ids.has(marker(id))?'evidence_attached_pending_admission':p.reason}));
  const contactResearch=worklist(results);
  const transfer=await T.receipt(pool);
  const priorReplay=await require('./anchorRoleReplay').receipt(pool);
  need(transfer.previous===hash(priorReplay),'anchor_replay_history');
  const admissions=(await pool.query("SELECT id,payload FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type='anchor_verified_admitted'")).rows;
  const tasks=await pool.query("SELECT id,payload FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type='anchor_contact_result'");
  const policyHash=require('../packages/acquisition-mission/DailyOutboundPolicy').hash;
  for(const task of contactResearch){
    const versions=[['anchor_contact_v7',priorReplay.previous]];
    if(require('./anchorRoleReplay').targets.includes(task.domain))versions.unshift(['anchor_contact_v8',transfer.previous]);
    if(T.targets.includes(task.domain))versions.unshift(['anchor_contact_v9',policyHash(transfer)]);
    const record=matchingResult(task,tasks.rows,versions);
    if(!record)continue;
    const q=results.find(r=>r.id===task.id).qualification;
    const detail=record.diagnostic;
    q.contact=[record.assessment?.decisions?.map(d=>d.classification.replaceAll('_',' ')+' ('+d.reason+')').join('; '),record.status.replaceAll('_',' '),detail?.stage,detail?.http && 'HTTP '+detail.http,
      detail?.state,detail?.errorCode,detail?.providerStatus && 'provider '+detail.providerStatus].filter(Boolean).join(' · ');
    q.person=record.name||record.assessment?.person?.name;
    q.role=record.title||record.assessment?.person?.title;
    if(record.name && record.title && record.status==='verified_pending_admission' && record.provider==='bouncer' &&
      Date.parse(record.verifiedAt)<=now && now-Date.parse(record.verifiedAt)<=30*86400000){
      const store=new (require('./governedOutboundStore').GovernedOutboundStore)(pool,'10');
      const row=subjects[record.index];
      if(!row || row.id!==record.queueId || T.domains[record.index]!==task.domain ||
        (await pool.query('SELECT 1 FROM prospects WHERE lower(email)=$1 LIMIT 1',[record.email])).rowCount ||
        await store.suppression({candidateId:String(row.id),queueId:String(row.id),domain:task.domain,
          company:row.company,location:row.location,companyId:'',email:record.email})){
        q.contact='held for review';continue;
      }
      if(await store.preContactSuppression({candidateId:String(row.id),queueId:String(row.id),domain:task.domain,
          website:row.website_url,company:row.company,location:row.location,companyId:'',email:record.email},{unenrichedQueue:true})){
        q.contact='held for review';continue;
      }
      const binding=hash([task.id,record,transfer.to,transfer.ramp,cohort.fingerprint(row)]);
      const existing=admissions.filter(a=>a.id===admitKey(task.id)||a.payload.recipient===hash(record.email));
      if(existing.length){
        if(existing.length!==1||!matchesAdmission(existing[0],task.id,binding,record.email)){
          q.contact='admission held';continue;
        }
        q.admitted=true;
        q.contact='verified · admitted';
      }
      q.binding=binding;
      q.published=record.email;
      q.outreach=q.admitted?'Emmett queue · awaiting READY mission':'Emmett review · admission required';
    }
  }
  return {results,contactResearch};
}
async function emmettIntake(pool){
  const t=await require("./anchorMissionTransfer").receipt(pool);
  if(!t || t.to!==process.env.RENDER_GIT_COMMIT)return [];
  const {results}=await list(pool);
  return results.filter(r=>r.qualification?.published && r.qualification?.business==='qualified')
    .map(r=>({source:r.id,domain:r.domain,person:r.qualification.person,role:r.qualification.role,
      email:r.qualification.published,status:r.qualification.admitted?'admitted':'pending_admission'}));
}
function matchingResult(task,rows,versions){
  for(const [version,approval] of versions){
    const row=rows.find(x=>x.id===hash([version,'10',task.domain,'result']));
    if(!row)continue;
    const r=row.payload;
    return r?.source===task.id && r.domain===task.domain && r.approval===approval?r:null;
  }
  return null;
}
const admitPurpose='anchor_verified_admit_v1';
const admitKey=id=>hash([admitPurpose,'10',id]);
function matchesAdmission(row,id,binding,email){
  const {planHash,...p}=row.payload;
  return row.id===admitKey(id)&&p.source===id&&p.binding===binding&&p.recipient===hash(email)&&
    p.purpose===admitPurpose&&p.actor==='33'&&p.tenant==='10'&&hash(p)===planHash;
}
async function admit(pool,actor,request){
  const {id,planHash}=request||{};
  need(actor?.id==='33'&&actor.role==='manager'&&actor.sessionId&&typeof id==='string'&&
    /^[a-f0-9]{64}$/.test(id)&&Object.keys(request).every(k=>['id','planHash'].includes(k)),'anchor_admission_actor');
  return transaction(pool,async db=>{
    if(planHash){
      await db.query("SELECT pg_advisory_xact_lock(hashtext('anchor_emmett_v3_30d'))");
      await db.query("SELECT pg_advisory_xact_lock(hashtext('anchor_inventory_monid_v1'))");
    }else await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await admission.operator(db,actor.id,actor.role);
    const {results}=await list(db);
    const r=results.find(x=>x.id===id),q=r?.qualification;
    need(q?.business==='qualified'&&q.binding&&q.published&&!q.admitted&&q.person&&q.role&&
      results.filter(x=>x.qualification?.published===q.published).length===1,'anchor_admission_held');
    const plan={purpose:admitPurpose,tenant:'10',actor:actor.id,source:id,binding:q.binding,recipient:hash(q.published)};
    const digest=hash(plan);
    if(!planHash)return {planHash:digest,domain:r.domain,person:q.person,role:q.role,email:q.published};
    need(planHash===digest&&await fresh.consume(db,{sessionId:actor.sessionId,userId:actor.id,purpose:admitPurpose,planHash}),
      'anchor_admission_confirmation');
    const saved=await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
      VALUES($1,'10','anchor_verified_admitted',$2) ON CONFLICT DO NOTHING`,[admitKey(id),{...plan,planHash}]);
    need(saved.rowCount===1,'anchor_admission_duplicate');
    return {planHash,admitted:true};
  });
}
async function attach(pool,actor,{id,planHash}){
  need(actor?.id==='33' && actor.role==='manager' && actor.sessionId && /^[a-f0-9]{64}$/.test(id),'anchor_search_actor');
  await current(pool);
  const result=(await pool.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type='anchor_search_result' AND id=$1",[id])).rows[0]?.payload;
  need(result?.transfer===T.key && result.reason==='manager_admission_required' &&
    result.sources.length>0 && result.sources.length<=4,'anchor_search_result');
  const captures=[];
  for(const s of result.sources){
    await current(pool);
    captures.push(await review.replayPage({sourceUrl:s.final,snapshotSha256:s.digest},result.domain));
  }
  return transaction(pool,async db=>{
    if(!planHash)await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    else await db.query("SELECT pg_advisory_xact_lock(hashtext('anchor_inventory_monid_v1'))");
    const {now,revision}=await current(db);
    const row=(await db.query('SELECT * FROM scout_unenriched WHERE client_id=10 AND id=$1'+(planHash?' FOR UPDATE':''),[result.queueId])).rows[0];
    need(row && (await require('./anchorInventory').inventory(db)).some(x=>x.id===String(row.id) &&
      x.state==='qualification_evidence_deferred') && !await require('./acquisitionCandidateDecision').latestDecision(db,
      {tenantId:'10',candidateId:row.id}),'anchor_search_held');
    const {spec,notes}=prepare(row,result,captures,new Date(now));
    const plan={purpose,id,revision,actor:actor.id,tenant:'10',before:hash(row),spec,queueId:row.id};
    const digest=hash(plan);
    if(!planHash)return {planHash:digest,company:row.company,location:row.location,statements:result.statements};
    need(planHash===digest && await fresh.consume(db,{sessionId:actor.sessionId,userId:actor.id,purpose,planHash}),
      'anchor_search_confirmation');
    const saved=await db.query('UPDATE scout_unenriched SET notes=$1 WHERE client_id=10 AND id=$2 RETURNING *',[notes,row.id]);
    need(saved.rowCount===1 && hash(saved.rows[0])===spec.queueHash,'anchor_search_changed');
    await db.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES($1,'10','anchor_search_evidence',$2)",
      [marker(id),{...plan,planHash}]);
    return {planHash,review:spec,admitted:false};
  });
}
module.exports={list,admit,matchingResult,matchesAdmission,attach,prepare,emmettIntake};
