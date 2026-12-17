'use strict';

// Manual CLI only. No route, timer, discovery, verifier or direct provider transport.
const amo = require('../packages/acquisition-mission');
const { hash, fail, policy, missionScope, windowReason, clock } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { unwrapSpecialistPayload } = require('../packages/acquisition-mission/ContributionSupersession');
const { hasPendingExecutionApproval } = require('../packages/acquisition-mission/PendingOperatorDecision');
const { findValidExecutionApproval } = require('../packages/acquisition-mission/ExecutionApproval');
const { GovernedOutboundStore } = require('./governedOutboundStore');
const { applyAnchorGovernedPaigeComposition, requireGovernedPaigeComposition } = require('./anchorGovernedPaigePipeline');
const { contentDigest, validateExact } = require('./paigeExactCopy');
const { assertGovernedEnvelopeOperator } = require('./governedEnvelopeOperatorAuth');
const { authorizeObjectiveAdmission } = require('./maxReliability/objectiveAdmissionAuthorization');
const { latestDecision, recordHash } = require('./acquisitionCandidateDecision');
const { canonicalQualificationForCandidate } = require('./acquisitionFacilityBuyerQualification');
const { evaluateEmailVerificationFreshness } = require('../utils/emailVerificationFreshness');
const recovery = require('./anchorEmailRecoveryIntegration');
const { messageLifecycle } = require('./emmettOutboundSnapshot');
const tenantId = '10';
// Commitment to the one reviewed request including recipient, sender, original
// decision, existing verifier receipt, complete wire copy and UTC window.
// The request itself is operator input, never a production fixture or a default.
const approved = 'b365b6af54d84f9ff0e4f5c3a2bd644dc73a632013e90263fd5cb39e90b131b2';
const claimId = hash(['emmett_exact_attempt', tenantId, approved]);

function need(ok, reason) {
  if (!ok) fail('emmett_exact_' + reason);
}
function controls() {
  const e = process.env;
  need(e.RENDER_SERVICE_ID === 'srv-dbtgtp3bc2fs73f5ukr0' && /^[a-f0-9]{40}$/.test(e.RENDER_GIT_COMMIT)
    && e.MAX_DURABLE_TASKS === 'true' && e.PF_DB_RUNTIME_ROLE === 'pulseforge_runtime' && e.PF_DISABLE_BACKGROUND_WORKERS === '1'
    && e.ANCHOR_RESEARCH_PROVIDERS_PAUSED === 'true' && e.ANCHOR_GOVERNED_OUTBOUND_ENABLED === 'false'
    && !Object.hasOwn(e,'SCOUT_P0_QUEUE_AUTHORITY') && !Object.hasOwn(e,'EMMETT_CONTACT_VERIFICATION_AUTHORITY')
    && ['EMMETT_AUTOSEND_ENABLED','SCOUT_P0_QUEUE_ENABLED','ANCHOR_GOVERNED_PREPARATION_ENABLED',
      'ANCHOR_EMAIL_RECOVERY_MAINTENANCE','ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED',
      'ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED','GOVERNED_OUTBOUND_EXECUTION_CLOCK_ENABLED']
      .every(k => !Object.hasOwn(e,k) || e[k] === 'false'), 'controls');
}
function windowCheck(p, now, dispatch) {
  const reason = windowReason(p, now, true);
  need(!reason || (!dispatch && reason === 'not_started'), reason);
}
function checkRequest(request) {
  need(request?.tenantId === tenantId && hash(request) === approved, 'approval');
  validateExact(request.copy, {});
  return JSON.parse(JSON.stringify(request));
}

async function containment(db) {
  const {rows:[r]} = await db.query(`WITH held AS (
    SELECT execution_identity,attempted_at FROM acquisition_mission_outbound_executions a
    WHERE status='attempted' AND NOT EXISTS (
      SELECT 1 FROM acquisition_mission_outbound_executions f WHERE f.execution_identity=a.execution_identity
        AND f.status IN ('sent','failed')))
   SELECT current_database()='pulseforge_production' AND current_user='pulseforge_runtime'
      AND session_user=current_user AS runtime, clock_timestamp() AS instant, count(*)::int n,
      count(DISTINCT execution_identity) FILTER(WHERE attempted_at<'2026-11-28T00:00:00Z')::int original,
      EXISTS(SELECT 1 FROM tenant_outreach_messages WHERE tenant_id::text='13' AND id='tom_9c1d4737b41a4f2cd5d63860'
       AND direction='OUTBOUND' AND status='failed' AND failure_code='ESOCKET' AND provider_message_id IS NULL
       AND sent_at IS NULL AND coalesce(metadata->>'providerAccepted','false')='false') mailbox FROM held`);
  const isolation = await recovery.uncertaintyState(db,tenantId);
  need(r.runtime && r.n===20 && r.original===20 && r.mailbox &&
    isolation?.recovery_mode==='retired' && isolation.blocking_uncertain===0,'containment');
  return r.instant;
}

async function validateContact(store, scope, request, ignoreMission = '') {
  const db = store.pool;
  const { rows } = await db.query(`SELECT p.*,co.name company_name,co.domain company_domain
    FROM prospects p JOIN companies co ON co.id=p.company_id AND co.client_id=p.client_id
    JOIN clients t ON t.id=p.client_id AND t.active AND t.autosend_enabled=false
    WHERE p.client_id=10 AND lower(trim(p.email))=$1`,[request.email]);
  const x = rows[0];
  need(rows.length===1 && String(x.id)===scope.prospectId && String(x.company_id)===scope.companyId &&
    x.first_name===request.firstName && x.last_name===request.lastName && x.company_name===request.company &&
    x.do_not_contact===false && !x.assigned_ao_id && !x.closer_id && !x.last_reply_at && !x.last_contacted_at &&
    !x.ao_outreach_review_required && !x.is_synthetic, 'identity_or_ownership');
  const d = await latestDecision(db,scope);
  need(d?.record_hash===request.decisionHash && recordHash(d.record)===d.record_hash &&
    d.prospect_id===scope.prospectId && d.company_id===scope.companyId && d.disposition==='pursue','decision');
  const qualification = await canonicalQualificationForCandidate(db,{...scope,crm:x});
  need(qualification.ok && qualification.decision.id===d.id,'qualification');
  const fresh = evaluateEmailVerificationFreshness(x);
  need(fresh.eligible && fresh.maxAgeDays===30 && fresh.provider==='bouncer','verification');
  const proof = await store.one(`SELECT u.id FROM api_usage_events u
    JOIN acquisition_outbound_events a ON a.tenant_id='10' AND a.event_type='emmett_verification_claim'
      AND a.payload->>'reservationId'=u.id::text
    JOIN acquisition_outbound_events o ON o.tenant_id='10' AND o.event_type='emmett_verification_outcome'
      AND o.payload->>'reservationId'=u.id::text
    WHERE u.id=$1 AND u.tenant_id=10 AND u.provider='bouncer' AND u.status='ok'
      AND u.usage->>'budgetScope'='emmett_p0_contact_verification_v1' AND u.usage->>'creditsReserved'='1'
      AND a.payload->'approval'->>'binding'=u.usage->>'targetingHash'
      AND a.payload->'approval'->>'operatorId'=$2 AND o.payload->>'status'='verified'`,
    [request.reservationId,String(request.operatorId)]);
  need(proof && fresh.verifiedAt===scope.verifiedAt && x.verifier_response?.email?.trim().toLowerCase()===request.email,'verification_receipt');
  const hold = await store.suppression({...scope,domain:x.company_domain},ignoreMission);
  if (hold) fail(hold);
  const prior = await store.one(`SELECT 1 FROM acquisition_mission_outbound_executions WHERE tenant_id='10'
    AND (prospect_id IN ($1,$2) OR lower(payload->>'email')=$3) AND status IN ('attempted','sent','failed') LIMIT 1`,
  [scope.prospectId,scope.candidateId,request.email]);
  need(!prior,'prior_contact');
  return x;
}

function assertSnapshot(scope, entry, revision) {
  need(entry && entry.candidateId===scope.candidateId && entry.email===scope.email &&
    entry.prospectId===scope.prospectId && entry.companyId===scope.companyId &&
    entry.sender?.senderEmail===scope.senderEmail && entry.sender?.senderName===scope.senderName &&
    entry.revision===revision && entry.message?.qualificationRecordHash===scope.decisionHash &&
    entry.message.qualificationDisposition==='pursue' && entry.message.candidateId===scope.candidateId &&
    contentDigest(entry.message)===scope.contentDigest,'snapshot');
}

async function reviewedVariants(snapshot, program, scope, copy, crm, db) {
  const {mission,contributions}=snapshot;
  const paige = amo.findPaigeVariants(contributions,mission);
  const prior = paige && unwrapSpecialistPayload(paige);
  need(mission.id===scope.missionId && requireGovernedPaigeComposition(mission,program)
    && prior?.variants?.length===1 && prior.variants[0].candidateId===scope.candidateId,'prior_variant');
  const {candidateId,companyId,placeId,bindingScope,label}=prior.variants[0];
  const variant = {candidateId,companyId,placeId,bindingScope,label,companyName:scope.company,
    variantId:'exact_'+hash(scope).slice(0,24),cta:'Request a competitive quote'};
  const result = await applyAnchorGovernedPaigeComposition({mission,program,crmByProspectId:{[candidateId]:crm}},
    {variants:[variant],subjects:[copy.subject],messaging:copy.body,cta:variant.cta},
    {pool:db,exact:{scope,copy}});
  need(!result.blocked && result.payload.variants.length===1 &&
    contentDigest(result.payload.variants[0])===scope.contentDigest &&
    result.payload.variants[0].governedPaige?.approval===hash(scope),'paige');
  return result.payload;
}

// Recover the predecessor through the approved decision. A cancelled envelope
// is evidence of the prior revision only. It is never changed or reopened.
async function review(store, adapters, request, old, at) {
  need(old?.mode==='shadow' && old.tenant_id===tenantId && old.policy_hash===hash(old.policy)
    && windowReason(old.policy,at,false)==='authorization_expired'
    && old.policy.senderEmail===request.senderEmail && String(old.authorized_by)===String(request.operatorId),'predecessor');
  const {rows}=await store.pool.query(`SELECT i.candidate_id AS k, i.prospect_id pid,i.company_id cid,
      e.mission_id mid,e.revision rev,p.verified_at
    FROM acquisition_outbound_items i JOIN acquisition_outbound_envelopes e ON e.id=i.envelope_id AND e.tenant_id=i.tenant_id
    JOIN acquisition_candidate_decisions d ON d.tenant_id=i.tenant_id AND d.candidate_id=i.candidate_id
      AND d.prospect_id=i.prospect_id AND d.company_id=i.company_id
    JOIN prospects p ON p.client_id=10 AND p.id::text=i.prospect_id AND p.company_id::text=i.company_id
    WHERE i.tenant_id='10' AND e.program_id=$1 AND d.record_hash=$2 AND i.status='suppressed'
      AND e.status='cancelled' AND i.attempted_at IS NULL AND i.provider_message_id IS NULL AND lower(trim(i.email))=$3`,
  [old.id,request.decisionHash,request.email]);
  need(rows.length===1,'predecessor_item');
  const {k,pid,cid,mid,rev,verified_at}=rows[0];
  const scope={tenantId,operatorId:request.operatorId,release:process.env.RENDER_GIT_COMMIT,
    missionId:mid,priorRevision:rev,predecessor:old.id,policyHash:old.policy_hash,
    candidateId:k,prospectId:pid,companyId:cid,company:request.company,email:request.email,
    senderEmail:request.senderEmail,senderName:request.senderName,decisionHash:request.decisionHash,
    verifiedAt:verified_at.toISOString(),contentDigest:contentDigest(request.copy),approval:approved};
  const snapshot=await adapters.loadMission(mid,{preinitializedSchema:true});
  need(snapshot?.mission?.stage==='ready' && !snapshot.mission.planCancelled &&
    hash(missionScope(snapshot.mission))===old.scope_hash && hasPendingExecutionApproval(snapshot) &&
    !findValidExecutionApproval(snapshot.contributions,mid),'mission');
  const source=await adapters.loadMission(old.source_mission_id,{preinitializedSchema:true});
  need(source?.mission?.structuredMission?.immutable && !source.mission.planCancelled &&
    !/cancel/i.test(source.mission.status || '') && hash(missionScope(source.mission))===old.scope_hash,'source');
  const crm=await validateContact(store,scope,request);
  const prepared=await adapters.prepared(snapshot,old,{preinitializedSchema:true});
  need(prepared.candidates.length===1 && prepared.candidates[0].candidateId===k &&
    prepared.sender.senderEmail===scope.senderEmail && prepared.sender.senderName===scope.senderName,'mission_binding');
  const fresh=prepared.revision===rev;
  if (fresh) await reviewedVariants(snapshot,old,scope,request.copy,crm,store.pool);
  else assertRevision(snapshot,scope);
  const p=policy({tenantId,sourceMissionId:old.source_mission_id,senderEmail:scope.senderEmail,
    inboxIntegrationId:old.policy.inboxIntegrationId,aoOwnerIds:old.policy.aoOwnerIds,
    startsAt:request.startsAt,expiresAt:request.expiresAt,spacingMinutes:old.policy.spacingMinutes,
    dailyCap:1,totalCap:1},at);
  p.enrichmentLimit=0;
  p.preparationAttemptsPerDay=0;
  p.exactCanary={approval:approved,binding:hash(scope),day:clock(new Date(request.startsAt)).day};
  windowCheck(p,at,false);
  const reviewHash=hash({scope,policy:p,scopeHash:old.scope_hash});
  return {scope,crm,snapshot,p,reviewHash,fresh};
}

function assertRevision(snapshot,scope) {
  const {mission,contributions}=snapshot;
  const paige=unwrapSpecialistPayload(amo.findPaigeVariants(contributions,mission));
  const capacity=unwrapSpecialistPayload(amo.findEmmettCapacity(contributions,mission));
  const v=paige.variants[0],i=capacity.queue.items[0];
  need(mission.id===scope.missionId && String(mission.tenantId)===tenantId && !mission.planCancelled &&
    paige.variants.length===1 && v.governedPaige?.approval===hash(scope) &&
    v.candidateId===scope.candidateId && contentDigest(v)===scope.contentDigest &&
    capacity.queue.items.length===1 && i.paige?.candidateId===scope.candidateId &&
    String(i.email).toLowerCase()===scope.email && contentDigest(i.paige)===scope.contentDigest,'revision');
  const revision=amo.computePreparedArtifactRevision(mission.id,contributions);
  need(revision && revision!==scope.priorRevision,'unchanged');
  return revision;
}

async function transaction(pool,fn) {
  const db=await pool.connect();
  try {
    await db.query('BEGIN');
    await db.query("SET LOCAL lock_timeout='3s'; SET LOCAL statement_timeout='15s'");
    const result=await fn(db);
    await db.query('COMMIT');
    return result;
  } catch(error) { await db.query('ROLLBACK').catch(()=>{}); throw error; }
  finally { db.release(); }
}

async function operator(db,id) {
  const {rows:[user]}=await db.query('SELECT role FROM users WHERE id=$1 AND active AND client_id=10 FOR SHARE',[id]);
  const actor={id,authorizedTenantId:tenantId,role:user?.role};
  await assertGovernedEnvelopeOperator(db,new GovernedOutboundStore(db,tenantId),actor);
  need((await authorizeObjectiveAdmission(db,actor,tenantId)).authorized,'operator');
}

// Supersede only the reviewed, expired and empty shadow slot. Keep its history.
// The replacement cannot participate in ordinary ticks or refills.
async function stageProgram(db,old,r) {
  const store=new GovernedOutboundStore(db,tenantId);
  await operator(db,r.scope.operatorId);
  const changed=await db.query(`UPDATE acquisition_outbound_programs p SET mode='revoked'
    WHERE p.id=$1 AND p.tenant_id='10' AND p.mode='shadow' AND p.policy_hash=$2 AND p.scope_hash=$3
      AND p.policy=$4::jsonb AND (p.policy->>'expiresAt')::timestamptz <= clock_timestamp()
      AND NOT EXISTS(SELECT 1 FROM acquisition_outbound_items i JOIN acquisition_outbound_envelopes e
       ON e.id=i.envelope_id WHERE e.program_id=p.id AND i.status='pending') RETURNING id`,
  [old.id,old.policy_hash,old.scope_hash,old.policy]);
  need(changed.rowCount===1,'program_changed');
  const actor=String(r.scope.operatorId);
  const program=await store.createProgram(r.p,old.scope_hash,actor);
  need(program.mode==='shadow' && program.policy_hash===hash(r.p),'shadow');
  await store.event('program_mode_changed',[old.id,approved],{programId:old.id,mode:'revoked',actor,reason:'expired_exact_successor'});
  await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
    VALUES($1,'10',$2,'emmett_exact_approved',$3)`,
  [hash([approved,'approval']),program.id,{scope:r.scope,reviewHash:r.reviewHash,revision:r.revision}]);
  return program;
}

function checkProgram(program,r) {
  need(program?.tenant_id===tenantId && program.mode==='shadow' && program.policy_hash===hash(program.policy)
    && program.policy.exactCanary?.binding===hash(r.scope) && program.policy.exactCanary.approval===approved &&
    r.scope.approval===approved && r.scope.release===process.env.RENDER_GIT_COMMIT &&
    hash({scope:r.scope,policy:program.policy,scopeHash:program.scope_hash})===r.reviewHash,'policy');
}
function assertEnvelope(envelope,items,program,r) {
  need(envelope?.tenant_id===tenantId && envelope.program_id===program.id &&
    envelope.mission_id===r.scope.missionId && envelope.revision===r.revision &&
    envelope.manifest.length===1 && hash(envelope.manifest)===envelope.manifest_hash &&
    items.length===1 && items[0].status==='pending' && !items[0].attempted_at && !items[0].provider_message_id &&
    items[0].candidate_id===r.scope.candidateId && items[0].prospect_id===r.scope.prospectId &&
    items[0].company_id===r.scope.companyId && items[0].email===r.scope.email &&
    hash(items[0].snapshot)===hash(envelope.manifest[0]),'envelope');
  assertSnapshot(r.scope,items[0].snapshot,r.revision);
}

function assertApproval(snapshot, envelope, program, r) {
  const a = findValidExecutionApproval(snapshot.contributions, r.scope.missionId);
  const expected = {id:envelope.id, programId:program.id, policyHash:program.policy_hash,
    manifestHash:envelope.manifest_hash, localDay:program.policy.exactCanary.day,
    candidateIds:[r.scope.candidateId]};
  need(a?.id===envelope.approval_id && a.payload.approved===true &&
    String(a.payload.approvedBy)===String(r.scope.operatorId) &&
    a.payload.preparedArtifactRevision===r.revision &&
    hash(a.payload.dailyEnvelope)===hash(expected),'approval_drift');
}

async function consume(db,program,envelope,item,binding) {
  const result=await db.query(`UPDATE acquisition_outbound_programs p SET mode='active'
    FROM acquisition_outbound_envelopes e,acquisition_outbound_items i
    WHERE p.id=$1 AND p.tenant_id='10' AND p.mode='shadow' AND p.policy_hash=$2 AND p.policy=$3::jsonb
    AND e.id=$4 AND e.program_id=p.id AND e.tenant_id=p.tenant_id AND e.status='authorized'
    AND e.manifest_hash=$5 AND e.approval_id=$6 AND i.id=$7 AND i.envelope_id=e.id AND i.tenant_id=p.tenant_id
    AND i.status='pending' AND i.attempted_at IS NULL AND i.snapshot=$8::jsonb
    AND clock_timestamp()>=(p.policy->>'startsAt')::timestamptz
    AND clock_timestamp()<(p.policy->>'expiresAt')::timestamptz RETURNING p.*`,
  [program.id,program.policy_hash,program.policy,envelope.id,envelope.manifest_hash,envelope.approval_id,item.id,item.snapshot]);
  need(result.rowCount===1,'not_available');
  await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,envelope_id,item_id,event_type,payload)
    VALUES($1,'10',$2,$3,$4,'emmett_exact_consumed',$5)`,
  [claimId,program.id,envelope.id,item.id,{binding,revision:envelope.revision,retryAllowed:false}]);
  return result.rows[0];
}

async function receipt(store) {
  const grant=await store.one("SELECT program_id,payload FROM acquisition_outbound_events WHERE id=$1 AND tenant_id='10' AND event_type='emmett_exact_approved'",[hash([approved,'approval'])]);
  if (!grant) return {status:'unstaged'};
  const {scope,revision}=grant.payload;
  const row=await store.one(`SELECT p.mode,p.policy->>'expiresAt' AS expires,e.id AS envelope,e.approval_id,
      i.id AS item,i.status,i.provider_message_id,i.attempted_at,clock_timestamp() AS observed,
      EXISTS(SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$2) AS consumed
    FROM acquisition_outbound_programs p LEFT JOIN acquisition_outbound_envelopes e ON e.program_id=p.id
    LEFT JOIN acquisition_outbound_items i ON i.envelope_id=e.id WHERE p.id=$1 AND p.tenant_id='10'`,[grant.program_id,claimId]);
  need(row,'receipt');
  const {rows}=await store.pool.query(`SELECT id,execution_identity,status,provider_message_id,attempted_at,
      execution_approval_contribution_id,provider,lower(payload->>'email') AS email FROM acquisition_mission_outbound_executions
    WHERE tenant_id='10' AND mission_id=$1 AND prepared_artifact_revision=$2 AND prospect_id=$3
    ORDER BY created_at`,[scope.missionId,revision,scope.candidateId]);
  const accepted=rows.filter(x=>x.status==='sent');
  const id=row.provider_message_id;
  const correlated=!!id && row.status==='sent' && accepted.length===1 && accepted[0].provider_message_id===id
    && accepted[0].email===scope.email && accepted[0].provider==='brevo'
    && accepted[0].execution_approval_contribution_id===row.approval_id
    && new Set(rows.map(x=>x.execution_identity)).size===1;
  const events=correlated ? await messageLifecycle(store.pool,10,scope.email,id) : null;
  return { observed:row.observed, status:row.status, approvalId:row.approval_id, revision, contentDigest:scope.contentDigest,
    authority:row.consumed?'consumed':+row.observed>=Date.parse(row.expires)?'expired':row.mode,
    retryAllowed:false,executionId:correlated?accepted[0].id:null,executionIdentity:rows[0]?.execution_identity,
    brevoMessageId:id,accepted:correlated,canonicalSends:accepted.length,
    attempts:new Set(rows.filter(x=>x.attempted_at).map(x=>x.execution_identity)).size,
    expiresAt:row.expires,programMode:row.mode,
    delivery:!correlated?'unconfirmed':events.delivered?'delivered':events.bounces?'adverse_event':'pending',events };
}

// The request hash is a scope restriction, not an operator credential. This
// command is only available to a trusted operator in the production Shell.
async function run(deps,mode,input,confirm) {
  const {store,adapters,prepare,bindApproval,dispatch,validateProgram}=deps;
  const db=store.pool;
  need(store.tenantId===tenantId,'tenant');
  if (mode==='receipt') return receipt(store);
  const request=checkRequest(input);
  controls();
  need(['plan','prepare','execute'].includes(mode),'mode');
  return store.lock(async()=>{
    const at=await containment(db);
    const current=await store.program();
    const existing=await store.one("SELECT program_id,payload FROM acquisition_outbound_events WHERE id=$1 AND tenant_id='10' AND event_type='emmett_exact_approved'",[hash([approved,'approval'])]);
    need(!await store.one('SELECT 1 FROM acquisition_outbound_events WHERE id=$1',[claimId]),'consumed');
    if(mode==='execute') need(existing,'unstaged');
    await transaction(db,c=>operator(c,request.operatorId));
    let program=current,r=existing?.payload;
    if (!existing) {
      const reviewed=await review(store,adapters,request,current,at);
      const {scope,p,reviewHash,snapshot,crm}=reviewed;
      const day=p.exactCanary.day;
      need(!await store.envelope(day,null,{activeOnly:true}),'day_occupied');
      const busy=await store.one(`SELECT 1 FROM acquisition_outbound_items i JOIN acquisition_outbound_envelopes e
        ON i.envelope_id=e.id WHERE e.program_id=$1 AND i.status='pending' LIMIT 1`,[current.id]);
      need(!busy,'pending_items');
      if(mode==='plan') return {reviewHash,contentDigest:scope.contentDigest,priorRevision:scope.priorRevision,
        tenantId,startsAt:p.startsAt,expiresAt:p.expiresAt,maxSends:1,retries:0,applied:false};
      need(mode==='prepare' && confirm===reviewHash,'review');
      await recovery.assertLegacyPreparation(db,{tenantId,program:current,operation:'reuse_existing_artifacts'});
      if(reviewed.fresh) {
        await adapters.reviseExact(snapshot,current,scope,async (mission,opts)=>{
          const s={mission,contributions:opts.contributions};
          need(amo.computePreparedArtifactRevision(mission.id,s.contributions)===scope.priorRevision,'prior_changed');
          return reviewedVariants(s,current,scope,request.copy,crm,db);
        },{p,reviewHash});
      }
      const revised=await adapters.loadMission(scope.missionId,{preinitializedSchema:true});
      const revision=assertRevision(revised,scope);
      const prepared=await adapters.prepared(revised,current,{preinitializedSchema:true});
      need(prepared.capacity>=1 && prepared.revision===revision && prepared.candidates.length===1,'capacity');
      r={scope,reviewHash,revision};
      program=await transaction(db,c=>stageProgram(c,current,{...r,p}));
    } else {
      need(existing.program_id===current?.id,'program');
      if(mode==='prepare') need(confirm===r.reviewHash,'review');
    }
    checkProgram(program,r);
    const {scope,revision}=r;
    const p=program.policy,day=p.exactCanary.day;
    windowCheck(p,at,mode==='execute');
    const snapshot=await adapters.loadMission(scope.missionId,{preinitializedSchema:true});
    need(assertRevision(snapshot,scope)===revision && hash(missionScope(snapshot.mission))===program.scope_hash,'revision_drift');
    const crm=await validateContact(store,scope,request);
    await reviewedVariants(snapshot,program,scope,request.copy,crm,db);
    const source=await validateProgram(program,false,mode==='execute'?'dispatch':'prepare');
    let envelope=await store.envelope(day,program.id,{activeOnly:true});
    if(mode==='prepare' && !envelope) envelope=await prepare(program,source,day,null,snapshot);
    if(mode==='plan' && !envelope) return {reviewHash:r.reviewHash,revision,applied:false};
    need(envelope,'no_envelope');
    const items=await store.items(envelope.id);
    assertEnvelope(envelope,items,program,r);
    if(mode==='prepare' && envelope.status==='frozen') envelope=await bindApproval(program,envelope);
    need(envelope?.status==='authorized' && envelope.approval_id,'missing_approval');
    const approvedSnapshot=await adapters.loadMission(scope.missionId,{preinitializedSchema:true});
    need(assertRevision(approvedSnapshot,scope)===revision,'approval_revision');
    assertApproval(approvedSnapshot,envelope,program,r);
    const binding=hash([r.reviewHash,revision,program.id,envelope.id,envelope.manifest_hash,envelope.approval_id]);
    const result={tenantId,revision,approvalId:envelope.approval_id,contentDigest:scope.contentDigest,binding,
      startsAt:p.startsAt,expiresAt:p.expiresAt,maxSends:1,retries:0,globalRouting:false,sendAttempted:false};
    if(mode!=='execute') return {...result,approved:true,mode:program.mode,programId:program.id,
      envelopeId:envelope.id,previewMatches:true,authority:'unconsumed',verifiedAt:scope.verifiedAt};
    need(binding===confirm,'confirmation');
    const item=items[0];
    need(process.env.BREVO_API_KEY?.trim(),'transport');
    const counts=await store.counts(program,day);
    need(!counts.today && !counts.total && !recovery.blockingUncertainty(counts),'budget_or_uncertain');
    // A single inbound poll of the bound reply mailbox also passes every
    // raw reply through captureRaw's immediate suppression before dispatch.
    const mailbox=require('./tenantMailbox');
    const inbox=new mailbox.PostgresTenantMailboxStore(db);
    const integration=await inbox.getIntegration(tenantId,p.inboxIntegrationId);
    need(integration?.tenantId===tenantId && integration.mailboxAddress?.toLowerCase()===scope.senderEmail &&
      mailbox.isPollableIntegration(integration) && mailbox.canResolveImapCredential(integration),'mailbox');
    const poll=await require('./tenantMailboxPollExecutor').pollOneIntegration(integration,{pool:db,store:inbox});
    need(poll.success && !poll.skipped,'mailbox_poll');
    await adapters.liveGate(program,item,null,new Date());
    await validateContact(store,scope,request);
    assertApproval(await adapters.loadMission(scope.missionId,{preinitializedSchema:true}),envelope,program,r);
    const active=await transaction(db,async c=>{
      controls();
      await operator(c,scope.operatorId);
      windowCheck(p,await containment(c),true);
      return consume(c,program,envelope,item,binding);
    });
    // Committed before entering Emmett. Never clear a claim, including on
    // lost acknowledgements, ambiguous transports and stale task fences.
    try {
      await dispatch(active,envelope,item,{scope,revision,request});
      await db.query("UPDATE acquisition_outbound_envelopes SET status='complete' WHERE id=$1 AND tenant_id='10' AND status='authorized' AND EXISTS (SELECT 1 FROM acquisition_outbound_items WHERE id=$2 AND status='sent' AND provider_message_id IS NOT NULL)",[envelope.id,item.id]);
    } finally {
      // Keep unknown attempts quarantined. Never make this a recurring grant.
      await db.query("UPDATE acquisition_outbound_programs SET mode='paused' WHERE id=$1 AND tenant_id='10' AND mode='active'",[program.id]);
    }
    return receipt(store);
  });
}

function assertCommand(current,program,item,command,exact) {
  controls();
  const {scope,revision,request}=exact;
  checkRequest(request);
  need(current?.id===program.id && current.mode==='active' && current.policy_hash===program.policy_hash &&
    hash(current.policy)===program.policy_hash && current.policy.exactCanary?.binding===hash(scope) &&
    current.policy.exactCanary.approval===approved && scope.release===process.env.RENDER_GIT_COMMIT &&
    current.policy.dailyCap===1 && current.policy.totalCap===1 && item.tenant_id===tenantId &&
    command.toEmail===scope.email && command.sender?.email===scope.senderEmail &&
    String(command.outreachAuthorization?.clientId)===tenantId &&
    String(command.outreachAuthorization?.prospectId)===scope.candidateId &&
    (!command.toName || [scope.company,request.firstName,request.firstName+' '+request.lastName].includes(command.toName)) &&
    command.sender.name===scope.senderName && contentDigest(command)===scope.contentDigest,'wire_binding');
  assertSnapshot(scope,item.snapshot,revision);
  windowCheck(current.policy,new Date(),true);
}

module.exports={containment,receipt,run,assertCommand,assertSnapshot,consume,windowCheck,checkRequest};
