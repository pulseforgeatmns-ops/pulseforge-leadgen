'use strict';
// A closed two-person cohort. Requests carry only a plan digest, never CRM fields or copy.
const {hash,missionScope}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {need,catalog,preview,DIGEST,resolve}=require('./anchorV3');
const {transaction}=require('./scoutBoundedAcquisitionBudget');
const R=require('./anchorRampGrant');
const {GovernedOutboundStore,ownershipNameKey,ownershipDomain}=require('./governedOutboundStore');
const {readScopedIdentity,assertScopedFirstTouch}=require('./anchorScopedResume');
const {operator}=require('./scoutQueueAdmission');
const {persistDecision}=require('./acquisitionCandidateDecision');
const purpose='anchor_ready_pair_v1';
const key=hash(['10',purpose]);
const reviewedAt='2026-12-31T17:22:00.000Z';
const sites=[
  {domain:'manchester.unh.edu',mail:'unh.edu',name:'Robert Beecher',role:'Facilities Maintenance Manager',index:23,
    company:'University of New Hampshire at Manchester',series:'campus',version:'anchor_contact_v8',
    facts:[
      ['Campus','UNH Manchester','UNH Manchester operates a university campus at 88 Commercial Street in Manchester, New Hampshire.','https://cohas.unh.edu/about/directions-parking'],
      ['Building','Pandora Mill','The Pandora Mill building houses UNH Manchester at 88 Commercial Street.','https://cohas.unh.edu/about/directions-parking'],
      ['Evening use','evening classes','UNH Manchester offers evening classes for working professionals on its Manchester campus.','https://gradschool.unh.edu/academics/manchester-office'],
      [null,null,'The University System of New Hampshire handles supplier bids through its procurement portal.','https://www.usnh.edu/procurement/suppliers/rfxbid-opportunities']
    ]},
  {domain:'trinity-hs.org',mail:'trinity-hs.org',name:'Sy Tebbetts',role:'Facilities Manager',index:22,
    company:'Trinity High School',series:'school',version:'anchor_contact_v9',
    facts:[
      ['School','Trinity High School','Trinity High School operates a school at 581 Bridge Street in Manchester, New Hampshire.','https://www.trinity-hs.org/about/school-calendar.cfm'],
      ['Program','home basketball games','Trinity High School hosts evening home basketball games at its Manchester facility. The published schedule lists January 12, 15 and 19 at 6:30 pm.','https://nhscoreboard.com/sports/boys-basketball/teams/5204333'],
      [null,null,'Trinity High School lists a Facilities Manager in its maintenance department.','https://www.trinity-hs.org/about/faculty-staff-directory.cfm']
    ]}
];
function select(items,site){
  const rows=items.filter(x=>x.domain===site.domain);
  const p=rows[0];
  need(rows.length===1 && p.status==='admitted' && p.person===site.name && p.role===site.role &&
    p.email?.split('@')[1]===site.mail && p.source,'pair_admission_changed');
  return p;
}
function proofKeys(domain){
  return ['bouncer','bouncer_request'].map(step=>hash(['anchor_contact_v6','10',domain,step]));
}
function verifiedProof(r,rows){
  return r.status==='verified_pending_admission' && r.provider==='bouncer' && rows.length===2 &&
    proofKeys(r.domain).every((id,i)=>rows.some(x=>x.id===id &&
      x.event_type===(i?'anchor_contact_bouncer_request':'anchor_contact_bouncer') &&
      x.payload.recipient===hash(r.email) && x.payload.source===r.source &&
      x.payload.approval===r.approval && x.payload.domain===r.domain));
}
async function current(db){
  const store=new GovernedOutboundStore(db,'10');
  const program=await store.program();
  need(program?.id===R.ROOT,'pair_parent_changed');
  const g=await R.current(db,program);
  const transfer=await require('./anchorPairResume').receipt(db);
  need(transfer?.to===process.env.RENDER_GIT_COMMIT && transfer.ramp===g.id,'pair_release');
  const book=catalog();
  need(g.scope.sender===book.sender && g.scope.catalog===DIGEST,'pair_sender');
  return {g,program,book,transfer};
}
async function proposal(db){
  const {g,book,transfer}=await current(db);
  const items=await require('./anchorSearchEvidence').emmettIntake(db);
  const cohort=await require('./anchorThirtyReview').cohort(db);
  const contacts=[];
  need(+g.now>=Date.parse(reviewedAt)&&+g.now<Date.parse(reviewedAt)+30*86400000,'pair_facts_expired');
  for(const site of sites){
    const item=select(items,site),row=cohort[site.index];
    const resultId=hash([site.version,'10',site.domain,'result']);
    const r=(await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type='anchor_contact_result' AND id=$1",[resultId])).rows[0]?.payload;
    need(r?.source===item.source && r.email===item.email && r.name===item.person && r.title===item.role &&
      r.status==='verified_pending_admission' && r.provider==='bouncer' && r.queueId===row?.id &&
      row.company===site.company && row.vertical==='campus' && r.enrichment && r.verifiedAt,'pair_result');
    // The verifier ledger is insert-only for the runtime. The worker emits a verified
    // result only after recording a successful deliverable verdict. Bind both checkpoints.
    const proofs=await db.query("SELECT id,event_type,payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=ANY($1::text[])",
      [proofKeys(site.domain)]);
    need(verifiedProof(r,proofs.rows),'pair_verification');
    const fields=Object.fromEntries(site.facts.filter(f=>f[0]).map(([k,v])=>[k,v]));
    const message=preview(book,site.series,1,{...fields,'First name':r.name.split(' ')[0]});
    const validUntil=new Date(Math.min(Date.parse(r.verifiedAt)+30*86400000,Date.parse(reviewedAt)+30*86400000,Date.parse(g.scope.expiresAt))).toISOString();
    need(Date.parse(validUntil)>+g.now,'pair_verification_expired');
    contacts.push({...item,resultId,resultHash:hash(r),queueId:r.queueId,location:row.location,
      verifiedAt:r.verifiedAt,enrichment:r.enrichment,validUntil,site,message});
  }
  return {purpose,tenant:'10',actor:'33',ramp:g.id,sender:book.sender,release:transfer.to,catalog:DIGEST,contacts};
}
async function materialize(db,item,missionId,approvedAt){
  const {site,email,resultId,location,source,verifiedAt,validUntil}=item;
  const [first,last]=item.person.split(' ');
  const provenance={source:'provider_chain',provider:'monid',runId:item.enrichment,resolved_at:verifiedAt,verification:'bouncer',resultId};
  const metadata={contactResolution:{finalState:'VERIFIED_ROLE_EMAIL',bestEmail:email},scoutSource:source,queueId:item.queueId};
  const companyId=(await db.query(`INSERT INTO companies(client_id,name,domain,website,location,industry)
    VALUES(10,$1,$2,$3,$4,'campus') RETURNING id`,[site.company,site.mail,'https://'+site.mail+'/',location])).rows[0].id;
  const prospectId=(await db.query(`INSERT INTO prospects(client_id,company_id,first_name,last_name,job_title,email,vertical,
    email_verified,email_status,email_verification_method,verified_at,enrichment_provenance,acquisition_metadata,
    ao_outreach_review_required,do_not_contact,is_synthetic)
    VALUES(10,$1,$2,$3,$4,$5,'campus',true,'valid','bouncer',$6,$7,$8,false,false,false) RETURNING id`,
    [companyId,first,last,item.role,email,verifiedAt,{email:provenance},metadata])).rows[0].id;
  const ids={tenantId:'10',candidateId:companyId,companyId,prospectId};
  const identity=await readScopedIdentity(db,{...ids,recipientEmail:email});
  const admission={companyId,prospectId,recipientEmail:email,companyNameKey:identity.companyNameKey,
    companyDomain:identity.companyDomain,identityFingerprint:identity.identityFingerprint};
  await assertScopedFirstTouch(db,admission,'__ready_pair__');
  const fields={},evidence=[];
  const role=site.company+' has a '+item.role+' on its facilities team.';
  const claims=[...site.facts,[null,null,role,null]];
  for(const [field,value,statement,sourceUrl] of claims){
    const id=hash([key,companyId,statement,sourceUrl,resultId]);
    const body={...ids,id,statement,kind:sourceUrl?'facility_operator':'verified_role',
      source:sourceUrl?'public_schedule_or_institution':'scout_verified_contact',sourceUrl,
      observedAt:sourceUrl?reviewedAt:verifiedAt};
    const meta={...ids,paigeEvidenceStatus:'verified',verifiedAt:body.observedAt,verifiedBy:'33',
      sourceSystem:body.source,sourceRecordId:sourceUrl||resultId,scoutSource:source,approval:key};
    await db.query("INSERT INTO knowledge_evidence(tenant_id,id,body,metadata,created_at,updated_at) VALUES('10',$1,$2,$3,now(),now())",[id,body,meta]);
    evidence.push(body);
    if(field)fields[field]={value,evidenceId:id};
  }
  const review={candidateId:companyId,companyId,prospectId,catalog:DIGEST,series:site.series,fields,
    firstNameConfirmed:true,email,offerConfirmed:true,channel:'direct',validUntil};
  const decision=await persistDecision(db,{...ids,missionId,programId:R.ROOT,disposition:'pursue',
    facilityContext:{vertical:'campus',facilityBuyer:true,anchorV3:review},targetingAlignment:{facilityBuyer:true},
    evidence,contactEvidence:{resultId,source,verifiedAt},targetingRationale:evidence[0].statement+' '+role,
    uncertainties:['No buying intent or contract timing established.'],decidedAt:approvedAt});
  need(decision.persisted,'pair_decision');
  return {review,admission};
}
const sourceId='mission_pair_'+key.slice(0,32);
const childId='mission_crm_'+key.slice(0,32);
async function receipt(db){
  return (await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type='anchor_pair_approved' AND id=$1",[key])).rows[0]?.payload;
}
async function verifyBinding(db){
  const p=await receipt(db),{program,g,transfer}=await current(db);
  need(require('./anchorPairResume').approved(p,await require('./anchorMissionTransfer').receipt(db)) &&
    transfer.approvedPlan===p.planHash && p.ramp===g.id && p.actor==='33' && p.tenant==='10' &&
    p.admissions.length===2 && p.source.id===sourceId && p.purpose===purpose,'pair_approval_changed');
  const source=(await db.query("SELECT payload FROM acquisition_missions WHERE tenant_id='10' AND id=$1 FOR SHARE",[sourceId])).rows[0]?.payload;
  need(source?.stage==='discover' && hash(source)===hash(p.source),'pair_source_changed');
  const admissions=p.admissions;
  const manifest={operatorId:'33',senderEmail:g.scope.sender,senderName:catalog().name,
    sendingDomain:g.scope.sender.split('@')[1],inboxIntegrationId:g.scope.inbox,admissions,
    release:p.release,planHash:p.planHash,sourceMissionId:source.id,scopeHash:hash(missionScope(source))};
  for(const [i,a] of admissions.entries()){
    const d=(await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type='anchor_verified_admitted'",[p.admissionKeys[i]])).rows[0]?.payload;
    need(d?.recipient===hash(a.recipientEmail)&&d.actor==='33'&&d.binding===p.bindings[i],'pair_original_admission');
    const r=await resolve(db,{...source,id:childId,crmPreparation:{preparationOnly:true}},a.companyId,g.now);
    need(hash(r.message)===p.drafts[i],'pair_copy_changed');
  }
  return {manifest,program:{...program,policy:R.childPolicy(g.scope,g.id,childId)},source,admissions};
}
async function commit(db,plan,planHash){
  const {g}=await current(db);
  const approvedAt=g.now.toISOString();
  const entries=[],bindings=[],admissionKeys=[];
  for(const item of plan.contacts){
    const id=hash(['anchor_verified_admit_v1','10',item.source]);
    const prior=(await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type='anchor_verified_admitted'",[id])).rows[0]?.payload;
    need(prior?.recipient===hash(item.email)&&prior.actor==='33','pair_receipt');
    bindings.push(prior.binding);admissionKeys.push(id);
    entries.push(await materialize(db,item,childId,approvedAt));
  }
  const amo=require('../packages/acquisition-mission');
  const objective='Prepare first-touch cleaning outreach for two reviewed Manchester education facilities.';
  const structuredMission=amo.freezeStructuredMission(amo.createStructuredMission({
    objective,tenantId:'10',missionType:'acquisition',market:{segment:'campus'},
    geography:{region:'Manchester, NH',cities:['Manchester']},anchorV3:DIGEST,anchorV3Reviews:entries.map(x=>x.review)
  }),{approvedAt,approvedBy:'33'});
  const source=amo.createMission({tenantId:'10',clientId:10,id:sourceId,createdBy:'33',objective,
    targetSegment:'campus',structuredMission,title:'Manchester education facilities — approved pair'});
  need((await require('./insertAnchorMission')(db,source)).rowCount===1,'pair_source_conflict');
  const payload={purpose,actor:'33',tenant:'10',release:plan.release,ramp:g.id,planHash,source,
    admissions:entries.map(x=>x.admission),bindings,admissionKeys,drafts:plan.contacts.map(x=>hash(x.message))};
  const saved=await db.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES($1,'10','anchor_pair_approved',$2) ON CONFLICT DO NOTHING",[key,payload]);
  need(saved.rowCount===1,'pair_already_prepared');
  return payload;
}
async function approve(pool,actor,request){
  need(actor?.id==='33'&&actor.role==='manager'&&actor.sessionId&&request&&typeof request==='object'&&
    !Array.isArray(request)&&Object.keys(request).every(k=>k==='planHash'),'pair_actor');
  const confirmed=Object.hasOwn(request,'planHash');
  const result=await transaction(pool,async db=>{
    if(confirmed){
      await db.query('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE');
      for(const name of ['anchor_emmett_v3_30d','anchor_inventory_monid_v1',purpose])
        await db.query('SELECT pg_advisory_xact_lock(hashtext($1))',[name]);
    }else await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await operator(db,actor.id,actor.role);
    need(!await receipt(db),'pair_already_prepared');
    const plan=await proposal(db),planHash=hash(plan);
    const existing=(await db.query('SELECT name,domain,website FROM companies WHERE client_id=10')).rows;
    for(const item of plan.contacts){
      const {site}=item;
      need(!existing.some(x=>ownershipNameKey(x.name)===ownershipNameKey(site.company) ||
        [x.domain,x.website].some(v=>v&&[site.mail,site.domain].includes(ownershipDomain(v)))),'pair_duplicate_company');
    }
    if(!confirmed)return {planHash,purpose,sender:plan.sender,contacts:plan.contacts.map(x=>({
      name:x.person,role:x.role,email:x.email,domain:x.domain,message:x.message,sources:x.site.facts.map(f=>f[3])}))};
    need(request.planHash===planHash && await require('../utils/freshConfirmation').consume(db,
      {sessionId:actor.sessionId,userId:actor.id,purpose,planHash}),'pair_confirmation');
    await commit(db,plan,planHash);
    return require('./anchorScopedResumeCrmPreparation').preflightPair(db);
  });
  if(!confirmed)return result;
  return require('./anchorScopedResumeCrmPreparation').prepareApprovedPair(pool,result.planHash);
}
module.exports={verifiedProof,approve,verifyBinding,select,key,childId,sourceId,receipt};
