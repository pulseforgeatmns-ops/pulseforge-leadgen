'use strict';
const {test,before,after}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const axios=require('axios');
const {randomUUID}=require('node:crypto');
const {execFileSync}=require('node:child_process');
const {Pool}=require('pg');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
const {createStore}=require('../services/atlasArtifactStore');
const {createOfflineJournal,fingerprint}=require('../services/atlasPhase1Boundary');
const {createService}=require('../services/atlasEarnedLinkCollaboration');
const AT='2026-12-11T00:00:00.000Z';
let server,admin,pool,store,journal,service,objective,seq=0,allowFresh=true,
  contactFresh=true,safetyCurrent=true;
let allowedKinds=['named_person'];
const catalog=new Map();
const contactSummaries=new Map();
const next=()=>`earned_${++seq}`;
const request={session:'trusted'};
function evidence(){const e={tenantId:'t1',missionId:'earned_mission',evidenceId:next(),claimId:next(),
  sourceType:'fixture',sourceUrlOrAuthorizedRef:'fixture://editorial',observedAt:AT,recordedAt:AT,
  classification:'observed',checkProvenance:'independently_checked',limitations:[]};
  catalog.set(e.evidenceId,e);return e;}
const context=(r,operation)=>({authorized:true,tenantId:'t1',missionId:'earned_mission',
  runtimeOwner:'amo',principalId:'max',approvedBy:'human1',objective:'Grow',objectiveRef:objective,
  authorizedPublicationUrls:['https://journal.test'],authorizedTargetUrls:['https://example.test/guide'],
  allowedContactKinds:allowedKinds,permissions:[operation,'artifact.read','artifact.write',
    'package.inspect','approval.decide','earned.delegate','earned.package.seal','earned.approve',
    'earned.handoff.record','earned.review.read','earned.contact.detail.read',
    'earned.qualification.read','earned.pitch.read','earned.assessment.read',
    'earned.contribution.read']});
async function disposable(){try{return await startDisposablePostgres('atlas-earned-pg-');}
  catch(error){if(!/initdb and pg_ctl are required/.test(error.message))throw error;
    const name=`atlas-earned-test-${randomUUID()}`;
    execFileSync('docker',['run','-d','--rm','--name',name,'-e','POSTGRES_HOST_AUTH_METHOD=trust',
      '-p','127.0.0.1::5432','postgres:16'],{stdio:'ignore'});
    const port=Number(execFileSync('docker',['port',name,'5432'],{encoding:'utf8'}).trim().split(':').at(-1));
    const connectionString=`postgresql://postgres@127.0.0.1:${port}/postgres`;
    for(let i=0;i<50;i++){try{const p=new Pool({connectionString});await p.query('SELECT 1');await p.end();
      return {connectionString,async stop(){execFileSync('docker',['rm','-f',name],{stdio:'ignore'});}};
    }catch{await new Promise((resolve)=>setTimeout(resolve,100));}}
    throw new Error('Disposable PostgreSQL unavailable');}}
function input(type,actor,payload,deps=[],options={}){return {physicalId:next(),
  logicalId:options.logicalId||next(),artifactType:type,version:options.version||1,
  parentPhysicalId:options.parentPhysicalId,createdAt:AT,responsibleActor:actor,
  dependencies:deps,evidence:options.evidence||[],payload};}
async function write(type,actor,payload,deps=[],options={}){
  return (await store.write(request,input(type,actor,payload,deps,options))).ref;}
async function delegation(specialist,operation,authority,output,inputRefs,targetRef){
  const d={id:next(),tenantId:'t1',missionId:'earned_mission',runtimeOwner:'amo',
    objectiveRef:objective,specialist,capability:'atlas.earned_link_collaboration',operation,
    authority,inputRefs,evidenceRefs:[evidence()],constraints:['supplied_snapshot_only',
      'source_restrictions:authorized_fixture','verification_standard:current_sourced',
      'investigation_limit:one_publication','client_voice:fixture',
      'editorial_guidelines:supplied','contact_restrictions:checked',
      'preparation_only:no_queue_no_send'],
    expectedOutputType:output,requestedBy:'max',artifactTarget:targetRef
      ?{logicalId:targetRef.logicalId,version:targetRef.version}
      :{logicalId:next(),version:1}};
  d.idempotencyKey=fingerprint(d);await service.recordDelegation(request,d);return d;}
function coverage(){return {status:'complete',reason:'Sources checked',evidenceRefs:[evidence()]};}
async function qualification(decision='qualified',payment='unpaid_observed'){
  const e=evidence();return write('atlas.publication_qualification','atlas',{
    objectiveRef:objective,publicationUrl:'https://journal.test',
    sectionUrl:'https://journal.test/resources',publicationAudience:'Editors',
    topicalFit:'relevant',audienceFit:'relevant',proposedContribution:'Resource',
    targetUrl:'https://example.test/guide',destinationRationale:'Useful',
    commercialRationale:'Relevant',editorialControlEvidence:[e],editorialPolicies:[],
    paymentTerms:payment,spamChecks:['no link scheme observed'],conflictAssessment:'none',
    decision,reasonCodes:[decision==='qualified'?'legitimate':'risk'],
    ...(decision==='qualified'?{priority:'normal'}:{}),evidenceReliability:'sourced',
    unknowns:decision==='needs_review'?['Payment terms unknown']:[],limitations:[],
    assessments:{editorial:{category:'editorial_policy',state:'current',evidenceRefs:[e]}}},
  [objective],{evidence:[e]});}
async function fixture({kind='named_person',withContribution=false,governor='proceed',
  deliverability='supported'}={}){
  const q=await qualification();const e=evidence();e.sourceType='contact_fixture';
  const investigation={scope:'Journal resources section',sourceTypesChecked:['official_site'],
    sourceTypesUnavailable:[],completedAt:AT,limitations:[]};
  const contact=kind==='named_person'?{
    kind,qualificationRef:q,name:'Editor',role:'Editor',affiliation:'Journal',
    publicationUrl:'https://journal.test',sectionUrl:'https://journal.test/resources',
    editorialResponsibility:'Resources editor',professionalRouteRef:'editor@journal.test',
    recipient:'editor@journal.test',identityEvidence:[e],roleEvidence:[e],
    affiliationEvidence:[e],routeEvidence:[e],verification:'verified',verifiedAt:AT,
    investigationCoverage:coverage(),investigation,confidence:'high',limitations:[]}: {
    kind,qualificationRef:q,publicationUrl:'https://journal.test',
    sectionUrl:'https://journal.test/resources',editorialPurpose:'Editorial submissions',
    professionalRouteRef:'https://journal.test/contact',recipient:'https://journal.test/contact',
    controlEvidence:[e],purposeEvidence:[e],routeEvidence:[e],
    verification:'verified',verifiedAt:AT,investigationCoverage:coverage(),
    investigation,confidence:'moderate',limitations:['No named editor verified']};
  const sdel=await delegation('scout','investigate_publication_contact','observe',
    'scout.verified_contact',[q]);
  const savedContact=await service.recordContact(request,{qualificationRef:q,contact,
    input:input('scout.verified_contact','scout',contact,[],{logicalId:sdel.artifactTarget.logicalId}),
    delegation:sdel});
  contactSummaries.set(savedContact.ref.physicalId,{kind:contact.kind,
    verification:contact.verification,verifiedAt:contact.verifiedAt});
  const recipient=await write('max.recipient_identity','max',{route:contact.recipient});
  const sender=await write('max.sender_identity','max',{route:'owner@example.test'});
  const authorization=await write('max.contact_authorization','max',{
    status:'authorized_for_preparation',allowedContactKinds:[kind],recipient:contact.recipient,
    restrictions:[]});
  let contribution=null;
  if(withContribution){const c={qualificationRef:q,kind:'resource',audience:'Editors',
    readerValue:'Useful checklist',fullContentOrResourceRef:'fixture://content',
    claimEvidenceRefs:[evidence()],limitations:[],unresolvedClaims:[],completion:'complete'};
    const cdel=await delegation('paige','draft_editorial_contribution','draft',
      'paige.editorial_contribution',[q]);
    contribution=await service.recordContribution(request,{qualificationRef:q,contribution:c,
      input:input('paige.editorial_contribution','paige',c,[],
        {logicalId:cdel.artifactTarget.logicalId}),delegation:cdel});}
  const p={qualificationRef:q,contactRef:savedContact.ref,recipientRef:recipient,
    publicationUrl:'https://journal.test',recipient:contact.recipient,
    targetUrl:'https://example.test/guide',subject:'Resource for readers',
    body:'Hello, this resource may help your readers.',cta:'Would you consider it?',
    personalizationRationale:'Relevant resources section',claimEvidenceRefs:[evidence()],
    personalizationEvidenceRefs:[evidence()],limitations:[],unresolvedClaims:[],
    completion:'complete',...(contribution?{contributionRef:contribution.ref}:{})};
  const pdel=await delegation('paige','draft_outreach_pitch','draft','paige.outreach_pitch',
    [q,savedContact.ref,recipient,authorization,...(contribution?[contribution.ref]:[])]);
  const pitch=await service.recordPitch(request,{qualificationRef:q,contactRef:savedContact.ref,
    recipientRef:recipient,authorizationRef:authorization,contributionRef:contribution?.ref,
    pitch:p,input:input('paige.outreach_pitch','paige',p,[],
      {logicalId:pdel.artifactTarget.logicalId}),delegation:pdel});
  const item={qualificationRef:q,contactRef:savedContact.ref,pitchRef:pitch.ref,
    recipientRef:recipient,senderRef:sender,authorizationRef:authorization,
    exactCopyDigest:pitch.ref.digest,targetUrl:'https://example.test/guide',
    restrictions:[],status:'prepared',recipient:contact.recipient,sender:'owner@example.test',
    ...(contribution?{contributionRef:contribution.ref}:{})};
  const assessed={assessedAt:AT,infrastructure:'clear',capacity:'clear',pacing:'clear',
    queueSuitability:'not queued',deliverabilityStatus:deliverability,governorObservation:governor,
    restrictions:[],blockingReasons:['pause','emergency'].includes(governor)?['governor halt']:[],
    isFutureSendAuthorization:false,status:['pause','emergency'].includes(governor)?'blocked':'clear',
    observedAt:AT,evidenceRefs:[evidence()]};
  const edel=await delegation('emmett','prepare_outreach','draft','emmett.safety_assessment',
    [q,savedContact.ref,recipient,authorization,pitch.ref,sender,
      ...(contribution?[contribution.ref]:[])]);
  const prepared=await service.recordPreparation(request,{qualificationRef:q,contactRef:savedContact.ref,
    recipientRef:recipient,senderRef:sender,authorizationRef:authorization,pitchRef:pitch.ref,
    contributionRef:contribution?.ref,item,assessment:assessed,
    itemInput:input('emmett.prepared_item','emmett',item),
    assessmentInput:input('emmett.safety_assessment','emmett',assessed,[],
      {logicalId:edel.artifactTarget.logicalId}),delegation:edel});
  const refs={qualificationRef:q,contactRef:savedContact.ref,recipientRef:recipient,
    senderRef:sender,authorizationRef:authorization,pitchRef:pitch.ref,
    contributionRef:contribution?.ref,preparedItemRef:prepared.prepared.ref,
    assessmentRef:prepared.assessment.ref};
  return {q,contact:savedContact,recipient,sender,authorization,pitch,contribution,
    prepared,refs,sdel,edel};
}
before(async()=>{
  server=await disposable();admin=new Pool({connectionString:server.connectionString});
  const root=path.join(__dirname,'..');
  await admin.query(fs.readFileSync(path.join(root,'migrations/2026-08-19-acquisition-mission-orchestration.sql'),'utf8'));
  await admin.query(fs.readFileSync(path.join(root,'migrations/2026-12-11-atlas-artifact-versions.sql'),'utf8'));
  await admin.query(`INSERT INTO acquisition_missions(id,tenant_id,stage,status,objective,priority,payload)
    VALUES('earned_mission','t1','plan','active','Grow','normal','{"runtimeOwner":"amo"}'::jsonb)`);
  await admin.query('CREATE ROLE atlas_earned_trusted LOGIN');
  await admin.query('GRANT SELECT ON acquisition_missions TO atlas_earned_trusted');
  await admin.query('GRANT SELECT,INSERT ON atlas_artifact_versions TO atlas_earned_trusted');
  pool=new Pool({connectionString:server.connectionString.replace('postgres@','atlas_earned_trusted@')});
  store=createStore(pool,context);journal=createOfflineJournal();
  objective=await write('max.objective','max',{objective:'Grow'});
  service=createService({store,journal,resolveMaxContext:(r,op)=>context(r,op),
    resolveSpecialistContext:(r,name,op)=>({...context(r,op),principalId:name}),
    resolveApprovalContext:(r,op)=>context(r,op),resolveReviewContext:(r,op)=>context(r,op),
    resolveContactContext:(r,op)=>r.contactDenied?null:context(r,op),
    resolveContactSummary:async(r,ref,ctx)=>ref.tenantId===ctx.tenantId
      &&ref.missionId===ctx.missionId?contactSummaries.get(ref.physicalId):null,
    resolveEvidence:async(id)=>catalog.get(id),
    checkFreshness:async(refs)=>allowFresh&&(contactFresh||!refs.some((r)=>r.sourceType==='contact_fixture')),
    checkSafetyCurrent:async()=>safetyCurrent,now:()=>AT});
});
after(async()=>{await pool?.end();await admin?.end();await server?.stop();});

test('qualified publication proceeds through named contact, Paige copy and Emmett preparation',async()=>{
  const f=await fixture();assert.equal(f.contact.content.payload.kind,'named_person');
  assert.equal(f.pitch.content.payload.body,'Hello, this resource may help your readers.');
  assert.equal(f.prepared.prepared.content.payload.exactCopyDigest,f.pitch.ref.digest);
});
test('rejected and needs-review publications cannot start Scout investigation',async()=>{
  for(const [decision,payment] of [['rejected','paid'],['needs_review','unknown']]){
    const q=await qualification(decision,payment);
    const d=await delegation('scout','investigate_publication_contact','observe',
      'scout.verified_contact',[q]);
    await assert.rejects(service.recordContact(request,{qualificationRef:q,contact:{},
      input:input('scout.verified_contact','scout',{},[],{logicalId:d.artifactTarget.logicalId}),
      delegation:d}),/publication_not_qualified/);
    assert.equal((await store.read(request,q.physicalId)).content.payload.decision,decision);
  }
});
test('official route stays distinct and requires explicit mission policy',async()=>{
  const original=allowedKinds;allowedKinds=['named_person','official_publication_route'];
  try{const f=await fixture({kind:'official_publication_route'});
    assert.equal(f.contact.content.payload.kind,'official_publication_route');
    assert.equal('name' in f.contact.content.payload,false);
    const pkg=await service.sealPackage(request,{refs:f.refs,
      input:input('atlas.outreach_package','max',{})});
    assert.equal(pkg.ref.artifactType,'atlas.outreach_package');
    allowedKinds=['named_person'];
    await assert.rejects(service.sealPackage(request,{refs:f.refs,
      input:input('atlas.outreach_package','max',{})}),/contact_not_verified_or_permitted/);
  }finally{allowedKinds=original;}
});
test('contact authorization and recipient route remain separate gates',async()=>{
  const f=await fixture();const denied=await write('max.contact_authorization','max',{
    status:'denied',allowedContactKinds:['named_person'],recipient:'editor@journal.test',restrictions:[]});
  await assert.rejects(service.sealPackage(request,{refs:{...f.refs,authorizationRef:denied},
    input:input('atlas.outreach_package','max',{})}),/contact_authorization_missing/);
  const wrong=await write('max.recipient_identity','max',{route:'other@journal.test'});
  await assert.rejects(service.sealPackage(request,{refs:{...f.refs,recipientRef:wrong},
    input:input('atlas.outreach_package','max',{})}),/recipient_route_mismatch/);
  const restricted=await write('max.contact_authorization','max',{
    status:'authorized_for_preparation',allowedContactKinds:['named_person'],
    recipient:'editor@journal.test',restrictions:[{code:'do_not_contact',blocksPreparation:true}]});
  await assert.rejects(service.sealPackage(request,{refs:{...f.refs,authorizationRef:restricted},
    input:input('atlas.outreach_package','max',{})}),/contact_authorization_missing/);
});
test('stale contact evidence blocks package, retaining historical contact',async()=>{
  const f=await fixture();contactFresh=false;
  try{await assert.rejects(service.sealPackage(request,{refs:f.refs,
    input:input('atlas.outreach_package','max',{})}),/contact_evidence_stale/);}
  finally{contactFresh=true;}
  assert.equal((await store.read(request,f.contact.ref.physicalId)).content.payload.verification,'verified');
});
test('Paige contribution is exact optional package dependency',async()=>{
  const f=await fixture({withContribution:true});
  const pkg=await service.sealPackage(request,{refs:f.refs,
    input:input('atlas.outreach_package','max',{})});
  assert.equal(pkg.content.dependencies.find((r)=>r.role==='contribution').digest,f.contribution.ref.digest);
  const approval=await service.decide(request,{packageRef:pkg.ref,
    decision:'approved_for_internal_handoff',input:input('max.approval_decision','max',{})});
  await write('paige.editorial_contribution','paige',{
    ...f.contribution.content.payload,readerValue:'Changed reader value'},[f.q],
    {logicalId:f.contribution.ref.logicalId,version:2,
      parentPhysicalId:f.contribution.ref.physicalId});
  assert.equal((await store.packageApplicability(request,pkg.ref.physicalId)).applicable,false);
  assert.equal((await store.read(request,approval.ref.physicalId)).content.payload.decision,
    'approved_for_internal_handoff');
});
test('Emmett Pause and Emergency retain dated blocked assessments',async()=>{
  for(const governor of ['pause','emergency']){
    const f=await fixture({governor});
    assert.equal(f.prepared.assessment.content.payload.status,'blocked');
    await assert.rejects(service.sealPackage(request,{refs:f.refs,
      input:input('atlas.outreach_package','max',{})}),/safety_assessment_blocked/);
  }
});
test('unavailable current safety assessment blocks package readiness',async()=>{
  const f=await fixture();safetyCurrent=false;
  try{await assert.rejects(service.sealPackage(request,{refs:f.refs,
    input:input('atlas.outreach_package','max',{})}),/safety_assessment_stale/);}
  finally{safetyCurrent=true;}
  assert.equal((await store.read(request,f.prepared.assessment.ref.physicalId)).content.payload.status,'clear');
});
test('missing assessment reference cannot form an approval-ready package',async()=>{
  const f=await fixture();await assert.rejects(service.sealPackage(request,{
    refs:{...f.refs,assessmentRef:null},input:input('atlas.outreach_package','max',{})}),
  /reference_scope_or_type_invalid/);
  assert.equal(journal.history('t1','earned_mission').at(-1).kind,'outreach_package_blocked');
});
test('unavailable deliverability stays distinct from contact verification',async()=>{
  const f=await fixture({deliverability:'unavailable'});
  assert.equal(f.contact.content.payload.verification,'verified');
  assert.equal(f.prepared.assessment.content.payload.deliverabilityStatus,'unavailable');
  await assert.rejects(service.sealPackage(request,{refs:f.refs,
    input:input('atlas.outreach_package','max',{})}),/safety_assessment_blocked/);
});
test('conflicted affiliation cannot pass Scout verification gate',async()=>{
  const f=await fixture();const conflicted={...f.contact.content.payload,verification:'conflicted'};
  const d=await delegation('scout','investigate_publication_contact','observe',
    'scout.verified_contact',[f.q]);
  await assert.rejects(service.recordContact(request,{qualificationRef:f.q,contact:conflicted,
    input:input('scout.verified_contact','scout',conflicted,[],
      {logicalId:d.artifactTarget.logicalId}),delegation:d}),
  /contact_not_verified_or_permitted/);
});
test('Emmett cannot substitute sender or rewrite Paige copy',async()=>{
  const f=await fixture();
  for(const changes of [{sender:'other@example.test'},{body:'rewritten by Emmett'}]){
    const item={...f.prepared.prepared.content.payload,...changes};
    const assessment={...f.prepared.assessment.content.payload};
    const d=await delegation('emmett','prepare_outreach','draft','emmett.safety_assessment',
      [f.q,f.contact.ref,f.recipient,f.authorization,f.pitch.ref,f.sender]);
    await assert.rejects(service.recordPreparation(request,{
      qualificationRef:f.q,contactRef:f.contact.ref,recipientRef:f.recipient,
      senderRef:f.sender,authorizationRef:f.authorization,pitchRef:f.pitch.ref,
      item,assessment,itemInput:input('emmett.prepared_item','emmett',item),
      assessmentInput:input('emmett.safety_assessment','emmett',assessment,[],
        {logicalId:d.artifactTarget.logicalId}),delegation:d}),
    /preparation_binding_invalid|emmett_copy_rewrite_forbidden/);
  }
});
test('exact package approval is separate from internal handoff and no send occurs',async()=>{
  const f=await fixture();const pkg=await service.sealPackage(request,{refs:f.refs,
    input:input('atlas.outreach_package','max',{})});
  const model=await service.reviewModel(request,{packageRef:pkg.ref});
  assert.match(model.consequence,/does not send outreach/);
  assert.equal(model.qualification.ref.digest,f.q.digest);
  assert.equal(model.pitch.ref.digest,f.pitch.ref.digest);
  assert.equal(model.assessment.ref.digest,f.prepared.assessment.ref.digest);
  assert.equal(model.recipient,'Protected contact route');
  const decision=await service.decide(request,{packageRef:pkg.ref,
    decision:'approved_for_internal_handoff',input:input('max.approval_decision','max',{})});
  assert.equal(decision.content.payload.expectedPackageDigest,pkg.ref.digest);
  assert.equal(journal.history('t1','earned_mission').filter((e)=>e.kind==='handoff_recorded').length,0);
  const handoff=await service.handoff(request,{packageRef:pkg.ref,approvalRef:decision.ref});
  assert.equal((await store.read(request,handoff.auditRef.physicalId)).content.payload.kind,'handoff_recorded');
});
test('changed pitch, sender, or recipient invalidates approved package',async()=>{
  for(const type of ['pitch','sender','recipient']){
    const f=await fixture();const pkg=await service.sealPackage(request,{refs:f.refs,
      input:input('atlas.outreach_package','max',{})});
    const approval=await service.decide(request,{packageRef:pkg.ref,
      decision:'approved_for_internal_handoff',input:input('max.approval_decision','max',{})});
    const original=type==='pitch'?f.pitch.ref:type==='sender'?f.sender:f.recipient;
    const source=(await store.read(request,original.physicalId)).content.payload;
    await write(original.artifactType,type==='pitch'?'paige':'max',
      {...source,...(type==='pitch'?{subject:'Changed subject'}
        :{route:`changed:${source.route}`})},original.inputRefs,
      {logicalId:original.logicalId,version:2,parentPhysicalId:original.physicalId});
    assert.equal((await store.packageApplicability(request,pkg.ref.physicalId)).applicable,false);
    assert.equal((await store.read(request,approval.ref.physicalId)).content.payload.decision,
      'approved_for_internal_handoff');
  }
});
test('cross-scope references and protected contact reads fail closed',async()=>{
  const f=await fixture();
  await assert.rejects(service.sealPackage(request,{refs:{...f.refs,
    contactRef:{...f.contact.ref,tenantId:'foreign'}},
    input:input('atlas.outreach_package','max',{})}),/reference_scope_or_type_invalid/);
  await assert.rejects(service.sealPackage(request,{refs:{...f.refs,
    contactRef:{...f.contact.ref,missionId:'other'}},
    input:input('atlas.outreach_package','max',{})}),/reference_scope_or_type_invalid/);
  const pkg=await service.sealPackage(request,{refs:f.refs,
    input:input('atlas.outreach_package','max',{})});
  const safe=await service.reviewModel({...request,contactDenied:true},{packageRef:pkg.ref});
  assert.equal(safe.contactDetail,null);assert.equal(safe.recipient,'Protected contact route');
  await assert.rejects(service.reviewModel({...request,contactDenied:true},
    {packageRef:pkg.ref,includeContactDetail:true}),/contact_detail_denied/);
});
test('duplicate delegation is replayed and interruption preserves last durable fact',async()=>{
  const d=await delegation('scout','investigate_publication_contact','observe',
    'scout.verified_contact',[objective]);
  assert.equal((await service.recordDelegation(request,d)).replay,true);
  assert.equal(journal.history('t1','earned_mission').at(-1).kind,'delegation_created');
  await assert.rejects(service.recordDelegation(request,{...d,idempotencyKey:'sha256:'+'0'.repeat(64)}),
    /idempotency_mismatch/);
});
test('specialist completion remains separate from Max evaluation',async()=>{
  const f=await fixture();const d=f.sdel;
  const result={id:next(),delegationId:d.id,tenantId:'t1',missionId:'earned_mission',
    specialist:'scout',capability:d.capability,operation:d.operation,status:'completed',
    outputRefs:[f.contact.ref],evidenceRefs:[evidence()],established:['contact evidence'],
    unknowns:[],blockingReasons:[]};
  await service.recordResult(request,d,result);
  assert.equal(journal.state('t1','earned_mission').missionState,'unknown');
  const evaluation=await service.evaluateResult(request,d,result);
  assert.equal(evaluation.acceptedForDecision,true);
  assert.equal(journal.state('t1','earned_mission').missionState,'unknown');
});
test('Max alone records a qualified mission transition after exact evaluation',async()=>{
  const q=await qualification();
  const d=await delegation('atlas','qualify_earned_link','recommend',
    'atlas.publication_qualification',[objective],q);
  const result={id:next(),delegationId:d.id,tenantId:'t1',missionId:'earned_mission',
    specialist:'atlas',capability:d.capability,operation:d.operation,status:'completed',
    outputRefs:[q],evidenceRefs:[evidence()],established:['qualified'],unknowns:[],blockingReasons:[]};
  await service.recordResult(request,d,result);
  const evaluation=await service.evaluateResult(request,d,result);
  assert.equal(journal.state('t1','earned_mission').missionState,'unknown');
  await assert.rejects(service.transition(request,{from:'pitch_received',to:'emmett_preparation_requested',
    evaluation,authorizationRef:'max:fixture'}),/transition_invalid/);
  await service.transition(request,{from:'unknown',to:'publication_qualified',evaluation,
    authorizationRef:'max:fixture',relatedRefs:[q]});
  assert.equal(journal.state('t1','earned_mission').missionState,'publication_qualified');
});
test('denied network and static import audit show zero external effects',async()=>{
  const oldFetch=global.fetch,oldGet=axios.get,oldPost=axios.post;let calls=0;
  global.fetch=()=>{calls++;throw new Error('network denied');};
  axios.get=()=>{calls++;throw new Error('network denied');};
  axios.post=()=>{calls++;throw new Error('network denied');};
  try{const f=await fixture();const pkg=await service.sealPackage(request,{refs:f.refs,
    input:input('atlas.outreach_package','max',{})});
    const decision=await service.decide(request,{packageRef:pkg.ref,
      decision:'approved_for_internal_handoff',input:input('max.approval_decision','max',{})});
    await service.handoff(request,{packageRef:pkg.ref,approvalRef:decision.ref});
    assert.equal(calls,0);
    const source=fs.readFileSync(path.join(__dirname,'../services/atlasEarnedLinkCollaboration.js'),'utf8');
    assert.doesNotMatch(source,/require\(['"][^'"]*(?:emmettOutbound|outboundQueue|sendEmail|publish|provider)[^'"]*['"]\)/i);
  }finally{global.fetch=oldFetch;axios.get=oldGet;axios.post=oldPost;}
});
