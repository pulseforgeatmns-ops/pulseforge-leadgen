'use strict';
const {test,before,after}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const {Pool}=require('pg');
const axios=require('axios');
const {randomUUID}=require('node:crypto');
const {execFileSync}=require('node:child_process');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
const {createStore}=require('../services/atlasArtifactStore');
const {createOfflineJournal,fingerprint}=require('../services/atlasPhase1Boundary');
const {createService,REVIEW_DIMENSIONS,validateBrief,validateReview,
  validateDispositions,revisionDecision}=require('../services/atlasOrganicCollaboration');
const {createService:createCarryService}=require('../services/atlasReviewApplicability');
const {compare}=require('../services/atlasCosmeticDiff');
const AT='2026-12-11T00:00:00.000Z';
let server,admin,pool,store,journal,service,carry,objective,seq=0,allowFresh=true;
const next=()=>`organic_${++seq}`;
const req={session:'trusted'};
const evidenceCatalog=new Map();
const evidence=()=>{const e={tenantId:'t1',missionId:'organic_mission',evidenceId:next(),claimId:next(),
  sourceType:'fixture',sourceUrlOrAuthorizedRef:'fixture://source',observedAt:AT,recordedAt:AT,
  classification:'observed',checkProvenance:'independently_checked',limitations:[]};
  evidenceCatalog.set(e.evidenceId,e);return e;};
const context=(r,operation)=>({authorized:true,tenantId:'t1',missionId:'organic_mission',
  runtimeOwner:'amo',principalId:'max',approvedBy:'human1',authorizationRef:'max:review-authority',
  objective:'Grow',objectiveRef:objective,ownedSiteId:'site',authorizedPaths:['/guide'],
  authorizedCanonicalUrls:['https://example.test/guide'],permissions:[operation,'artifact.read',
    'artifact.write','package.inspect','approval.decide','review.applicability.decide',
    'organic.delegate','organic.result.evaluate','mission.transition','organic.package.seal',
    'organic.handoff.record','organic.review.read','organic.approve']});
async function disposable(){try{return await startDisposablePostgres('atlas-organic-pg-');}
  catch(error){if(!/initdb and pg_ctl are required/.test(error.message))throw error;
    const name=`atlas-organic-test-${randomUUID()}`;
    execFileSync('docker',['run','-d','--rm','--name',name,'-e','POSTGRES_HOST_AUTH_METHOD=trust',
      '-p','127.0.0.1::5432','postgres:16'],{stdio:'ignore'});
    const port=Number(execFileSync('docker',['port',name,'5432'],{encoding:'utf8'}).trim().split(':').at(-1));
    const connectionString=`postgresql://postgres@127.0.0.1:${port}/postgres`;
    for(let i=0;i<50;i++){try{const p=new Pool({connectionString});await p.query('SELECT 1');await p.end();
      return {connectionString,async stop(){execFileSync('docker',['rm','-f',name],{stdio:'ignore'});}};
    }catch{await new Promise((resolve)=>setTimeout(resolve,100));}}
    throw new Error('Disposable PostgreSQL unavailable');}}
function input(type,actor,payload,deps=[],options={}){return {physicalId:next(),logicalId:options.logicalId||next(),
  artifactType:type,version:options.version||1,parentPhysicalId:options.parentPhysicalId,
  responsibleActor:actor,createdAt:AT,dependencies:deps,evidence:options.evidence||[],payload};}
async function write(type,actor,payload,deps=[],options={}){
  return (await store.write(req,input(type,actor,payload,deps,options))).ref;}
async function delegation(specialist,operation,authority,output,inputRefs,targetRef){
  const d={id:next(),tenantId:'t1',missionId:'organic_mission',runtimeOwner:'amo',
    objectiveRef:objective,specialist,capability:'atlas.organic_collaboration',operation,authority,
    inputRefs,evidenceRefs:[evidence()],constraints:['editorial_standards:fixture','source_requirements:fixture'],
    expectedOutputType:output,requestedBy:'max',artifactTarget:targetRef
      ?{logicalId:targetRef.logicalId,version:targetRef.version}
      :{logicalId:next(),version:1}};
  d.idempotencyKey=fingerprint(d);await service.recordDelegation(req,d);return d;}
function cover(){return {status:'complete',reason:'Checked supplied snapshots',evidenceRefs:[evidence()]};}
async function fixture(){
  const e=evidence();
  const qualification=await write('atlas.organic_qualification','atlas',{
    objectiveRef:objective,ownedSiteId:'site',proposedDestination:'/guide',topic:'Guide',
    audience:'Buyers',primaryKeyword:'guide',supportingKeywords:[],intent:'informational',
    overlap:'none',competitiveGap:'gap',readerValue:'reader value',commercialRationale:'relevant',
    decision:'qualified',reasonCodes:['fit'],priority:'medium',evidenceReliability:'limited',unknowns:[],
    assessments:{keyword:{category:'keyword',state:'current',evidenceRefs:[e]}}},[objective],{evidence:[e]});
  const brief={qualificationRef:qualification,objectiveRef:objective,audience:'Buyers',topic:'Guide',
    primaryKeyword:'guide',supportingKeywords:{items:[],coverage:cover()},intent:'informational',
    competitiveGaps:{items:[],coverage:cover()},existingContentOverlap:'none',
    editorialAngle:'Useful guide',readerValue:'reader value',commercialRationale:'relevant',
    internalLinks:{items:[],coverage:cover()},proposedTitle:'A guide',
    proposedMetadata:{description:'Useful guide'},intendedSiteId:'site',intendedPath:'/guide',
    technicalConstraints:[],qualificationRationale:'Evidence supports fit',uncertainties:[],limitations:[]};
  const bdel=await delegation('atlas','prepare_paige_brief','draft','atlas.content_brief',[qualification]);
  const briefSaved=await service.makeBrief(req,{qualificationRef:qualification,brief,
    input:input('atlas.content_brief','atlas',brief,[],{logicalId:bdel.artifactTarget.logicalId}),delegation:bdel});
  const article={briefRef:briefSaved.ref,objectiveRef:objective,title:'A guide',body:'The guide!!',
    headings:[{level:1,text:'A guide'}],metadata:{title:'A guide',description:'Useful guide',
      canonicalUrl:'https://example.test/guide'},sourceRefs:[e],internalLinks:[],
    unresolvedClaims:[],editorialLimitations:[],completion:'complete',siteId:'site',
    publicationPath:'/guide',canonicalUrl:'https://example.test/guide'};
  const pdel=await delegation('paige','draft_article','draft','paige.article_draft',[briefSaved.ref]);
  const draft=await service.recordDraft(req,{briefRef:briefSaved.ref,draft:article,
    input:input('paige.article_draft','paige',article,[],{logicalId:pdel.artifactTarget.logicalId}),delegation:pdel});
  const review={draftRef:draft.ref,briefRef:briefSaved.ref,assessment:'clear',
    evaluatedDimensions:REVIEW_DIMENSIONS.map((name)=>({name,conclusion:'No issue in supplied fixture',
      evidenceRefs:[e],unknowns:[]})),findings:[],limitations:[]};
  const rdel=await delegation('atlas','review_draft','recommend','atlas.seo_review',[draft.ref,briefSaved.ref]);
  const reviewed=await service.recordReview(req,{draftRef:draft.ref,briefRef:briefSaved.ref,review,
    input:input('atlas.seo_review','atlas',review,[],{logicalId:rdel.artifactTarget.logicalId}),delegation:rdel});
  const disposition={reviewRef:reviewed.ref,items:[]};
  const ddel=await delegation('paige','resolve_findings','draft','paige.finding_dispositions',[reviewed.ref]);
  const resolved=await service.recordDispositions(req,{reviewRef:reviewed.ref,dispositions:disposition,
    input:input('paige.finding_dispositions','paige',disposition,[],{logicalId:ddel.artifactTarget.logicalId}),delegation:ddel});
  return {qualification,briefSaved,draft,article,reviewed,review,resolved,rdel};
}
before(async()=>{
  server=await disposable();admin=new Pool({connectionString:server.connectionString});
  const root=path.join(__dirname,'..');
  await admin.query(fs.readFileSync(path.join(root,'migrations/2026-08-19-acquisition-mission-orchestration.sql'),'utf8'));
  await admin.query(fs.readFileSync(path.join(root,'migrations/2026-12-11-atlas-artifact-versions.sql'),'utf8'));
  await admin.query(`INSERT INTO acquisition_missions(id,tenant_id,stage,status,objective,priority,payload)
    VALUES('organic_mission','t1','plan','active','Grow','normal','{"runtimeOwner":"amo"}'::jsonb)`);
  await admin.query('CREATE ROLE atlas_organic_trusted LOGIN');
  await admin.query('GRANT atlas_review_decision_writer TO atlas_organic_trusted');
  await admin.query('GRANT SELECT ON acquisition_missions TO atlas_organic_trusted');
  await admin.query('GRANT SELECT,INSERT ON atlas_artifact_versions TO atlas_organic_trusted');
  pool=new Pool({connectionString:server.connectionString.replace('postgres@','atlas_organic_trusted@')});
  store=createStore(pool,context);journal=createOfflineJournal();
  objective=await write('max.objective','max',{objective:'Grow'});
  service=createService({store,journal,resolveMaxContext:(r,op)=>context(r,op),
    resolveSpecialistContext:(r,name,op)=>({...context(r,op),principalId:name}),
    resolveApprovalContext:(r,op)=>context(r,op),resolveReviewContext:(r,op)=>context(r,op),now:()=>AT,
    resolveEvidence:async(id)=>evidenceCatalog.get(id),
    checkLinkAndDestination:async(article)=>({status:'validated',evidenceRefs:[evidence()],
      internalLinkPlan:article.internalLinks.map((l)=>({targetUrl:l.href,context:l.anchor,status:'validated'}))}),
    checkEvidenceFreshness:async()=>allowFresh});
  carry=createCarryService({store,resolveMaxContext:()=>({...context(req,'review.applicability.decide'),
    authorizationRef:'max:review-authority'}),resolveEvidence:async(id)=>evidenceCatalog.get(id)});
});
after(async()=>{await pool?.end();await admin?.end();await server?.stop();});

test('qualified opportunity yields complete immutable Atlas brief and Paige draft',async()=>{
  const f=await fixture();assert.equal(f.briefSaved.ref.artifactType,'atlas.content_brief');
  assert.equal(f.draft.ref.artifactType,'paige.article_draft');
  assert.equal((await store.read(req,f.draft.ref.physicalId)).content.payload.body,'The guide!!');
});
test('incomplete brief and incomplete coverage block Paige delegation',async()=>{
  const f=await fixture();const bad=structuredClone(f.briefSaved.content.payload);
  bad.internalLinks.coverage.status='not_performed';
  assert.throws(()=>validateBrief(bad,{ref:f.qualification,payload:{...bad,proposedDestination:'/guide'}},
    {ref:objective},{tenantId:'t1',missionId:'organic_mission',ownedSiteId:'site'}),/incomplete/);
});
test('exact review binding and inspected review model',async()=>{
  const f=await fixture();const pkg=await service.sealPackage(req,{articleRef:f.draft.ref,
    reviewRef:f.reviewed.ref,dispositionsRef:f.resolved.ref,
    input:input('atlas.publication_package','max',{})});
  const model=await service.reviewModel(req,{packageRef:pkg.ref});
  assert.equal(model.article.body,'The guide!!');
  assert.equal(model.review.draftRef.digest,f.draft.ref.digest);
  assert.match(model.consequence,/does not publish/);
});
test('approval is separate from handoff and has no publisher effect',async()=>{
  const f=await fixture();const pkg=await service.sealPackage(req,{articleRef:f.draft.ref,
    reviewRef:f.reviewed.ref,dispositionsRef:f.resolved.ref,
    input:input('atlas.publication_package','max',{})});
  const approved=await service.decide(req,{packageRef:pkg.ref,decision:'approved_for_internal_handoff',
    input:input('max.approval_decision','max',{})});
  assert.equal(approved.content.payload.expectedPackageDigest,pkg.ref.digest);
  assert.equal((await service.state(req)).organicState,'approved_for_handoff');
  assert.equal(journal.history('t1','organic_mission').filter((e)=>e.kind==='handoff_recorded').length,0);
  const handoff=await service.handoff(req,{packageRef:pkg.ref,approvalRef:approved.ref});
  assert.equal(handoff.resultOrDecision,'internal_handoff_only');
  const durable=(await store.read(req,handoff.auditRef.physicalId)).content.payload;
  assert.equal(durable.kind,'handoff_recorded');
  assert.equal(JSON.parse(durable.journalEvent).approvalEventId,`approval:${approved.ref.physicalId}`);
  assert.equal((await service.state(req)).organicState,'internal_handoff_recorded');
  assert.equal(journal.history('t1','organic_mission').filter((e)=>e.kind==='handoff_recorded').length,1);
});
test('stale evidence blocks package without fetching a replacement',async()=>{
  const f=await fixture();allowFresh=false;
  try{await assert.rejects(service.sealPackage(req,{articleRef:f.draft.ref,reviewRef:f.reviewed.ref,
    dispositionsRef:f.resolved.ref,input:input('atlas.publication_package','max',{})}),/evidence_stale_or_conflicted/);}
  finally{allowFresh=true;}
  const blocked=journal.history('t1','organic_mission').at(-1);
  assert.equal(blocked.kind,'final_package_blocked');
  assert.equal((await service.state(req)).organicState,'final_package_blocked');
});
test('blocking dispute remains durable but cannot seal package',async()=>{
  const f=await fixture();const finding={id:next(),reviewedDraftRef:f.draft.ref,component:'body',
    requirement:'Source-backed claim',evidenceRefs:[evidence()],severity:'blocking',reasonCode:'claim',
    explanation:'Unsupported',recommendedRemedy:'Add evidence',resolutionCriterion:'Evidence'};
  const review={...f.review,assessment:'blocking',findings:[finding]};
  const reviewRef=await write('atlas.seo_review','atlas',review,[f.draft.ref,f.briefSaved.ref]);
  const disposition={reviewRef,items:[{findingId:finding.id,reviewedDraftRef:f.draft.ref,
    decision:'declined',rationale:'Editorial disagreement',actor:'paige',decidedAt:AT,
    remainingUncertainty:['Source remains disputed']}]};
  const ddel=await delegation('paige','resolve_findings','draft','paige.finding_dispositions',[reviewRef]);
  const dispRef=(await service.recordDispositions(req,{reviewRef,dispositions:disposition,
    input:input('paige.finding_dispositions','paige',disposition,[],
      {logicalId:ddel.artifactTarget.logicalId}),delegation:ddel})).ref;
  await assert.rejects(service.sealPackage(req,{articleRef:f.draft.ref,reviewRef,
    dispositionsRef:dispRef,input:input('atlas.publication_package','max',{})}),/blocking_finding_unresolved/);
  assert.equal((await store.read(req,dispRef.physicalId)).content.payload.items[0].decision,'declined');
});
test('Paige may decline an advisory finding with attributable reasoning',async()=>{
  const f=await fixture();const finding={id:next(),reviewedDraftRef:f.draft.ref,component:'title',
    requirement:'Optional phrasing',evidenceRefs:[evidence()],severity:'advisory',reasonCode:'wording',
    explanation:'A variant may help',recommendedRemedy:'Consider alternate wording',
    resolutionCriterion:'Editorial decision recorded'};
  const review={...f.review,assessment:'advisory_only',findings:[finding]};
  const reviewRef=await write('atlas.seo_review','atlas',review,[f.draft.ref,f.briefSaved.ref]);
  const dispositions={reviewRef,items:[{findingId:finding.id,reviewedDraftRef:f.draft.ref,
    decision:'declined',rationale:'The current title follows client voice',actor:'paige',
    decidedAt:AT,remainingUncertainty:[]}]};
  const ddel=await delegation('paige','resolve_findings','draft','paige.finding_dispositions',[reviewRef]);
  const saved=await service.recordDispositions(req,{reviewRef,dispositions,
    input:input('paige.finding_dispositions','paige',dispositions,[],
      {logicalId:ddel.artifactTarget.logicalId}),delegation:ddel});
  assert.equal(saved.content.payload.items[0].actor,'paige');
  assert.equal(saved.content.payload.items[0].decision,'declined');
});
test('partial draft never becomes reviewable',async()=>{
  const f=await fixture();const partial={...f.article,completion:'partial'};
  const del=await delegation('paige','draft_article','draft','paige.article_draft',[f.briefSaved.ref]);
  const saved=await service.recordDraft(req,{briefRef:f.briefSaved.ref,draft:partial,
    input:input('paige.article_draft','paige',partial,[],{logicalId:del.artifactTarget.logicalId}),delegation:del});
  assert.equal(saved.content.payload.completion,'partial');
  const rdel=await delegation('atlas','review_draft','recommend','atlas.seo_review',[saved.ref,f.briefSaved.ref]);
  await assert.rejects(service.recordReview(req,{draftRef:saved.ref,briefRef:f.briefSaved.ref,
    review:f.review,input:input('atlas.seo_review','atlas',f.review,[],{logicalId:rdel.artifactTarget.logicalId}),delegation:rdel}),/draft_not_reviewable/);
});
test('changed article and metadata invalidate package while history survives',async()=>{
  const f=await fixture();const pkg=await service.sealPackage(req,{articleRef:f.draft.ref,
    reviewRef:f.reviewed.ref,dispositionsRef:f.resolved.ref,input:input('atlas.publication_package','max',{})});
  const revised=await write('paige.article_draft','paige',{...f.article,body:'A changed claim',
    metadata:{...f.article.metadata,description:'Changed'}},[f.briefSaved.ref,objective],
    {logicalId:f.draft.ref.logicalId,version:2,parentPhysicalId:f.draft.ref.physicalId});
  assert.equal((await store.packageApplicability(req,pkg.ref.physicalId)).applicable,false);
  assert.equal((await store.read(req,f.draft.ref.physicalId)).content.payload.body,'The guide!!');
  assert.equal(revised.version,2);
});
test('material and uncertain revisions require fresh review',async()=>{
  const f=await fixture();const revised=await write('paige.article_draft','paige',{...f.article,body:'Different claim'},
    [f.briefSaved.ref,objective],{logicalId:f.draft.ref.logicalId,version:2,parentPhysicalId:f.draft.ref.physicalId});
  const current=await store.read(req,revised.physicalId);const old=await store.read(req,f.draft.ref.physicalId);
  const review=await store.read(req,f.reviewed.ref.physicalId);
  assert.equal(revisionDecision({...old,payload:old.content.payload},{...current,payload:current.content.payload},
    {...review,payload:review.content.payload},'uncertain').requiresFreshReview,true);
  assert.equal(revisionDecision({...old,payload:old.content.payload},{...current,payload:current.content.payload},
    {...review,payload:review.content.payload},'material').requiresFreshReview,true);
});
test('validated cosmetic successor seals a carry-forward package without rewriting review',async()=>{
  const f=await fixture();const revised=await write('paige.article_draft','paige',
    {...f.article,body:'The guide!'},[f.briefSaved.ref,objective],
    {logicalId:f.draft.ref.logicalId,version:2,parentPhysicalId:f.draft.ref.physicalId});
  const revisedRow=await store.read(req,revised.physicalId);
  const diff=compare(f.article,revisedRow.content.payload,f.draft.ref.digest,revised.digest);
  const carried=await carry.decide(req,{originalDraftRef:f.draft.ref,previousDraftRef:f.draft.ref,
    revisedDraftRef:revised,reviewRef:f.reviewed.ref,classification:'cosmetic',
    stepDiff:diff,cumulativeDiff:diff,decisionId:next(),authorizationRef:'max:review-authority',
    nonmaterialRationale:'Duplicate punctuation only',decidedAt:AT,evidenceRefs:[evidence()]});
  const pkg=await service.sealPackage(req,{articleRef:revised,reviewRef:f.reviewed.ref,
    dispositionsRef:f.resolved.ref,applicabilityRef:carried.ref,
    input:input('atlas.publication_package','max',{})});
  assert.equal(pkg.content.dependencies.find((r)=>r.role==='review_applicability').digest,carried.ref.digest);
  assert.equal((await store.read(req,f.reviewed.ref.physicalId)).content.payload.draftRef.digest,
    f.draft.ref.digest);
});
test('foreign references and wrong digest fail before review or package',async()=>{
  const f=await fixture();await assert.rejects(service.sealPackage(req,{articleRef:{...f.draft.ref,tenantId:'other'},
    reviewRef:f.reviewed.ref,dispositionsRef:f.resolved.ref,input:input('atlas.publication_package','max',{})}),
  /reference_scope_or_type_invalid/);
  await assert.rejects(service.sealPackage(req,{articleRef:{...f.draft.ref,digest:'sha256:'+'0'.repeat(64)},
    reviewRef:f.reviewed.ref,dispositionsRef:f.resolved.ref,input:input('atlas.publication_package','max',{})}),
  /artifact_readback_mismatch/);
});
test('wrong mission and unauthorized review access fail closed',async()=>{
  const f=await fixture();const pkg=await service.sealPackage(req,{articleRef:f.draft.ref,
    reviewRef:f.reviewed.ref,dispositionsRef:f.resolved.ref,
    input:input('atlas.publication_package','max',{})});
  await assert.rejects(service.reviewModel(req,{packageRef:{...pkg.ref,missionId:'other'}}),
    /reference_scope_or_type_invalid/);
  const denied=createService({store,journal,resolveMaxContext:(r,op)=>context(r,op),
    resolveSpecialistContext:(r,name,op)=>({...context(r,op),principalId:name}),
    resolveApprovalContext:(r,op)=>context(r,op),resolveReviewContext:()=>({tenantId:'t1',
      missionId:'organic_mission',runtimeOwner:'amo',permissions:[]}),now:()=>AT,
    resolveEvidence:async(id)=>evidenceCatalog.get(id),
    checkEvidenceFreshness:async()=>true,checkLinkAndDestination:async()=>({status:'validated',
      evidenceRefs:[],internalLinkPlan:[]})});
  await assert.rejects(denied.reviewModel(req,{packageRef:pkg.ref}),/review_authority_required/);
});
test('changed approved article makes prior approval inapplicable',async()=>{
  const f=await fixture();const pkg=await service.sealPackage(req,{articleRef:f.draft.ref,
    reviewRef:f.reviewed.ref,dispositionsRef:f.resolved.ref,
    input:input('atlas.publication_package','max',{})});
  const approved=await service.decide(req,{packageRef:pkg.ref,decision:'approved_for_internal_handoff',
    input:input('max.approval_decision','max',{})});
  await write('paige.article_draft','paige',{...f.article,body:'Another article version'},
    [f.briefSaved.ref,objective],{logicalId:f.draft.ref.logicalId,version:2,
      parentPhysicalId:f.draft.ref.physicalId});
  assert.equal((await store.packageApplicability(req,pkg.ref.physicalId)).applicable,false);
  assert.equal((await store.read(req,approved.ref.physicalId)).content.payload.decision,
    'approved_for_internal_handoff');
  await assert.rejects(service.handoff(req,{packageRef:pkg.ref,approvalRef:approved.ref}),
    /package_invalidated/);
});
test('duplicate delegation replays and changed input conflicts',async()=>{
  const d=await delegation('atlas','prepare_paige_brief','draft','atlas.content_brief',[objective]);
  assert.equal((await service.recordDelegation(req,d)).replay,true);
  await assert.rejects(service.recordDelegation(req,{...d,idempotencyKey:'sha256:'+'0'.repeat(64)}),
    /idempotency_mismatch/);
});
test('specialist cannot substitute an unrequested artifact target',async()=>{
  const f=await fixture();const d=await delegation('paige','draft_article','draft','paige.article_draft',
    [f.briefSaved.ref]);
  await assert.rejects(service.recordDraft(req,{briefRef:f.briefSaved.ref,draft:f.article,
    input:input('paige.article_draft','paige',f.article),delegation:d}),/output_target_mismatch/);
});
test('supplied source reference must match the authorized evidence record',async()=>{
  const f=await fixture();const changed={...f.article,
    sourceRefs:[{...f.article.sourceRefs[0],sourceUrlOrAuthorizedRef:'fixture://forged'}]};
  const d=await delegation('paige','draft_article','draft','paige.article_draft',[f.briefSaved.ref]);
  await assert.rejects(service.recordDraft(req,{briefRef:f.briefSaved.ref,draft:changed,
    input:input('paige.article_draft','paige',changed,[],{logicalId:d.artifactTarget.logicalId}),
    delegation:d}),/evidence_readback_mismatch/);
});
test('specialist result cannot advance mission without Max evaluation',async()=>{
  const f=await fixture();const d=await delegation('atlas','qualify_organic_opportunity',
    'recommend','atlas.organic_qualification',[objective],f.qualification);
  const result={id:next(),delegationId:d.id,tenantId:'t1',missionId:'organic_mission',
    specialist:'atlas',capability:d.capability,operation:d.operation,status:'completed',
    outputRefs:[f.qualification],evidenceRefs:[evidence()],established:['qualified'],unknowns:[],blockingReasons:[]};
  await service.recordResult(req,d,result);
  assert.equal(journal.state('t1','organic_mission').missionState,'unknown');
  assert.equal((await service.state(req)).organicState,'unknown');
  const evaluation=await service.evaluateResult(req,d,result);
  assert.equal(evaluation.acceptedForDecision,true);
  await assert.rejects(service.transition(req,{from:'draft_received',to:'seo_review_requested',evaluation,
    authorizationRef:'max:fixture'}),/transition_invalid/);
  await service.transition(req,{from:'unknown',to:'opportunity_qualified',evaluation,
    authorizationRef:'max:fixture',relatedRefs:[f.qualification]});
  assert.equal(journal.state('t1','organic_mission').missionState,'opportunity_qualified');
});
test('interrupted delegation preserves last durable event',async()=>{
  const d=await delegation('paige','draft_article','draft','paige.article_draft',[objective]);
  const last=journal.state('t1','organic_mission');
  assert.equal(last.lastDurableKind,'delegation_created');
  assert.equal(last.history.at(-1).delegationId,d.id);
});
test('approval and handoff produce zero provider, publishing, queue, send or spend calls',async()=>{
  const originalFetch=global.fetch,originalGet=axios.get,originalPost=axios.post;
  let externalCalls=0;
  global.fetch=()=>{externalCalls++;throw new Error('external call denied');};
  axios.get=()=>{externalCalls++;throw new Error('external call denied');};
  axios.post=()=>{externalCalls++;throw new Error('external call denied');};
  try{
    const f=await fixture();const pkg=await service.sealPackage(req,{articleRef:f.draft.ref,
      reviewRef:f.reviewed.ref,dispositionsRef:f.resolved.ref,
      input:input('atlas.publication_package','max',{})});
    const approval=await service.decide(req,{packageRef:pkg.ref,
      decision:'approved_for_internal_handoff',input:input('max.approval_decision','max',{})});
    await service.handoff(req,{packageRef:pkg.ref,approvalRef:approval.ref});
    assert.equal(externalCalls,0);
    const source=fs.readFileSync(path.join(__dirname,'../services/atlasOrganicCollaboration.js'),'utf8');
    assert.doesNotMatch(source,/require\(['"][^'"]*(?:paigeAgent|blogPublisher|publishPipeline|outboundQueue|sendEmail|github)[^'"]*['"]\)/i);
  }finally{global.fetch=originalFetch;axios.get=originalGet;axios.post=originalPost;}
});
