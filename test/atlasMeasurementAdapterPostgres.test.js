'use strict';
const {test,before,after}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const {randomUUID}=require('node:crypto');
const {execFileSync}=require('node:child_process');
const {Pool}=require('pg');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
const {createStore}=require('../services/atlasArtifactStore');
const boundary=require('../services/atlasPhase1Boundary');
const {createAdapter,digestSnapshot}=require('../services/atlasMeasurementAdapter');
const measurement=require('../services/atlasMeasurement');
const AT='2026-12-11T00:00:00.000Z';
let pg,pool,store,adapter,journal,objective,subject,seq=0,allowed=true;
const results=new Map(),catalog=new Map(),request={session:'max'};
const next=()=>`measure_${++seq}`;
async function disposable(){try{return await startDisposablePostgres('atlas-measurement-pg-');}
  catch(error){if(!/initdb and pg_ctl are required/.test(error.message))throw error;
    const name=`atlas-measurement-test-${randomUUID()}`;
    execFileSync('docker',['run','-d','--rm','--name',name,'-e','POSTGRES_HOST_AUTH_METHOD=trust',
      '-p','127.0.0.1::5432','postgres:16'],{stdio:'ignore'});
    const port=Number(execFileSync('docker',['port',name,'5432'],{encoding:'utf8'}).trim().split(':').at(-1));
    const connectionString=`postgresql://postgres@127.0.0.1:${port}/postgres`;
    for(let i=0;i<50;i++){try{const p=new Pool({connectionString});await p.query('SELECT 1');await p.end();
      return {connectionString,async stop(){execFileSync('docker',['rm','-f',name],{stdio:'ignore'});}};
    }catch{await new Promise((resolve)=>setTimeout(resolve,100));}}
    throw new Error('Disposable PostgreSQL unavailable');}}
const ev=()=>{const e={tenantId:'t1',missionId:'measure_mission',evidenceId:next(),claimId:next(),
  sourceType:'offline',sourceUrlOrAuthorizedRef:'fixture://measure',observedAt:AT,recordedAt:AT,
  classification:'observed',checkProvenance:'independently_checked',limitations:[]};
  catalog.set(e.evidenceId,structuredClone(e));return e;};
const ctx=(operation)=>allowed?{tenantId:'t1',missionId:'measure_mission',runtimeOwner:'amo',
  principalId:'max',authorized:true,objective:'Grow',objectiveRef:objective,
  permissions:[operation,'artifact.write','artifact.read'],authorizedSourceRefs:['fixture://measure'],
  authorizedMethods:['supplied_offline_snapshot'],authorizedIndexingSources:[]}:null;
async function write(type,actor,payload,deps=[],evidence=[]){return (await store.write(request,{
  physicalId:next(),logicalId:next(),artifactType:type,version:1,createdAt:AT,
  responsibleActor:actor,dependencies:deps,evidence,payload})).ref;}
function make(operation,inputRefs,snapshot,outputType,specialist='rex',authority='observe'){
  const id=next();const s={tenantId:'t1',missionId:'measure_mission',delegationId:id,
    authorizedSourceRef:'fixture://measure',method:'supplied_offline_snapshot',
    observedAt:AT,recordedAt:AT,evidenceRefs:[],...snapshot};
  const d={id,tenantId:'t1',missionId:'measure_mission',runtimeOwner:'amo',objectiveRef:objective,
    specialist,capability:'atlas.offline_measurement',operation,authority,inputRefs,evidenceRefs:[],
    constraints:[`source:${s.authorizedSourceRef}`,`snapshot:${digestSnapshot(s)}`],
    expectedOutputType:outputType,requestedBy:'max',requestedAt:AT,
    artifactTarget:{logicalId:next(),version:1}};
  d.idempotencyKey=boundary.fingerprint(d);return {d,s};}
before(async()=>{pg=await disposable();
  pool=new Pool({connectionString:pg.connectionString});
  const root=path.join(__dirname,'..');
  await pool.query(fs.readFileSync(path.join(root,'migrations/2026-08-19-acquisition-mission-orchestration.sql'),'utf8'));
  await pool.query(fs.readFileSync(path.join(root,'migrations/2026-12-11-atlas-artifact-versions.sql'),'utf8'));
  await pool.query(`INSERT INTO acquisition_missions(id,tenant_id,stage,status,objective,priority,payload)
    VALUES('measure_mission','t1','plan','active','Grow','normal','{"runtimeOwner":"amo"}'::jsonb)`);
  store=createStore(pool,(r,o)=>r.session==='max'?ctx(o):null);
  objective=await write('max.objective','max',{objective:'Grow'});
  subject=await write('atlas.evidence','atlas',{claim:'Reported published page'});
  journal=boundary.createOfflineJournal();
  adapter=createAdapter({artifactStore:store,journal,resultStore:{
    async reserve(id,key){const prior=results.get(id);if(prior&&prior.key!==key)
      throw new Error('input_conflict');if(!prior)results.set(id,{key,result:null});return results.get(id);},
    async complete(id,key,result){const prior=results.get(id);if(prior.key!==key)
      throw new Error('input_conflict');if(prior.result)return prior.result;
      results.set(id,{key,result});return result;}},
    resolveContext:(r,o)=>r.session==='max'?ctx(o):null,
    resolveEvidence:async(id)=>catalog.get(id)});
});
after(async()=>{await pool?.end();await pg?.stop();});

test('22 duplicate Rex delegation replays exact immutable result and changed input conflicts',async()=>{
  const e=ev();const {d,s}=make('measure_organic_outcomes',[objective,subject],{
    subjectRef:subject,measuredSubjectRef:subject,kind:'organic',canonicalPageOrTarget:'https://site.test/a',
    sourceDefinition:'fixture sessions',sourceCoverage:'partial',
    period:{start:'2026-12-01T00:00:00.000Z',end:AT,timezone:'UTC',sourceWindowDefinition:'calendar_days'},
    metrics:{sessions:{state:'measured_zero',value:0,unit:'count',definitionId:'sessions',
      period:{start:'2026-12-01T00:00:00.000Z',end:AT,timezone:'UTC',sourceWindowDefinition:'calendar_days'},
      sourceRefs:[e]}},evidenceRefs:[e]},'rex.outcome_observation');
  const first=await adapter.run(request,d,s);assert.equal(first.status,'completed');
  const again=await adapter.run(request,d,s);assert.equal(again.replay,true);
  const saved=await store.read(request,first.outputRefs[0].physicalId);
  assert.equal(saved.ref.digest,first.outputRefs[0].digest);
  assert.equal(saved.content.payload.sessions.state,'measured_zero');
  const evaluation=boundary.evaluate(d,first,ctx('delegate'),(r)=>
    r.physicalId===saved.ref.physicalId?saved.ref:null);
  assert.equal(evaluation.acceptedForDecision,true);assert.equal(evaluation.transition,null);
  assert.equal(journal.state('t1','measure_mission').lastDurableKind,'result_recorded');
  journal.append({id:next(),kind:'evaluation_recorded',actor:'max',tenantId:'t1',
    missionId:'measure_mission',at:AT,relatedRefs:first.outputRefs,
    delegationId:d.id,resultId:first.id,acceptedForDecision:evaluation.acceptedForDecision,
    reason:evaluation.reason});
  assert.equal(journal.state('t1','measure_mission').lastDurableKind,'evaluation_recorded');
  await assert.rejects(adapter.run(request,d,{...s,sourceCoverage:'complete'}),/snapshot_digest_mismatch/);
  const changedSnapshot={...s,sourceCoverage:'complete'};
  const changedDelegation={...d,constraints:[`source:${s.authorizedSourceRef}`,
    `snapshot:${digestSnapshot(changedSnapshot)}`]};
  changedDelegation.idempotencyKey=boundary.fingerprint(changedDelegation);
  await assert.rejects(adapter.run(request,changedDelegation,changedSnapshot),/event_replay_conflict/);
});
test('23 interrupted verification has no invented completion',async()=>{
  const period={start:'2026-12-01T00:00:00.000Z',end:AT,timezone:'UTC',sourceWindowDefinition:'days'};
  const {d,s}=make('measure_organic_outcomes',[objective,subject],{
    subjectRef:subject,measuredSubjectRef:subject,kind:'organic',
    canonicalPageOrTarget:'https://site.test/a',sourceDefinition:'fixture',sourceCoverage:'partial',
    period,metrics:{sessions:{state:'measured_nonzero',value:-1,unit:'count',period,
      definitionId:'sessions',sourceRefs:[ev()]}}},'rex.outcome_observation');
  await assert.rejects(adapter.run(request,d,s),/metric_value_invalid/);
  const history=journal.history('t1','measure_mission').filter((e)=>e.delegationId===d.id);
  assert.equal(history.length,1);assert.equal(history[0].kind,'delegation_created');
  assert.equal(journal.state('t1','measure_mission').lastDurableKind,'delegation_created');
});
test('24-25 cross-tenant and cross-mission measurement refs fail closed',async()=>{
  for(const change of [{tenantId:'t2'},{missionId:'other'}]){
    const wrong={...subject,...change};const {d,s}=make('measure_organic_outcomes',[objective,wrong],{
      subjectRef:wrong,measuredSubjectRef:wrong,kind:'organic',canonicalPageOrTarget:'https://site.test/a',
      sourceDefinition:'fixture',sourceCoverage:'partial',
      period:{start:'2026-12-01T00:00:00.000Z',end:AT,timezone:'UTC',sourceWindowDefinition:'days'}},
    'rex.outcome_observation');
    await assert.rejects(adapter.run(request,d,s),/scope_invalid/);
  }
});
test('Max authorization, source policy, and supplied evidence are required',async()=>{
  const {d,s}=make('measure_organic_outcomes',[objective,subject],{
    subjectRef:subject,measuredSubjectRef:subject,kind:'organic',canonicalPageOrTarget:'https://site.test/a',
    sourceDefinition:'fixture',sourceCoverage:'partial',
    period:{start:'2026-12-01T00:00:00.000Z',end:AT,timezone:'UTC',sourceWindowDefinition:'days'}},
  'rex.outcome_observation');
  allowed=false;await assert.rejects(adapter.run(request,d,s),/authorization_required/);allowed=true;
  await assert.rejects(adapter.run(request,d,{...s,authorizedSourceRef:'fixture://foreign'}),/source_not_authorized/);
  const forged={...s,method:'live_provider'};
  await assert.rejects(adapter.run(request,d,forged),/method_not_authorized/);
});
test('Atlas page, link, visibility and learning artifacts persist with exact refs and dated review model',async()=>{
  const e=ev();
  const qualification=await write('atlas.organic_qualification','atlas',{
    objectiveRef:objective,ownedSiteId:'site',proposedDestination:'/a',topic:'Guide',audience:'Buyers',
    primaryKeyword:'guide',supportingKeywords:[],intent:'informational',overlap:'none',
    competitiveGap:'reader value',readerValue:'Useful',commercialRationale:'Relevant',
    decision:'qualified',reasonCodes:['reader_value'],priority:'normal',
    evidenceReliability:'sourced',unknowns:[]},[objective],[e]);
  const coverage={status:'complete',reason:'Checked',evidenceRefs:[e]};
  const brief=await write('atlas.content_brief','atlas',{
    qualificationRef:qualification,objectiveRef:objective,audience:'Buyers',topic:'Guide',
    primaryKeyword:'guide',supportingKeywords:{items:[],coverage},intent:'informational',
    competitiveGaps:{items:[],coverage},existingContentOverlap:'none',editorialAngle:'Helpful',
    readerValue:'Useful',commercialRationale:'Relevant',internalLinks:{items:[],coverage},
    proposedTitle:'Guide',proposedMetadata:{description:'Helpful'},intendedSiteId:'site',
    intendedPath:'/a',technicalConstraints:[],qualificationRationale:'Sourced',
    uncertainties:[],limitations:[]},[qualification,objective],[e]);
  const article=await write('paige.article_draft','paige',{
    briefRef:brief,objectiveRef:objective,title:'Guide',body:'A helpful article.',headings:[{level:1,text:'Guide'}],
    metadata:{title:'Guide',description:'Helpful'},sourceRefs:[e],internalLinks:[],
    unresolvedClaims:[],editorialLimitations:[],completion:'complete'},[brief,objective],[e]);
  const publicationClaim=await write('max.external_result_claim','max',{
    kind:'organic_publication',subjectRef:article,claimedUrl:'https://site.test/a',
    reportedAt:AT,reporter:'fixture operator',sourceEvidenceRefs:[e],limitations:['Not checked']},[article],[e]);
  const h=ev();const page=make('verify_organic_page',[objective,article,publicationClaim],{
    subjectRef:article,articleRef:article,publicationClaimRef:publicationClaim,
    reportedUrl:'https://site.test/a',intendedCanonical:'https://site.test/a',
    checkProvenance:'independently_checked',claimEvidenceIds:{http:[h.evidenceId]},evidenceRefs:[h],
    observation:{httpStatus:200,noindex:false,declaredCanonical:'https://site.test/a'}},
  'atlas.organic_page_verification','atlas');
  const pageResult=await adapter.run(request,page.d,page.s);
  const pageRef=pageResult.outputRefs[0];
  const savedPage=await store.read(request,pageRef.physicalId);
  assert.equal(savedPage.content.payload.accessibility.verdict,'confirmed');
  assert.equal(savedPage.content.payload.indexing.verdict,'unknown');
  const visible=make('observe_search_visibility',[objective,pageRef],{
    subjectRef:pageRef,pageRef,queryOrCluster:'guide',sourceDefinition:'sample',
    comparabilityKey:'query-device',period:{start:'2026-12-01T00:00:00.000Z',end:AT,
      timezone:'UTC',sourceWindowDefinition:'calendar_days'},evidenceRefs:[ev()]},
  'atlas.search_visibility_observation','atlas');
  const visibilityResult=await adapter.run(request,visible.d,visible.s);
  const placement=await write('atlas.publication_qualification','atlas',{
    objectiveRef:objective,publicationUrl:'https://pub.test',sectionUrl:'https://pub.test/resources',
    publicationAudience:'Buyers',topicalFit:'relevant',audienceFit:'relevant',
    proposedContribution:'Resource',targetUrl:'https://site.test/a',destinationRationale:'Useful',
    commercialRationale:'Relevant',editorialControlEvidence:[e],editorialPolicies:[],
    paymentTerms:'unpaid_observed',spamChecks:['no scheme observed'],conflictAssessment:'none',
    decision:'qualified',reasonCodes:['legitimate'],priority:'normal',evidenceReliability:'sourced',
    unknowns:[],limitations:[]},[objective],[e]);
  const claim=await write('max.external_result_claim','max',{
    kind:'earned_placement',subjectRef:placement,claimedUrl:'https://pub.test/resources',
    reportedAt:AT,reporter:'fixture operator',sourceEvidenceRefs:[e],limitations:['Not checked']},
  [placement],[e]);
  const l=ev(),target=ev();
  const link=make('verify_earned_link',[objective,placement,claim],{
    subjectRef:placement,qualificationRef:placement,placementClaimRef:claim,
    claimedSourceUrl:'https://pub.test/resources',intendedTargetUrl:'https://site.test/a',
    checkProvenance:'independently_checked',claimEvidenceIds:{link:[l.evidenceId],target:[target.evidenceId]},
    evidenceRefs:[l,target],observation:{sourceAvailable:true,linkPresent:true,
      actualTargetUrl:'https://site.test/a',relAttributes:['nofollow']}},
  'atlas.earned_link_verification','atlas');
  const linkResult=await adapter.run(request,link.d,link.s);
  const savedLink=await store.read(request,linkResult.outputRefs[0].physicalId);
  assert.equal(savedLink.content.payload.targetCheck.verdict,'confirmed');
  assert.deepEqual(savedLink.content.payload.relAttributes,['nofollow']);
  const learning=make('recommend_seo_learning',[objective,pageRef,visibilityResult.outputRefs[0]],{
    subjectRef:objective,objectiveRef:objective,author:'atlas',level:'hypothesis',
    statement:'Check whether visibility improves',supportingRefs:[pageRef,visibilityResult.outputRefs[0]],
    contradictingRefs:[],alternativeExplanations:['Search scope'],confidence:'low',
    coverage:'partial',measurementPeriod:visible.s.period,attributionLimitations:['No traffic source'],
    evidenceRefs:[ev()]},'atlas.learning_recommendation','atlas','recommend');
  const learningResult=await adapter.run(request,learning.d,learning.s);
  const model=await measurement.reviewModel({store,request,verificationRef:pageRef,
    visibilityRefs:[visibilityResult.outputRefs[0]],learningRefs:[learningResult.outputRefs[0]]});
  assert.equal(model.kind,'organic');assert.equal(model.verification.checks.indexing.verdict,'unknown');
  assert.equal(model.learning[0].effect,'advisory_only');
  assert.equal(model.learningEvaluationStatus,'awaiting_max_evaluation');
  assert.equal(model.verification.observedAt,AT);
  assert.equal(model.visibility[0].metrics.position.state,'unknown');
});
