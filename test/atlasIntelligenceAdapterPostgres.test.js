'use strict';

const {test,before,after}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const {randomUUID}=require('node:crypto');
const {execFileSync}=require('node:child_process');
const {Pool}=require('pg');
const axios=require('axios');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
const artifacts=require('../services/atlasArtifactStore');
const boundary=require('../services/atlasPhase1Boundary');
const {createAdapter,snapshotDigest}=require('../services/atlasIntelligenceAdapter');
const {FRESHNESS_POLICY}=require('../services/atlasSeoIntelligence');
const root=path.join(__dirname,'..');
const base=fs.readFileSync(path.join(root,'migrations/2026-08-19-acquisition-mission-orchestration.sql'),'utf8');
const migration=fs.readFileSync(path.join(root,'migrations/2026-12-11-atlas-artifact-versions.sql'),'utf8');
const AT='2026-12-11T00:00:00.000Z';
let server,admin,app,store,adapter,adapterOptions,objective,sequence=0;
const reservation=new Map();
const evidenceCatalog=new Map();
const next=()=>`phase2_${++sequence}`;
function evidence(){const value={tenantId:'t1',missionId:'mission_phase2',evidenceId:next(),claimId:next(),
  sourceType:'fixture',sourceUrlOrAuthorizedRef:'fixture://source',observedAt:'2026-12-10T00:00:00.000Z',
  recordedAt:AT,classification:'observed',checkProvenance:'independently_checked',
  contextVersion:`${objective.physicalId}@${objective.version}:${objective.digest}`,limitations:[]};
  evidenceCatalog.set(value.evidenceId,structuredClone(value));return value;}
const fact=(value)=>({value,evidenceRefs:[evidence()]});
function snapshot(kind){
  const common={tenantId:'t1',missionId:'mission_phase2',kind};
  if(kind==='organic')return {...common,ownedSiteId:'site',proposedDestination:'/guide',topic:'Guide',
    audience:'Customers',readerTask:'choose service',commercialRationale:'Relevant',facts:{audienceFit:fact('yes'),
      objectiveFit:fact('yes'),destinationOwned:fact('yes'),searchIntent:fact('informational'),
      primaryKeyword:fact('service guide'),competitiveGap:fact('differentiated'),
      readerValue:fact('distinct'),commercialValue:fact('high'),technicalFeasible:fact('yes'),
      overlap:fact('none'),inventoryCoverage:fact('complete')},
    supportingKeywords:[{term:'guide',readerTask:'choose service',value:'supported',evidenceRefs:[evidence()]}],
    competitorPages:[{url:'https://comp.test',value:'observed',coverage:'partial',
      unansweredQuestions:['How?'],evidenceRefs:[evidence()]}]};
  if(kind==='technical')return {...common,ownedSiteId:'site',requestedUrl:'https://site.test/guide',
    httpStatus:200,html:'<title>Guide</title><meta name="description" content="Helpful"><link rel="canonical" href="https://site.test/guide">',
    robotsDirective:'allow',sitemapStatus:200,internalLinks:[],evidenceRefs:[evidence()]};
  return {...common,publicationUrl:'https://pub.test',sectionUrl:'https://pub.test/resources',
    publicationAudience:'Buyers',proposedContribution:'Guide',targetUrl:'https://site.test/guide',
    destinationRationale:'Reader fit',commercialRationale:'Qualified interest',
    facts:{topicalFit:fact('yes'),audienceFit:fact('yes'),editorialControl:fact('genuine'),
      paymentTerms:fact('unpaid_observed'),destinationFit:fact('yes'),contributionValue:fact('yes'),
      spamScheme:fact('none'),conflictOfInterest:fact('none')}};
}
function resultStore(rows=reservation){return {
  async reserve(id,key){const prior=rows.get(id);
    if(prior&&prior.key!==key)throw new Error('atlas_result_input_conflict');
    if(!prior)rows.set(id,{key,result:null});
    return rows.get(id);
  },
  async complete(id,key,result){const prior=rows.get(id);
    if(!prior||prior.key!==key)throw new Error('atlas_result_input_conflict');
    if(prior.result)return prior.result;
    rows.set(id,{key,result});return result;
  },
};}
function delegation(operation,kind,version=1,parentRef){
  const s=snapshot(kind);
  const delegationId=next();
  const type={organic:'atlas.organic_qualification',technical:'atlas.technical_seo_finding',
    earned_link:'atlas.publication_qualification'}[kind];
  const value={id:delegationId,tenantId:'t1',missionId:'mission_phase2',runtimeOwner:'amo',
    objectiveRef:objective,specialist:'atlas',capability:'atlas.seo_intelligence',operation,
    authority:kind==='technical'?'observe':'recommend',inputRefs:[objective,...(parentRef?[parentRef]:[])],
    evidenceRefs:[],constraints:[`snapshot:${snapshotDigest(s)}`],expectedOutputType:type,
    requestedBy:'max',requestedAt:AT,artifactTarget:{logicalId:parentRef?.logicalId||`atlas-intelligence-${delegationId}`,version,
      ...(parentRef?{parentRef}:{})}};
  return {value:{...value,idempotencyKey:boundary.fingerprint(value)},s};
}
async function start(){
  try{return await startDisposablePostgres('atlas-phase2-pg-');}
  catch(error){if(!/initdb and pg_ctl are required/.test(error.message))throw error;
    const name=`atlas-phase2-test-${randomUUID()}`;
    execFileSync('docker',['run','-d','--rm','--name',name,'-e','POSTGRES_HOST_AUTH_METHOD=trust',
      '-p','127.0.0.1::5432','postgres:16'],{stdio:'ignore'});
    const address=execFileSync('docker',['port',name,'5432'],{encoding:'utf8'}).trim();
    const port=Number(address.split(':').at(-1));
    const connectionString=`postgresql://postgres@127.0.0.1:${port}/postgres`;
    for(let i=0;i<50;i++){try{const p=new Pool({connectionString});await p.query('SELECT 1');await p.end();
      return {connectionString,async stop(){execFileSync('docker',['rm','-f',name],{stdio:'ignore'});}};
    }catch{await new Promise((resolve)=>setTimeout(resolve,100));}}
    execFileSync('docker',['rm','-f',name],{stdio:'ignore'});throw new Error('Disposable PostgreSQL unavailable');
  }
}
before(async()=>{
  server=await start();admin=new Pool({connectionString:server.connectionString});
  await admin.query(base);await admin.query(migration);
  await admin.query(`INSERT INTO acquisition_missions
    (id,tenant_id,stage,status,objective,priority,payload)
    VALUES ('mission_phase2','t1','plan','active','Grow','normal','{"runtimeOwner":"amo"}'::jsonb)`);
  await admin.query('CREATE ROLE atlas_phase2_app LOGIN');
  await admin.query('GRANT SELECT ON acquisition_missions TO atlas_phase2_app');
  await admin.query('GRANT SELECT, INSERT ON atlas_artifact_versions TO atlas_phase2_app');
  app=new Pool({connectionString:server.connectionString.replace('postgres@','atlas_phase2_app@')});
  const trusted=(request)=>request.session==='max-fixture'
    ?{tenantId:'t1',missionId:'mission_phase2',runtimeOwner:'amo',objective:'Grow',
      authorized:true,principalId:'max',permissions:['artifact.write','artifact.read','package.inspect']}:null;
  store=artifacts.createStore(app,trusted);
  objective=(await store.write({session:'max-fixture'},{physicalId:'phase2-objective',logicalId:'phase2-objective',
    artifactType:'max.objective',version:1,createdAt:AT,responsibleActor:'max',payload:{objective:'Grow'}})).ref;
  adapterOptions={artifactStore:store,resultStore:resultStore(),resolveContext:(request)=>
    request.session==='max-fixture'?{tenantId:'t1',missionId:'mission_phase2',runtimeOwner:'amo',
      principalId:'max',permissions:['delegate'],objectiveRef:objective,ownedSiteId:'site',
      contextVersions:{audience:`${objective.physicalId}@${objective.version}:${objective.digest}`,
        owned_site:`${objective.physicalId}@${objective.version}:${objective.digest}`},
      authorizedPaths:['/guide'],authorizedTargetUrls:['https://site.test/guide'],
      authorizedPublicationUrls:['https://pub.test'],authorizedSourceRefs:['fixture://source']}:null,
  resolveEvidence:async(id,context)=>context.tenantId==='t1'?evidenceCatalog.get(id):null,
  freshnessPolicy:FRESHNESS_POLICY};
  adapter=createAdapter(adapterOptions);
});
after(async()=>{await app?.end();await admin?.end();await server?.stop();});

test('three intelligence operations persist validated immutable artifacts and separate Max evaluation',async()=>{
  for(const [operation,kind] of [['qualify_organic_opportunity','organic'],
    ['review_technical_seo','technical'],['qualify_earned_link','earned_link']]){
    const {value,s}=delegation(operation,kind);
    const result=await adapter.run({session:'max-fixture'},value,s);
    assert.equal(result.status,'completed');assert.equal(result.replay,false);
    const saved=await store.read({session:'max-fixture'},result.outputRefs[0].physicalId);
    assert.equal(saved.ref.digest,result.outputRefs[0].digest);
    assert.equal(saved.content.payload.snapshotDigest,snapshotDigest(s));
    assert.equal(result.outputRefs[0].artifactType,value.expectedOutputType);
    const evaluation=boundary.evaluate(value,result,
      {tenantId:'t1',missionId:'mission_phase2',principalId:'max',runtimeOwner:'amo'},
      (ref)=>ref.physicalId===saved.ref.physicalId?saved.ref:null);
    assert.equal(evaluation.acceptedForDecision,true);
    assert.equal(evaluation.transition,null);
  }
});
test('identical input replays; changed supplied snapshot and changed delegation conflict',async()=>{
  const {value,s}=delegation('qualify_organic_opportunity','organic');
  const first=await adapter.run({session:'max-fixture'},value,s);
  const replay=await adapter.run({session:'max-fixture'},value,s);
  assert.equal(replay.replay,true);assert.deepEqual(replay.outputRefs,first.outputRefs);
  await assert.rejects(adapter.run({session:'max-fixture'},value,{...s,topic:'Changed'}),/snapshot_digest_mismatch/);
  const changedSnapshot={...s,topic:'Changed'};
  const changed={...value,constraints:[`snapshot:${snapshotDigest(changedSnapshot)}`]};
  changed.idempotencyKey=boundary.fingerprint(changed);
  await assert.rejects(adapter.run({session:'max-fixture'},changed,changedSnapshot),/input_conflict/);
});
test('concurrent identical delegation yields one exact artifact and result',async()=>{
  const {value,s}=delegation('qualify_earned_link','earned_link');
  const [first,second]=await Promise.all([
    adapter.run({session:'max-fixture'},value,s),adapter.run({session:'max-fixture'},value,s)]);
  assert.equal(first.id,second.id);
  assert.deepEqual(first.outputRefs,second.outputRefs);
  assert.deepEqual([first.replay,second.replay].sort(),[false,true]);
  const rows=(await app.query('SELECT count(*)::int n FROM atlas_artifact_versions WHERE physical_id=$1',
    [first.outputRefs[0].physicalId])).rows[0].n;
  assert.equal(rows,1);
});
test('artifact history suppresses replay after result-ledger loss and rejects changed input',async()=>{
  const {value,s}=delegation('qualify_organic_opportunity','organic');
  const first=await adapter.run({session:'max-fixture'},value,s);
  const restarted=createAdapter({...adapterOptions,resultStore:resultStore(new Map())});
  const replay=await restarted.run({session:'max-fixture'},value,s);
  assert.equal(replay.replay,true);assert.deepEqual(replay.outputRefs,first.outputRefs);
  const changedSnapshot={...s,topic:'Changed after restart'};
  const changed={...value,constraints:[`snapshot:${snapshotDigest(changedSnapshot)}`]};
  changed.idempotencyKey=boundary.fingerprint(changed);
  const restartedAgain=createAdapter({...adapterOptions,resultStore:resultStore(new Map())});
  await assert.rejects(restartedAgain.run({session:'max-fixture'},changed,changedSnapshot),/atlas_version_conflict/);
});
test('a changed investigation creates version two without overwriting version one',async()=>{
  const first=delegation('qualify_organic_opportunity','organic');
  const v1=await adapter.run({session:'max-fixture'},first.value,first.s);
  const parent=v1.outputRefs[0];
  const updated={...first.s,topic:'Revised guide',facts:{...first.s.facts,readerValue:fact('distinct')}};
  const second=delegation('qualify_organic_opportunity','organic');
  const d={...second.value,inputRefs:[objective,parent],
    constraints:[`snapshot:${snapshotDigest(updated)}`],
    artifactTarget:{logicalId:parent.logicalId,version:2,parentRef:parent}};
  d.idempotencyKey=boundary.fingerprint(d);
  const v2=await adapter.run({session:'max-fixture'},d,updated);
  assert.equal(v2.outputRefs[0].version,2);
  assert.equal(v2.outputRefs[0].parent.digest,parent.digest);
  assert.equal((await store.read({session:'max-fixture'},parent.physicalId)).content.payload.topic,'Guide');
  assert.equal((await store.read({session:'max-fixture'},v2.outputRefs[0].physicalId)).content.payload.topic,'Revised guide');
});
test('an evidence-free technical result remains partial and Max does not accept it',async()=>{
  const {value,s}=delegation('review_technical_seo','technical');
  const empty={...s,evidenceRefs:[]};
  const d={...value,constraints:[`snapshot:${snapshotDigest(empty)}`]};d.idempotencyKey=boundary.fingerprint(d);
  const result=await adapter.run({session:'max-fixture'},d,empty);
  assert.equal(result.status,'partial');
  const saved=await store.read({session:'max-fixture'},result.outputRefs[0].physicalId);
  const evaluation=boundary.evaluate(d,result,
    {tenantId:'t1',missionId:'mission_phase2',principalId:'max',runtimeOwner:'amo'},
    (ref)=>ref.physicalId===saved.ref.physicalId?saved.ref:null);
  assert.equal(evaluation.acceptedForDecision,false);assert.equal(evaluation.transition,null);
});
test('rejected and needs-review decisions persist with historical reasons',async()=>{
  const rejected=delegation('qualify_earned_link','earned_link');
  rejected.s.facts.paymentTerms=fact('paid');
  rejected.value.constraints=[`snapshot:${snapshotDigest(rejected.s)}`];
  rejected.value.idempotencyKey=boundary.fingerprint(rejected.value);
  const denied=await adapter.run({session:'max-fixture'},rejected.value,rejected.s);
  const deniedRow=await store.read({session:'max-fixture'},denied.outputRefs[0].physicalId);
  assert.equal(deniedRow.content.payload.decision,'rejected');
  assert.ok(deniedRow.content.payload.reasonCodes.includes('purchased_link'));
  const pending=delegation('qualify_organic_opportunity','organic');
  delete pending.s.facts.searchIntent;
  pending.value.constraints=[`snapshot:${snapshotDigest(pending.s)}`];
  pending.value.idempotencyKey=boundary.fingerprint(pending.value);
  const held=await adapter.run({session:'max-fixture'},pending.value,pending.s);
  const heldRow=await store.read({session:'max-fixture'},held.outputRefs[0].physicalId);
  assert.equal(heldRow.content.payload.decision,'needs_review');
  assert.ok(heldRow.content.payload.reasonCodes.includes('missing_intent'));
  assert.equal((await store.read({session:'max-fixture'},denied.outputRefs[0].physicalId)).ref.digest,
    denied.outputRefs[0].digest);
});
test('tenant and mission spoofing, wrong authority and digest fail closed',async()=>{
  const {value,s}=delegation('qualify_earned_link','earned_link');
  await assert.rejects(adapter.run({session:'forged',tenantId:'t1'},value,s),/authorization_required/);
  await assert.rejects(adapter.run({session:'max-fixture'},{...value,missionId:'other'},s),/scope_invalid/);
  await assert.rejects(adapter.run({session:'max-fixture'},{...value,authority:'execute'},s),/authority_invalid|idempotency_mismatch/);
  await assert.rejects(adapter.run({session:'max-fixture'},value,{...s,tenantId:'other'}),/snapshot_scope_invalid/);
  const foreignTarget={...s,targetUrl:'https://foreign.test'};
  const targetDelegation={...value,constraints:[`snapshot:${snapshotDigest(foreignTarget)}`]};
  targetDelegation.idempotencyKey=boundary.fingerprint(targetDelegation);
  await assert.rejects(adapter.run({session:'max-fixture'},targetDelegation,foreignTarget),/destination_unauthorized/);
  const foreignSource={...s,facts:{...s.facts,topicalFit:{...s.facts.topicalFit,
    evidenceRefs:[{...s.facts.topicalFit.evidenceRefs[0],sourceUrlOrAuthorizedRef:'fixture://foreign'}]}}};
  const sourceDelegation={...value,constraints:[`snapshot:${snapshotDigest(foreignSource)}`]};
  sourceDelegation.idempotencyKey=boundary.fingerprint(sourceDelegation);
  await assert.rejects(adapter.run({session:'max-fixture'},sourceDelegation,foreignSource),/source_unauthorized/);
  const forged= snapshot('technical');
  const forgedEvidence=evidence();
  forged.indexingEvidence={status:'indexed',evidenceRefs:[{...forgedEvidence,
    sourceType:'authorized_index_status'}]};
  const t=delegation('review_technical_seo','technical').value;
  const forgedDelegation={...t,constraints:[`snapshot:${snapshotDigest(forged)}`]};
  forgedDelegation.idempotencyKey=boundary.fingerprint(forgedDelegation);
  await assert.rejects(adapter.run({session:'max-fixture'},forgedDelegation,forged),/evidence_record_mismatch/);
});
test('corrupt replay reservation fails before creating an artifact',async()=>{
  const {value,s}=delegation('qualify_organic_opportunity','organic');
  const broken=createAdapter({...adapterOptions,resultStore:{reserve:async()=>({key:'wrong'}),
    complete:async()=>{throw new Error('must not complete');}}});
  await assert.rejects(broken.run({session:'max-fixture'},value,s),/result_replay_conflict/);
  assert.equal((await app.query('SELECT count(*)::int n FROM atlas_artifact_versions WHERE logical_id=$1',
    [value.artifactTarget.logicalId])).rows[0].n,0);
});
test('no supplied snapshot causes network, provider, publication or outbound effects',async()=>{
  const previousGet=axios.get,previousHead=axios.head,previousFetch=global.fetch;
  let calls=0;axios.get=()=>{calls++;throw new Error('network denied');};
  axios.head=()=>{calls++;throw new Error('network denied');};
  global.fetch=()=>{calls++;throw new Error('network denied');};
  try{const {value,s}=delegation('review_technical_seo','technical');
    await adapter.run({session:'max-fixture'},value,s);assert.equal(calls,0);
  }finally{axios.get=previousGet;axios.head=previousHead;global.fetch=previousFetch;}
});
