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
const {createTrackedPostgresPool,closePostgresPool}=require('./helpers/closePostgresPool');
const {createStore}=require('../services/atlasArtifactStore');
const {createService}=require('../services/atlasReviewApplicability');
const {compare,TYPO_DIGEST}=require('../services/atlasCosmeticDiff');
const {canonical,preimage,hashPreimage,sortRefs}=require('../services/atlasCanonicalContracts');
const root=path.join(__dirname,'..');
const AT='2026-12-11T00:00:00.000Z';
let server,admin,ordinaryPool,trustedPool,ordinary,trusted,service,currentObjective,seq=0;
const evidenceCatalog=new Map();
const next=()=>`review_${++seq}`;
async function disposable(){try{return await startDisposablePostgres('atlas-review-pg-');}
  catch(error){if(!/initdb and pg_ctl are required/.test(error.message))throw error;
    const name=`atlas-review-test-${randomUUID()}`;
    execFileSync('docker',['run','-d','--rm','--name',name,'-e','POSTGRES_HOST_AUTH_METHOD=trust',
      '-p','127.0.0.1::5432','postgres:16'],{stdio:'ignore'});
    const address=execFileSync('docker',['port',name,'5432'],{encoding:'utf8'}).trim();
    const port=Number(address.split(':').at(-1));
    const connectionString=`postgresql://postgres@127.0.0.1:${port}/postgres`;
    for(let i=0;i<50;i++){try{const p=new Pool({connectionString});await p.query('SELECT 1');await p.end();
      return {connectionString,async stop(){execFileSync('docker',['rm','-f',name],{stdio:'ignore'});}};
    }catch{await new Promise((resolve)=>setTimeout(resolve,100));}}
    execFileSync('docker',['rm','-f',name],{stdio:'ignore'});throw new Error('Disposable PostgreSQL unavailable');}}
const request=(session='ordinary')=>({session});
const context=(r,operation)=>({tenantId:'t1',missionId:'review_mission',runtimeOwner:'amo',
  principalId:r.session==='trusted'?'max':'artifact_app',authorized:true,objective:'Grow',
  approvedBy:r.session==='trusted'?'operator1':null,
  authorizationRef:r.session==='trusted'?'max:review-authority':null,
  permissions:r.session==='trusted'?['artifact.read','artifact.write','package.inspect',
    'review.applicability.decide','approval.decide']:['artifact.read','artifact.write','package.inspect']});
function row(type,actor,payload,deps=[],options={}){return {physicalId:next(),logicalId:options.logicalId||next(),
  artifactType:type,version:options.version||1,createdAt:AT,responsibleActor:actor,
  ...(options.parentPhysicalId?{parentPhysicalId:options.parentPhysicalId}:{}),
  dependencies:deps,payload};}
async function write(type,actor,payload,deps=[],options={}){
  return (await ordinary.write(request(),row(type,actor,payload,deps,options))).ref;
}
function ev(){const value={tenantId:'t1',missionId:'review_mission',evidenceId:next(),claimId:next(),
  sourceType:'fixture',sourceUrlOrAuthorizedRef:'fixture://review',observedAt:AT,recordedAt:AT,
  classification:'observed',checkProvenance:'independently_checked',limitations:[]};
  evidenceCatalog.set(value.evidenceId,structuredClone(value));return value;}
async function chain(body='The guide!!',withFinding=false){
  const objective=await write('max.objective','max',{objective:'Grow'});
  currentObjective=objective;
  const evidence=ev();
  const qualification=(await ordinary.write(request(),{...row('atlas.organic_qualification','atlas',{
    objectiveRef:objective,ownedSiteId:'site',proposedDestination:'/a',topic:'Guide',audience:'Buyers',
    primaryKeyword:'guide',supportingKeywords:[],intent:'informational',overlap:'none',competitiveGap:'gap',
    readerValue:'value',commercialRationale:'relevant',decision:'qualified',reasonCodes:['qualified_evidence'],
    priority:'medium',evidenceReliability:'limited',unknowns:[]},[objective]),evidence:[evidence]})).ref;
  const cover={status:'complete',reason:'Checked',evidenceRefs:[ev()]};
  const brief=await write('atlas.content_brief','atlas',{qualificationRef:qualification,objectiveRef:objective,
    audience:'Buyers',topic:'Guide',primaryKeyword:'guide',supportingKeywords:{items:[],coverage:cover},
    intent:'informational',competitiveGaps:{items:[],coverage:cover},existingContentOverlap:'none',
    editorialAngle:'Useful',readerValue:'value',commercialRationale:'relevant',
    internalLinks:{items:[],coverage:cover},proposedTitle:'Article',proposedMetadata:{description:'Guide'},
    intendedSiteId:'site',intendedPath:'/a',technicalConstraints:[],qualificationRationale:'qualified',
    uncertainties:[],limitations:[]},[objective,qualification]);
  const articlePayload={briefRef:brief,objectiveRef:objective,title:'Article',body,
    headings:[{level:1,text:'Article'}],metadata:{title:'Article',description:'Guide',
      canonicalUrl:'https://example.test/a'},sourceRefs:[],internalLinks:[],unresolvedClaims:[],
    editorialLimitations:[],completion:'complete',siteId:'site',publicationPath:'/a',
    canonicalUrl:'https://example.test/a'};
  const article=await write('paige.article_draft','paige',articlePayload,[brief,objective]);
  const findings=withFinding?[{id:next(),reviewedDraftRef:article,component:'body',passageAnchor:'guide',
    requirement:'Relevant claim',evidenceRefs:[ev()],severity:'blocking',reasonCode:'claim',
    explanation:'Unsupported claim',recommendedRemedy:'Check',resolutionCriterion:'Evidence'}]:[];
  const review=await write('atlas.seo_review','atlas',{draftRef:article,briefRef:brief,
    assessment:findings.length?'blocking':'clear',evaluatedDimensions:[],
    findings,limitations:[]},[article,brief]);
  const dispositions=await write('paige.finding_dispositions','paige',{reviewRef:review,items:[]},[review]);
  return {objective,qualification,brief,article,articlePayload,review,dispositions};
}
async function revise(f,body,overrides={}){
  const prior=f.latest||f.article;
  const old=(await ordinary.read(request(),prior.physicalId)).content.payload;
  const revised=await write('paige.article_draft','paige',{...old,body,...overrides},
    [f.brief,f.objective],{logicalId:f.article.logicalId,version:prior.version+1,parentPhysicalId:prior.physicalId});
  f.latest=revised;return revised;
}
async function decision(f,revised,overrides={}){
  const previous=revised.parent;
  const originalPayload=(await ordinary.read(request(),f.article.physicalId)).content.payload;
  const previousPayload=(await ordinary.read(request(),previous.physicalId)).content.payload;
  const revisedPayload=(await ordinary.read(request(),revised.physicalId)).content.payload;
  let stepDiff,cumulativeDiff;
  try{stepDiff=compare(previousPayload,revisedPayload,previous.digest,revised.digest);
    cumulativeDiff=compare(originalPayload,revisedPayload,f.article.digest,revised.digest);
  }catch{stepDiff={};cumulativeDiff={};}
  const input={originalDraftRef:f.article,previousDraftRef:previous,revisedDraftRef:revised,
    reviewRef:f.review,decisionId:next(),authorizationRef:'max:review-authority',
    nonmaterialRationale:'Verified cosmetic correction',decidedAt:AT,
    classification:'cosmetic',stepDiff,cumulativeDiff,evidenceRefs:[ev()],...overrides};
  return service.decide(request('trusted'),input);
}
function bindings(f,article=f.article,applicability){return [
  {...f.objective,role:'objective'},{...article,role:'article'},
  {...f.review,role:'atlas_review'},{...f.dispositions,role:'paige_dispositions'},
  ...(applicability?[{...applicability,role:'review_applicability'}]:[])];}
async function publication(f,article=f.article,applicability){const b=bindings(f,article,applicability);
  const payload={packageType:'atlas.publication_package',objective:'Grow',bindings:b,siteId:'site',
    publicationPath:'/a',canonicalUrl:'https://example.test/a',title:'Article',
    metadata:f.articlePayload.metadata,internalLinkPlan:[],blockingFindingIds:[],
    validationEvidenceRefs:[],presentedAt:AT};
  return ordinary.write(request(),row('atlas.publication_package','max',payload,b));
}
before(async()=>{
  server=await disposable();
  admin=createTrackedPostgresPool({connectionString:server.connectionString});
  await admin.query(fs.readFileSync(path.join(root,'migrations/2026-08-19-acquisition-mission-orchestration.sql'),'utf8'));
  await admin.query(fs.readFileSync(path.join(root,'migrations/2026-12-11-atlas-artifact-versions.sql'),'utf8'));
  await admin.query(`INSERT INTO acquisition_missions(id,tenant_id,stage,status,objective,priority,payload)
    VALUES('review_mission','t1','plan','active','Grow','normal','{"runtimeOwner":"amo"}'::jsonb)`);
  await admin.query('CREATE ROLE atlas_review_ordinary LOGIN');
  await admin.query('CREATE ROLE atlas_review_trusted LOGIN');
  await admin.query('GRANT atlas_review_decision_writer TO atlas_review_trusted');
  await admin.query('GRANT SELECT ON acquisition_missions TO atlas_review_ordinary,atlas_review_trusted');
  await admin.query('GRANT SELECT,INSERT ON atlas_artifact_versions TO atlas_review_ordinary,atlas_review_trusted');
  ordinaryPool=createTrackedPostgresPool({connectionString:server.connectionString.replace('postgres@','atlas_review_ordinary@')});
  trustedPool=createTrackedPostgresPool({connectionString:server.connectionString.replace('postgres@','atlas_review_trusted@')});
  ordinary=createStore(ordinaryPool,context);trusted=createStore(trustedPool,context);
  service=createService({store:trusted,resolveMaxContext:(r)=>r.session==='trusted'
    ?{...context(r),objectiveRef:currentObjective}:null,
    resolveEvidence:async(id,ctx)=>ctx.tenantId==='t1'?evidenceCatalog.get(id):null});
});
after(async()=>{
  const errors=[];
  for(const pool of [ordinaryPool,trustedPool,admin]){
    if(!pool)continue;
    try{await closePostgresPool(pool);}catch(error){errors.push(error);}
  }
  try{await server?.stop();}catch(error){errors.push(error);}
  if(errors.length)throw new AggregateError(errors,'Atlas review fixture shutdown failed');
});

test('direct package bytes remain stable and review mismatch still fails',async()=>{
  const f=await chain();const p=await publication(f);
  assert.equal((await ordinary.read(request(),p.ref.physicalId)).ref.digest,p.ref.digest);
  const revised=await revise(f,'The guide!');
  await assert.rejects(publication(f,revised),/atlas_publication_package_relation_invalid/);
});

test('approved typo and safe punctuation produce exact carry-forward packages',async()=>{
  for(const [before,after] of [['The teh guide','The the guide'],['The guide!!','The guide!']]){
    const f=await chain(before);const revised=await revise(f,after);
    const result=await decision(f,revised);
    const p=await publication(f,revised,result.ref);
    assert.equal((await ordinary.read(request(),p.ref.physicalId)).ref.digest,p.ref.digest);
    const status=await ordinary.packageApplicability(request(),p.ref.physicalId);
    assert.equal(status.applicable,true);
    assert.ok(result.content.payload.stepDiff.operations.length);
    assert.equal(result.content.payload.stepDiff.approvedTypoLexiconDigest,TYPO_DIGEST);
  }
});
test('pure whitespace correction is cosmetic but structured edits are not',async()=>{
  const f=await chain('The  guide');const revised=await revise(f,'The guide');
  const result=await decision(f,revised);assert.equal(result.content.payload.stepDiff.operations[0].permittedClass,'whitespace');
  await publication(f,revised,result.ref);
});
test('revised article without a decision fails closed',async()=>{
  const f=await chain();const revised=await revise(f,'The guide!');
  await assert.rejects(publication(f,revised),/atlas_publication_package_relation_invalid/);
});
test('wrong original, revised, review digest and foreign scopes fail',async()=>{
  const f=await chain();const revised=await revise(f,'The guide!');
  const stepDiff=compare(f.articlePayload,{...f.articlePayload,body:'The guide!'},f.article.digest,revised.digest);
  const base={originalDraftRef:f.article,previousDraftRef:f.article,revisedDraftRef:revised,reviewRef:f.review,
    decisionId:next(),authorizationRef:'max:review-authority',nonmaterialRationale:'Cosmetic',decidedAt:AT,
    classification:'cosmetic',stepDiff,cumulativeDiff:stepDiff,evidenceRefs:[ev()]};
  for(const patch of [
    {originalDraftRef:revised},{revisedDraftRef:f.article},
    {reviewRef:{...f.review,digest:`sha256:${'f'.repeat(64)}`}},
    {originalDraftRef:{...f.article,tenantId:'t2'}},
    {originalDraftRef:{...f.article,missionId:'other'}}])
    await assert.rejects(service.decide(request('trusted'),{...base,...patch}));
});
test('claims, headings, intent, keywords, metadata, links and destination require review',async()=>{
  const modifications=[
    ['The different guide',{}],['The guide!',{headings:[{level:1,text:'Different'}]}],
    ['The guide!',{searchIntent:'commercial'}],['The guide!',{primaryKeyword:'different'}],
    ['The guide!',{metadata:{title:'Other',description:'Guide',canonicalUrl:'https://example.test/a'}}],
    ['The guide!',{internalLinks:[{href:'https://example.test/b',anchor:'Other'}]}],
    ['The guide!',{publicationPath:'/b'}],
  ];
  for(const [body,fields] of modifications){const f=await chain();const revised=await revise(f,body,fields);
    await assert.rejects(decision(f,revised),/atlas_cosmetic_|atlas_review_/);}
});
test('affected finding and unresolved blocker cannot be carried forward',async()=>{
  const f=await chain('The guide!!',true);const revised=await revise(f,'The guide!');
  await assert.rejects(decision(f,revised),/review_lineage_or_findings_invalid/);
});
test('unknown classification and submitted diff mismatch fail',async()=>{
  const f=await chain();const revised=await revise(f,'The guide!');
  await assert.rejects(decision(f,revised,{classification:'unknown'}),/classification_invalid/);
  await assert.rejects(decision(f,revised,{stepDiff:{operations:[]}}),/step_diff_mismatch/);
});
test('missing or untrusted revision evidence cannot authorize carry-forward',async()=>{
  const f=await chain();const revised=await revise(f,'The guide!');
  await assert.rejects(decision(f,revised,{evidenceRefs:[]}),/evidence_required/);
  await assert.rejects(decision(f,revised,{evidenceRefs:[{...ev(),claimId:'forged'}]}),
    /evidence_invalid/);
});
test('two linked decisions require valid step and cumulative diffs; third is blocked',async()=>{
  const f=await chain('The teh guide!!');
  const v2=await revise(f,'The the guide!!');const first=await decision(f,v2);
  const v3=await revise(f,'The the guide!');
  const second=await decision(f,v3,{previousDecisionRef:first.ref});
  assert.equal(second.content.payload.cumulativeDiff.operations.length,2);
  const p=await publication(f,v3,second.ref);
  await service.invalidate(request('trusted'),{decisionRef:first.ref,invalidationId:next(),
    reason:'Earlier proof withdrawn',at:AT});
  assert.equal((await ordinary.packageApplicability(request(),p.ref.physicalId)).reason,
    'review_applicability_invalidated');
  const v4=await revise(f,'The  the guide!');
  await assert.rejects(decision(f,v4,{previousDecisionRef:second.ref}),/chain_limit/);
});
test('cumulative drift, skipped version and a wrong prior decision fail',async()=>{
  const f=await chain('The guide!!!');const v2=await revise(f,'The guide!!');
  const first=await decision(f,v2);const v3=await revise(f,'The guide!');
  await assert.rejects(decision(f,v3,{previousDecisionRef:first.ref}),/unlisted_change/);
  await assert.rejects(decision(f,v2,{previousDecisionRef:first.ref}),/chain_limit|chain_invalid/);
});
test('wrong prior decision and skipped predecessor cannot form a chain',async()=>{
  const f=await chain('The teh guide!!');const v2=await revise(f,'The the guide!!');
  const first=await decision(f,v2);const v3=await revise(f,'The the guide!');
  const other=await chain();const otherV2=await revise(other,'The guide!');
  const wrong=await decision(other,otherV2);
  await assert.rejects(decision(f,v3,{previousDecisionRef:wrong.ref}),/chain_invalid/);
  await assert.rejects(decision(f,v3,{previousDraftRef:f.article,
    previousDecisionRef:first.ref}),/review_lineage_or_findings_invalid/);
});
test('same decision replays; changed decision input conflicts',async()=>{
  const f=await chain();const revised=await revise(f,'The guide!');const id=next();
  const proof=ev();const first=await decision(f,revised,{decisionId:id,evidenceRefs:[proof]});
  const replay=await decision(f,revised,{decisionId:id,evidenceRefs:[proof]});assert.equal(replay.replay,true);
  assert.equal(first.ref.digest,replay.ref.digest);
  await assert.rejects(decision(f,revised,{decisionId:id,evidenceRefs:[proof],
    nonmaterialRationale:'Other'}),/atlas_replay_conflict/);
});
test('concurrent identical Max decisions preserve one canonical version',async()=>{
  const f=await chain();const revised=await revise(f,'The guide!');
  const id=next(),proof=ev();
  const settled=await Promise.allSettled([decision(f,revised,{decisionId:id,evidenceRefs:[proof]}),
    decision(f,revised,{decisionId:id,evidenceRefs:[proof]})]);
  for(const result of settled)if(result.status==='rejected')throw result.reason;
  const outcomes=settled.map((result)=>result.value);
  assert.deepEqual(outcomes.map((x)=>x.replay).sort(),[false,true]);
  assert.equal(outcomes[0].ref.digest,outcomes[1].ref.digest);
  const count=await admin.query(`SELECT count(*)::int n FROM atlas_artifact_versions
    WHERE physical_id=$1`,[`atlas_review_decision_${id}`]);
  assert.equal(count.rows[0].n,1);
});
test('ordinary artifact writer cannot forge the decision or its Max audit',async()=>{
  const f=await chain();const revised=await revise(f,'The guide!');
  await assert.rejects(decision(f,revised,{authorizationRef:'wrong'}),/max_authority_required/);
  await assert.rejects(ordinaryPool.query(`INSERT INTO atlas_artifact_versions
    (physical_id,tenant_id,mission_id,logical_id,artifact_type,version,canonical_json,preimage_json,
     content_digest,digest_profile,dependency_refs,evidence_refs,responsible_actor,created_at)
    VALUES($1,'t1','review_mission',$1,'max.seo_review_applicability_decision',1,'{}','{}',
      $2,'PF-ATLAS-JCS-SHA256-v1','[]','[]','max',$3)`,
    [next(),`sha256:${'0'.repeat(64)}`,AT]),/trusted review decision writer required/);
});
test('trusted store rejects a forged cosmetic proof that bypasses the Max service',async()=>{
  const f=await chain();const revised=await revise(f,'The guide!');const valid=await decision(f,revised);
  const forged={...valid.content.payload,stepDiff:{...valid.content.payload.stepDiff,operations:[]}};
  await assert.rejects(trusted.write(request('trusted'),{
    ...row('max.seo_review_applicability_decision','max',forged,valid.content.dependencies),
    evidence:valid.content.evidence}),/atlas_review_decision_diff_invalid/);
});
test('database rejects a carry package whose decision names another final draft',async()=>{
  const f=await chain();const v2=await revise(f,'The guide!');const d=await decision(f,v2);
  const other=await chain();const otherV2=await revise(other,'The guide!');
  const bindings=sortRefs(bindingsForWrongArticle(f,otherV2,d.ref));
  const i=row('atlas.publication_package','max',{},bindings);
  const payload={packageType:'atlas.publication_package',objective:'Grow',bindings,siteId:'site',
    publicationPath:'/a',canonicalUrl:'https://example.test/a',title:'Article',
    metadata:f.articlePayload.metadata,internalLinkPlan:[],blockingFindingIds:[],
    validationEvidenceRefs:[],presentedAt:AT};
  const content={tenantId:'t1',missionId:'review_mission',physicalId:i.physicalId,
    logicalId:i.logicalId,artifactType:i.artifactType,version:1,parentPhysicalId:null,parent:null,
    createdAt:AT,dependencies:bindings,evidence:[],responsibleActor:'max',payload};
  await assert.rejects(ordinaryPool.query(`INSERT INTO atlas_artifact_versions
    (physical_id,tenant_id,mission_id,logical_id,artifact_type,version,canonical_json,preimage_json,
     content_digest,digest_profile,dependency_refs,evidence_refs,responsible_actor,created_at)
     VALUES($1,'t1','review_mission',$2,'atlas.publication_package',1,$3,$4,$5,
       'PF-ATLAS-JCS-SHA256-v1',$6::jsonb,'[]'::jsonb,'max',$7)`,
    [i.physicalId,i.logicalId,canonical(content),canonical(preimage(content)),
      hashPreimage(preimage(content)),JSON.stringify(bindings),AT]),/publication package relation invalid/);
});
function bindingsForWrongArticle(f,article,decisionRef){return bindings(f,article,decisionRef);}
test('changed package input invalidates approval; history remains readable',async()=>{
  const f=await chain();const v2=await revise(f,'The guide!');const d=await decision(f,v2);
  const p=await publication(f,v2,d.ref);
  const approval=(await trusted.write(request('trusted'),row('max.approval_decision','max',{
    kind:'publication',packageRef:p.ref,expectedPackageDigest:p.ref.digest,
    decision:'approved_for_internal_handoff',approverId:'operator1',decidedAt:AT},[p.ref]))).ref;
  assert.equal((await trusted.read(request('trusted'),approval.physicalId)).ref.digest,approval.digest);
  await revise(f,'The  guide!');
  assert.equal((await ordinary.packageApplicability(request(),p.ref.physicalId)).applicable,false);
  assert.equal((await ordinary.read(request(),p.ref.physicalId)).ref.digest,p.ref.digest);
});
test('trusted Max invalidation blocks a former approval but preserves both records',async()=>{
  const f=await chain();const v2=await revise(f,'The guide!');const d=await decision(f,v2);
  const p=await publication(f,v2,d.ref);
  const approval=(await trusted.write(request('trusted'),row('max.approval_decision','max',{
    kind:'publication',packageRef:p.ref,expectedPackageDigest:p.ref.digest,
    decision:'approved_for_internal_handoff',approverId:'operator1',decidedAt:AT},[p.ref]))).ref;
  await service.invalidate(request('trusted'),{decisionRef:d.ref,invalidationId:next(),
    reason:'Review applicability withdrawn',at:AT});
  assert.deepEqual((await ordinary.packageApplicability(request(),p.ref.physicalId)).reason,
    'review_applicability_invalidated');
  await assert.rejects(trusted.write(request('trusted'),row('max.approval_decision','max',{
    kind:'publication',packageRef:p.ref,expectedPackageDigest:p.ref.digest,
    decision:'approved_for_internal_handoff',approverId:'operator1',decidedAt:AT},[p.ref])),
    /atlas_approval_package_invalidated/);
  assert.equal((await trusted.read(request('trusted'),approval.physicalId)).ref.digest,approval.digest);
});
test('package modes hash deterministically and external I/O remains denied',async()=>{
  let outboundCalls=0;
  const originalFetch=global.fetch,originalGet=axios.get,originalPost=axios.post;
  global.fetch=async()=>{outboundCalls++;throw new Error('external I/O forbidden');};
  axios.get=async()=>{outboundCalls++;throw new Error('external I/O forbidden');};
  axios.post=async()=>{outboundCalls++;throw new Error('external I/O forbidden');};
  try{
  const f=await chain();const direct=await publication(f);
  const v2=await revise(f,'The guide!');const d=await decision(f,v2);
  const carry=await publication(f,v2,d.ref);
  for(const p of [direct,carry]){
    assert.equal(hashPreimage(preimage(p.content)),p.ref.digest);
    assert.equal(hashPreimage(preimage((await ordinary.read(request(),p.ref.physicalId)).content)),p.ref.digest);
    const bytes='PF-ATLAS-PACKAGE/v1\n'+canonical(preimage(p.content));
    const independent=execFileSync('python3',['-c',
      'import sys,hashlib;print("sha256:"+hashlib.sha256(sys.stdin.buffer.read()).hexdigest())'],
    {input:bytes,encoding:'utf8'}).trim();
    assert.equal(independent,p.ref.digest);
  }
  assert.notEqual(direct.ref.digest,carry.ref.digest);
  assert.equal(outboundCalls,0);
  for(const file of ['services/atlasCosmeticDiff.js','services/atlasReviewApplicability.js']){
    const source=fs.readFileSync(path.join(root,file),'utf8');
    assert.doesNotMatch(source,/blogPublisher|publishBlogPost|publishPipeline|outboundQueue|sendEmail|github/i);
  }
  }finally{global.fetch=originalFetch;axios.get=originalGet;axios.post=originalPost;}
});
test('additive guard upgrade preserves populated artifact and package history',async()=>{
  const f=await chain();const direct=await publication(f);
  const before=(await ordinary.read(request(),direct.ref.physicalId)).ref.digest;
  const upgrade=fs.readFileSync(path.join(root,
    'migrations/2026-12-12-atlas-review-applicability-upgrade.sql'),'utf8');
  await admin.query(upgrade);
  assert.equal((await ordinary.read(request(),direct.ref.physicalId)).ref.digest,before);
  const v2=await revise(f,'The guide!');const d=await decision(f,v2);
  assert.equal((await publication(f,v2,d.ref)).ref.artifactType,'atlas.publication_package');
});
test('fixed direct and carry package digest vectors retain distinct canonical preimages',()=>{
  const digestChar=(c)=>`sha256:${c.repeat(64)}`;
  const ref=(name,type,c)=>({tenantId:'t1',missionId:'m1',logicalId:name,
    physicalId:`${name}-v1`,artifactType:type,version:1,digest:digestChar(c),inputRefs:[]});
  const refs=[['objective','max.objective','0'],['article','paige.article_draft','1'],
    ['atlas_review','atlas.seo_review','2'],['paige_dispositions','paige.finding_dispositions','3']]
    .map(([role,type,c])=>({...ref(role,type,c),role}));
  const base={tenantId:'t1',missionId:'m1',artifactType:'atlas.publication_package',
    dependencies:refs,payload:{title:'Guide',metadata:{title:'Guide',description:'Brief',
      canonicalUrl:'https://site.test/guide'},siteId:'site',publicationPath:'/guide',
      internalLinkPlan:[],blockingFindingIds:[],validationEvidenceRefs:[],
      presentedAt:AT}};
  const carry={...base,dependencies:[...refs,
    {...ref('decision','max.seo_review_applicability_decision','4'),role:'review_applicability'}]};
  assert.equal(hashPreimage(preimage(base)),
    'sha256:536f5b4d3c4a91a803191945222eb54f688d11342ade33755ddb2d8c91b31347');
  assert.equal(hashPreimage(preimage(carry)),
    'sha256:662c1d805d4ad0de2fac2344383d621862a0c1de3a2602d138b03ebf05faec2b');
  assert.equal('reviewApplicabilityRef' in preimage(base),false);
  assert.equal(preimage(carry).reviewApplicabilityRef.digest,digestChar('4'));
});
