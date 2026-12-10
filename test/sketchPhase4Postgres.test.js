'use strict';
const test=require('node:test');const assert=require('node:assert/strict');const fs=require('node:fs');const path=require('node:path');
const {Pool}=require('pg');const {SketchArtifactStore,createMemoryPrivateBlobs}=require('../packages/max/sketch/ArtifactStore');
const {createSketchArtifactManifestV1}=require('../packages/max/sketch/ArtifactManifest');
const {createCreativeContractV1}=require('../packages/max/sketch/CreativeContracts');
const {recordCreativeCheckpoint,admitTargetedRevision,getCreativeStudioSummary}=require('../packages/max/sketch/CreativeLifecycle');
const H='a'.repeat(64),url=process.env.SKETCH_TEST_DATABASE_URL;
test('isolated PostgreSQL: ordered creative checkpoints, replay, fence and child revision',{
  skip:!url&&'requires isolated SKETCH_TEST_DATABASE_URL',timeout:120000,
},async()=>{
  assert.ok(['localhost','127.0.0.1'].includes(new URL(url).hostname));
  const db=new Pool({connectionString:url});let fenceEpoch=1;
  const store=new SketchArtifactStore({db,privateBlobs:createMemoryPrivateBlobs(),taskFenceReader:async()=>({
    tenantId:'tenant-1',objectiveId:'objective-1',delegationId:'delegation-1',fenceEpoch,active:true})});
  const auth={authenticated:true,tenantId:'tenant-1',objectiveId:'objective-1',actorId:'operator-1',canWrite:true};
  const identity={tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',siteId:'site-1',
    revisionId:'rev-1',parentRevisionId:null};
  const authority={brandRef:'brand-1',brandHash:H,brandConstraints:['Use approved purple palette'],paigeMessages:[{ref:'copy-1',hash:H}]};
  const provenance={evidenceRefs:[{ref:'evidence-1',tenantId:'tenant-1',hash:H,kind:'observed'}],operatorDirectionRef:null};
  const trustedContext={tenantId:'tenant-1',objectiveId:'objective-1',brand:{ref:'brand-1',hash:H,
    constraints:['Use approved purple palette'],conflict:false,materialContextComplete:true},
    paigeMessages:[{ref:'copy-1',hash:H}],evidenceRefs:provenance.evidenceRefs,operatorDirectionRef:null};
  const authorization={approved:true,tenantId:'tenant-1',authorizationRef:'budget-1',maximumRevisionIterations:1,
    maximumProviderCalls:0,maximumChargeMicros:'0',spentMicros:'0',deadlineAt:'2030-01-01T00:00:00.000Z'};
  const providerRegistry=new Map([['fixture',{approved:true,tenantId:'tenant-1',authorizationRef:'budget-1',kind:'deterministic_fixture'}]]);
  async function put(kind,artifactId,payload,mimeType='application/json'){
    const bytes=Buffer.isBuffer(payload)?payload:Buffer.from(typeof payload==='string'?payload:JSON.stringify(payload));
    const blob=await store.stageBlob(auth,{tenantId:'tenant-1',blobId:`blob:${artifactId}`,bytes,mimeType});
    const manifest=createSketchArtifactManifestV1({artifactId,kind,tenantId:'tenant-1',objectiveId:'objective-1',
      taskId:'task-1',delegationId:'delegation-1',siteId:'site-1',revisionId:'rev-1',parentArtifactId:null,
      blob,createdAt:'2026-12-09T00:00:00.000Z'});
    await store.commitArtifact(auth,{manifest,logicalKey:artifactId});return manifest;
  }
  function checkpoint(stage,manifest,more={}){return recordCreativeCheckpoint({store,auth,identity,stage,iteration:0,
    artifactId:manifest.artifactId,manifestHash:manifest.manifestHash,fenceEpoch:1,authorization,providerRegistry,trustedContext,...more});}
  try{
    await db.query(fs.readFileSync(path.join(__dirname,'../migrations/2026-12-09-sketch-artifact-foundation.sql'),'utf8'));
    await store.createSite(auth,{tenantId:'tenant-1',siteId:'site-1',objectiveId:'objective-1'});
    await store.createRevision(auth,{tenantId:'tenant-1',siteId:'site-1',revisionId:'rev-1',parentRevisionId:null,
      objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',fenceEpoch:1,logicalKey:'root',
      inputFingerprint:H,expectedPointerVersion:0});
    const research=await put('evaluation','research-1',{schemaVersion:'sketch.creative.research.v1',tenantId:'tenant-1',
      objectiveId:'objective-1',evidenceRefs:[{ref:'evidence-1',hash:H}]});
    const concurrent=await Promise.all([checkpoint('research',research),checkpoint('research',research)]);
    assert.deepEqual(concurrent.map(x=>x.replay).sort(),[false,true]);
    const brief=createCreativeContractV1('CreativeBriefV1',{identity,authority,provenance,content:{audience:'Local owners',
      goals:['Show local coverage'],visualDirection:'Mapped service area',claims:[{text:'Local coverage',evidenceRef:'evidence-1',paigeMessageRef:'copy-1'}],
      messageRefs:['copy-1'],unresolved:[]}});
    const briefM=await put('creative_brief','brief-1',brief);
    const system=createCreativeContractV1('DesignSystemV1',{identity,authority,provenance,content:{
      tokens:[{name:'primary',value:'#663399',purpose:'Brand accent'}],
      componentRules:['Keep the call to action visible'],brandConstraintRefs:['Use approved purple palette']}});
    const systemM=await put('design_concept','system-1',system);
    const concept=createCreativeContractV1('DesignConceptV1',{identity,authority,provenance,content:{
      visualThesis:'A mapped service area guides the visitor to a local action',
      distinctiveDecisions:[{id:'map',decision:'Use service map',why:'Coverage is the primary question',evidenceRef:'evidence-1'},
        {id:'cta',decision:'Keep Paige CTA visible',why:'Message authority',evidenceRef:'evidence-1'}],
      preservedConstraintRefs:['Use approved purple palette'],messageRefs:['copy-1'],claimRefs:['evidence-1'],
      conceptArtifactRef:'concept-1',designSystemArtifactId:'system-1',designSystemManifestHash:systemM.manifestHash}});
    const conceptM=await put('design_concept','concept-1',concept);
    await assert.rejects(checkpoint('design_concept',conceptM),{code:'sketch_creative_stage_order'});
    await checkpoint('creative_brief',briefM);await checkpoint('design_concept',conceptM);
    const source=await put('source_bundle','source-1',{schemaVersion:'sketch.render.source.v1',pages:[{path:'/',html:'<h1>Fixture</h1>'}]});
    const implementation=createCreativeContractV1('CreativeImplementationV1',{identity,authority,provenance,content:{
      conceptArtifactId:'concept-1',conceptManifestHash:conceptM.manifestHash,sourceBundleArtifactId:'source-1',
      sourceBundleHash:source.blob.sha256,preservedDecisionIds:['cta'],changedDecisionIds:['map']}});
    const implementationM=await put('evaluation','implementation-1',implementation);
    await checkpoint('implementation',implementationM);
    const png=Buffer.from('89504e470d0a1a0a0000000049454e44ae426082','hex');
    const shotRefs=[];
    for(const viewport of ['desktop','tablet','mobile']){
      const shot=await put('rendered_preview',`shot-${viewport}`,png,'image/png');
      shotRefs.push({viewport,artifactId:shot.artifactId,sha256:shot.blob.sha256,width:390,height:844});
    }
    const renderEvidence={schemaVersion:'sketch.render.evidence.v1',jobId:'job-1',jobFingerprint:H,
      tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',siteId:'site-1',
      sourceRevisionId:'rev-1',sourceArtifactId:'source-1',sourceManifestHash:source.manifestHash,
      sourceContentHash:source.blob.sha256,profileId:'fixture-1',rendererVersion:'sketch-renderer-1',browserVersion:'Chrome.147',
      status:'completed',screenshots:shotRefs,findings:[{viewport:'mobile',route:'/',criterion:'responsive_overflow',
        verdict:'fail',detail:'Overflow detected',simulated:false}],networkBlockedCount:0,formsSimulated:0,
      startedAt:'2026-12-09T00:00:00.000Z',completedAt:'2026-12-09T00:00:00.000Z'};
    const renderM=await put('evaluation','render-1',renderEvidence);
    await checkpoint('render',renderM);
    const wrong={...brief,content:{...brief.content,unresolved:['Missing address']}};
    const wrongM=await put('creative_brief','brief-wrong',wrong);
    await assert.rejects(checkpoint('creative_brief',wrongM),{code:'sketch_creative_replay_conflict'});
    const critique=createCreativeContractV1('CreativeCritiqueV1',{identity,authority,provenance,content:{
      renderEvidenceArtifactId:'render-1',renderEvidenceHash:renderM.manifestHash,screenshotRefs:shotRefs.map(x=>x.artifactId),
      findings:[{id:'finding-1',classification:'subjective_judgment',criterion:'hierarchy',verdict:'fail',
        evidenceRef:'shot-mobile',decisionId:'map',explanation:'Map obscures CTA'}],overallState:'review_required'}});
    const critiqueM=await put('evaluation','critique-1',critique);
    await checkpoint('critique',critiqueM);
    fenceEpoch=2;
    const summary=await getCreativeStudioSummary({store,auth,tenantId:'tenant-1',objectiveId:'objective-1',siteId:'site-1',revisionId:'rev-1'});
    assert.equal(summary.history.length,6);assert.equal(summary.direction.length,4);
    await assert.rejects(admitTargetedRevision({store,auth,concept,critique,authorization,providerRegistry,
      critiqueArtifactId:'critique-1',iteration:0,revisionId:'rev-2',expectedPointerVersion:1,fenceEpoch:1,logicalKey:'revision-1'}),{code:'sketch_stale_fence'});
    fenceEpoch=1;
    const admitted=await admitTargetedRevision({store,auth,concept,critique,authorization,providerRegistry,
      critiqueArtifactId:'critique-1',iteration:0,revisionId:'rev-2',expectedPointerVersion:1,fenceEpoch:1,logicalKey:'revision-1'});
    assert.equal(admitted.revision.parent_revision_id,'rev-1');
    assert.deepEqual(admitted.plan.preservedDecisionIds,['cta']);
    assert.equal((await admitTargetedRevision({store,auth,concept,critique,authorization,providerRegistry,
      critiqueArtifactId:'critique-1',iteration:0,revisionId:'rev-2',expectedPointerVersion:1,fenceEpoch:1,logicalKey:'revision-1'})).revision.revision_id,'rev-2');
    await assert.rejects(admitTargetedRevision({store,auth,concept,critique,authorization,providerRegistry,
      critiqueArtifactId:'critique-1',iteration:0,revisionId:'rev-3',expectedPointerVersion:1,fenceEpoch:1,logicalKey:'revision-2'}),{code:'sketch_stale_pointer'});
  }finally{await db.end();}
});
