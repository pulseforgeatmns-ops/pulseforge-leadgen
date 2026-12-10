'use strict';
const test=require('node:test');const assert=require('node:assert/strict');const fs=require('node:fs');const path=require('node:path');
const {Pool}=require('pg');
const {SketchArtifactStore,createMemoryPrivateBlobs}=require('../packages/max/sketch/ArtifactStore');
const {createSketchArtifactManifestV1,sha256}=require('../packages/max/sketch/ArtifactManifest');
const {readStudioCanvas,readCanvasScreenshot,saveStudioCanvasState,readStudioEventCursor}=require('../packages/max/sketch/StudioCanvas');
const url=process.env.SKETCH_TEST_DATABASE_URL;
test('isolated PostgreSQL: Phase 6 canvas, tenant scope, hash verification, snapshot CAS and event cursor',{
  skip:!url&&'requires isolated SKETCH_TEST_DATABASE_URL',timeout:120000,
},async()=>{
  assert.ok(['127.0.0.1','localhost'].includes(new URL(url).hostname));
  const db=new Pool({connectionString:url}),blobs=createMemoryPrivateBlobs();
  const store=new SketchArtifactStore({db,privateBlobs:blobs,taskFenceReader:async()=>({tenantId:'tenant-1',objectiveId:'objective-1',delegationId:'delegation-1',fenceEpoch:1,active:true})});
  const auth={authenticated:true,tenantId:'tenant-1',objectiveId:'objective-1',actorId:'operator-1',canWrite:true};
  const selection={schemaVersion:'sketch.canvas.selection.v1',tenantId:'tenant-1',objectiveId:'objective-1',siteId:'site-1',revisionId:'rev-1',comparedRevisionId:null,viewport:'desktop',pagePath:'/',scaleMode:'fit'};
  try{
    await db.query(fs.readFileSync(path.join(__dirname,'../migrations/2026-12-09-sketch-artifact-foundation.sql'),'utf8'));
    await store.createSite(auth,{tenantId:'tenant-1',siteId:'site-1',objectiveId:'objective-1'});
    await store.createRevision(auth,{tenantId:'tenant-1',siteId:'site-1',revisionId:'rev-1',parentRevisionId:null,objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',fenceEpoch:1,logicalKey:'root',inputFingerprint:'a'.repeat(64),expectedPointerVersion:0});
    async function put(artifactId,kind,bytes,mimeType){const ref=await store.stageBlob(auth,{tenantId:'tenant-1',blobId:`blob:${artifactId}`,bytes,mimeType});
      const manifest=createSketchArtifactManifestV1({artifactId,kind,tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',siteId:'site-1',revisionId:'rev-1',parentArtifactId:null,blob:ref,createdAt:'2026-12-10T00:00:00Z'});
      await store.commitArtifact(auth,{manifest,logicalKey:artifactId});return manifest;}
    const sourceBytes=Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[{path:'/',html:'<h1>Fixture</h1>'}]}));
    const source=await put('source-1','source_bundle',sourceBytes,'application/json');
    const png=Buffer.from('89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4890000000b49444154789c636000020000050001a5f645400000000049454e44ae426082','hex');
    const shots=[];for(const [viewport,width,height] of [['desktop',1440,900],['tablet',768,1024],['mobile',390,844]]){
      const artifactId=`shot-${viewport}`;await put(artifactId,'rendered_preview',png,'image/png');shots.push({viewport,artifactId,sha256:sha256(png),width,height});}
    const evidence={schemaVersion:'sketch.render.evidence.v1',jobId:'job-1',jobFingerprint:'b'.repeat(64),tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',siteId:'site-1',sourceRevisionId:'rev-1',sourceArtifactId:'source-1',sourceManifestHash:source.manifestHash,sourceContentHash:source.blob.sha256,profileId:'fixture-1',rendererVersion:'fixture-1',browserVersion:'fixture-1',status:'completed',screenshots:shots,findings:[],networkBlockedCount:0,formsSimulated:0,startedAt:'2026-12-10T00:00:00Z',completedAt:'2026-12-10T00:00:01Z'};
    await put('evaluation-1','evaluation',Buffer.from(JSON.stringify(evidence)),'application/json');
    const view=await readStudioCanvas({store,auth,rawSelection:selection});assert.equal(view.selected.render.screenshots.length,3);
    assert.deepEqual(await readCanvasScreenshot({store,auth,rawSelection:selection,artifactId:'shot-desktop',expectedHash:sha256(png)}),png);
    await assert.rejects(readStudioCanvas({store,auth:{...auth,tenantId:'tenant-2'},rawSelection:selection}),{code:'sketch_studio_forbidden'});
    await assert.rejects(readCanvasScreenshot({store,auth,rawSelection:selection,artifactId:'shot-desktop',expectedHash:'0'.repeat(64)}),{code:'sketch_canvas_not_found'});
    const snapshot=await saveStudioCanvasState({store,auth,rawSelection:selection,version:0,inspectorOpen:true});assert.equal(snapshot.version,1);
    await assert.rejects(saveStudioCanvasState({store,auth,rawSelection:selection,version:0,inspectorOpen:false}),{code:'sketch_studio_stale_snapshot'});
    const events=await readStudioEventCursor({db,auth,tenantId:'tenant-1',objectiveId:'objective-1',siteId:'site-1',cursor:0});assert.ok(events.events.length>=1);
  }finally{await db.end();}
});
