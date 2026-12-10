'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { SketchArtifactStore, createMemoryPrivateBlobs } = require('../packages/max/sketch/ArtifactStore');
const { createSketchArtifactManifestV1 } = require('../packages/max/sketch/ArtifactManifest');
const { saveStudioSnapshot, restoreStudioSnapshot, restoreStudioState } = require('../packages/max/sketch/StudioSnapshot');

const url = process.env.SKETCH_TEST_DATABASE_URL;
test('isolated PostgreSQL: schema, immutable artifacts, replay, CAS, recovery and snapshot', {
  skip: !url && 'SKETCH_TEST_DATABASE_URL is required; production DATABASE_URL is never used', timeout:120000,
}, async () => {
  const endpoint = new URL(url);
  assert.ok(['127.0.0.1','localhost'].includes(endpoint.hostname), 'only local isolated PostgreSQL is allowed');
  const db = new Pool({connectionString:url});
  const blobs = createMemoryPrivateBlobs();
  let fenceEpoch = 1;
  const store = new SketchArtifactStore({db,privateBlobs:blobs,taskFenceReader:async(q,{tenantId,taskId})=>({
    tenantId,taskId,objectiveId:'objective-1',delegationId:'delegation-1',fenceEpoch,active:true,
  })});
  const auth = {authenticated:true,tenantId:'tenant-1',actorId:'operator-1',canWrite:true,canApprove:true};
  const other = {...auth,tenantId:'tenant-2'};
  const schema = fs.readFileSync(path.join(__dirname,'../migrations/2026-12-09-sketch-artifact-foundation.sql'),'utf8');
  try {
    await db.query(schema); await db.query(schema);
    await store.createSite(auth,{tenantId:'tenant-1',siteId:'site-1',objectiveId:'objective-1'});
    const root = {tenantId:'tenant-1',siteId:'site-1',revisionId:'rev-1',parentRevisionId:null,
      objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',fenceEpoch:1,
      logicalKey:'root',inputFingerprint:'a'.repeat(64),expectedPointerVersion:0};
    await store.createRevision(auth,root);
    assert.equal((await store.createRevision(auth,root)).revision_id,'rev-1');
    await store.createSite(auth,{tenantId:'tenant-1',siteId:'site-concurrent',objectiveId:'objective-1'});
    const races=await Promise.allSettled(['race-a','race-b'].map((revisionId)=>store.createRevision(auth,{
      ...root,siteId:'site-concurrent',revisionId,logicalKey:revisionId,expectedPointerVersion:0,
    })));
    assert.equal(races.filter(x=>x.status==='fulfilled').length,1);
    assert.equal(races.filter(x=>x.status==='rejected' && x.reason.code==='sketch_stale_pointer').length,1);
    await assert.rejects(store.createRevision(auth,{...root,revisionId:'rev-2',logicalKey:'another',expectedPointerVersion:0}),{code:'sketch_stale_pointer'});
    fenceEpoch=2;
    assert.equal((await store.createRevision(auth,root)).revision_id,'rev-1'); // exact replay is read-only
    await assert.rejects(store.createRevision(auth,{...root,revisionId:'rev-2',logicalKey:'another',expectedPointerVersion:1}),{code:'sketch_stale_fence'});
    fenceEpoch=1;
    const b=Buffer.from('<!doctype html><title>Test</title>');
    const ref=await store.stageBlob(auth,{tenantId:'tenant-1',blobId:'blob-1',bytes:b,mimeType:'text/html'});
    assert.deepEqual(await store.stageBlob(auth,{tenantId:'tenant-1',blobId:'blob-1',bytes:b,mimeType:'text/html'}),ref);
    await assert.rejects(store.stageBlob(auth,{tenantId:'tenant-1',blobId:'blob-1',bytes:Buffer.from('different'),mimeType:'text/html'}),{code:'sketch_blob_conflict'});
    const m=createSketchArtifactManifestV1({artifactId:'artifact-1',kind:'rendered_preview',tenantId:'tenant-1',
      objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',siteId:'site-1',revisionId:'rev-1',
      parentArtifactId:null,blob:ref,createdAt:'2030-01-01T00:00:00.000Z'});
    await store.commitArtifact(auth,{manifest:m,logicalKey:'preview'});
    assert.equal((await store.commitArtifact(auth,{manifest:m,logicalKey:'preview'})).manifestHash,m.manifestHash);
    fenceEpoch=2;
    assert.equal((await store.commitArtifact(auth,{manifest:m,logicalKey:'preview'})).artifactId,'artifact-1');
    fenceEpoch=1;
    await assert.rejects(store.commitArtifact(auth,{manifest:{...m,artifactId:'artifact-2',manifestHash:m.manifestHash},logicalKey:'other'}),/manifestHash/);
    assert.deepEqual((await store.getArtifact(auth,{tenantId:'tenant-1',artifactId:'artifact-1'})).bytes,b);
    await assert.rejects(store.getArtifact(other,{tenantId:'tenant-1',artifactId:'artifact-1'}),{code:'sketch_unauthorized'});
    await assert.rejects(store.getArtifact(other,{tenantId:'tenant-2',artifactId:'artifact-1'}),{code:'sketch_artifact_missing'});
    await assert.rejects(db.query("UPDATE sketch_artifacts SET kind='evaluation' WHERE artifact_id='artifact-1'"),/immutable/);
    const approvalRef=await store.stageBlob(auth,{tenantId:'tenant-1',blobId:'blob-approval',bytes:Buffer.from('{}'),mimeType:'application/json'});
    const approval=createSketchArtifactManifestV1({...m,artifactId:'approval-1',kind:'approval_record',blob:approvalRef,
      parentArtifactId:'artifact-1',approvalBinding:{approvedArtifactId:'artifact-1',approvedManifestHash:m.manifestHash,
        actorId:'operator-1',approvalRef:'operator-approval-1'}});
    await store.commitArtifact(auth,{manifest:approval,logicalKey:'approval'});
    await store.approveRevision(auth,{tenantId:'tenant-1',siteId:'site-1',revisionId:'rev-1',approvalArtifactId:'approval-1',expectedPointerVersion:1});
    await assert.rejects(store.approveRevision(auth,{tenantId:'tenant-1',siteId:'site-1',revisionId:'rev-1',approvalArtifactId:'approval-1',expectedPointerVersion:1}),{code:'sketch_stale_pointer'});
    await assert.rejects(store.approveRevision(other,{tenantId:'tenant-1',siteId:'site-1',revisionId:'rev-1',approvalArtifactId:'approval-1',expectedPointerVersion:2}),{code:'sketch_unauthorized'});
    const child={...root,revisionId:'rev-2',parentRevisionId:'rev-1',logicalKey:'child',expectedPointerVersion:2};
    await store.createRevision(auth,child);
    assert.equal((await store.compareRevisions(auth,{tenantId:'tenant-1',siteId:'site-1',leftId:'rev-1',rightId:'rev-2'})).changed,true);
    await store.recoverRevision(auth,{tenantId:'tenant-1',siteId:'site-1',revisionId:'rev-1',expectedPointerVersion:3});
    const site=(await db.query("SELECT * FROM sketch_sites WHERE tenant_id='tenant-1' AND site_id='site-1'")).rows[0];
    assert.equal(site.current_revision_id,'rev-1'); assert.equal(site.approved_revision_id,'rev-1');
    const snapshot={schemaVersion:'sketch.studio.snapshot.v1',tenantId:'tenant-1',actorId:'operator-1',objectiveId:'objective-1',
      siteId:'site-1',selectedRevisionId:'rev-1',comparedRevisionId:'rev-2',viewport:'desktop',inspectorOpen:false,
      taskId:'task-1',originView:'living-workspace',version:0};
    await saveStudioSnapshot(store,auth,snapshot);
    assert.equal((await restoreStudioSnapshot(store,auth,{tenantId:'tenant-1',actorId:'operator-1',siteId:'site-1'})).comparedRevisionId,'rev-2');
    const restored=await restoreStudioState(store,auth,{tenantId:'tenant-1',actorId:'operator-1',siteId:'site-1'},
      async({tenantId,objectiveId,taskId})=>({tenantId,objectiveId,taskId,state:'recovery_required'}));
    assert.equal(restored.task.state,'recovery_required');
    await assert.rejects(restoreStudioState(store,auth,{tenantId:'tenant-1',actorId:'operator-1',siteId:'site-1'},
      async()=>({tenantId:'tenant-2',objectiveId:'objective-1',taskId:'task-1',state:'running'})),/task/);
    await assert.rejects(saveStudioSnapshot(store,auth,snapshot),/stale_version/);
    await assert.rejects(saveStudioSnapshot(store,{...auth,actorId:'operator-2'},
      {...snapshot,actorId:'operator-2',version:7}),/stale_version/);
    assert.ok((await store.listEvents(auth,{tenantId:'tenant-1',siteId:'site-1'})).length>=5);
  } finally { await db.end(); }
});
