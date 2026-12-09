'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const express = require('express');
const { createSketchArtifactManifestV1, validateSketchArtifactManifestV1, sha256 } = require('../packages/max/sketch/ArtifactManifest');
const { SketchArtifactStore, createMemoryPrivateBlobs } = require('../packages/max/sketch/ArtifactStore');
const { validateSketchStudioSnapshotV1 } = require('../packages/max/sketch/StudioSnapshot');
const { createSketchPreviewRouter } = require('../packages/max/sketch/PreviewRouter');

const auth = { authenticated:true, tenantId:'tenant-1', actorId:'operator-1', canWrite:true, canApprove:true };
const other = { ...auth, tenantId:'tenant-2' };
const bytes = Buffer.from('<!doctype html><title>Preview</title>');
const digest = sha256(bytes);
function manifest(kind = 'rendered_preview') {
  return createSketchArtifactManifestV1({ artifactId:'artifact-1', kind, tenantId:'tenant-1', objectiveId:'objective-1',
    taskId:'task-1', delegationId:'delegation-1', siteId:'site-1', revisionId:'revision-1', parentArtifactId:null,
    blob:{ blobId:'blob-1', sha256:digest, bytes:bytes.length, mimeType:'text/html' }, createdAt:'2030-01-01T00:00:00.000Z' });
}

test('manifest is canonical, immutable, tenant-bound and detects tampering', () => {
  const m = manifest();
  assert.equal(Object.isFrozen(m.blob), true);
  assert.deepEqual(validateSketchArtifactManifestV1(JSON.parse(JSON.stringify(m))), m);
  assert.throws(() => validateSketchArtifactManifestV1({ ...m, tenantId:'tenant-2' }), /manifestHash/);
  assert.throws(() => validateSketchArtifactManifestV1({ ...m, blob:{ ...m.blob, sha256:'0'.repeat(64) } }), /manifestHash/);
  assert.throws(() => validateSketchArtifactManifestV1({ ...m, storageKey:'public/file.html' }), /manifest/);
});

test('private blob interface and store reject cross-tenant and corrupted content', async () => {
  const blobs = createMemoryPrivateBlobs();
  const m = manifest();
  const db = { connect:async()=>({query:async()=>({rows:[]}),release(){}}), query:async()=>({rows:[{manifest:m,state:'committed'}]}) };
  const store = new SketchArtifactStore({db,privateBlobs:blobs,taskFenceReader:async()=>null});
  await blobs.putPrivate({tenantId:'tenant-1',blobId:'blob-1',bytes});
  await assert.rejects(store.getArtifact(other,{tenantId:'tenant-1',artifactId:'artifact-1'}), {code:'sketch_unauthorized'});
  assert.deepEqual((await store.getArtifact(auth,{tenantId:'tenant-1',artifactId:'artifact-1'})).bytes, bytes);
  blobs.corruptForTest('tenant-1','blob-1',Buffer.from('changed'));
  await assert.rejects(store.getArtifact(auth,{tenantId:'tenant-1',artifactId:'artifact-1'}), {code:'sketch_content_mismatch'});
});

test('store requires a trusted fence reader and refuses stale task ownership', async () => {
  const blobs = createMemoryPrivateBlobs();
  assert.throws(() => new SketchArtifactStore({db:{connect(){}},privateBlobs:blobs}), {code:'sketch_fence_reader_required'});
  const store = new SketchArtifactStore({db:{connect(){}},privateBlobs:blobs,
    taskFenceReader:async()=>({tenantId:'tenant-1',objectiveId:'objective-1',delegationId:'delegation-1',fenceEpoch:7,active:true})});
  await store.assertFence(null,{tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',fenceEpoch:7});
  await assert.rejects(store.assertFence(null,{tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',fenceEpoch:6}), {code:'sketch_stale_fence'});
});

test('staging can retry after metadata interruption without changing private bytes', async () => {
  const blobs=createMemoryPrivateBlobs();
  let attempts=0;
  let saved;
  const db={connect:async()=>({query:async()=>({rows:[]}),release(){}}),query:async(sql,values)=>{
    if (sql.startsWith('SELECT')) return {rows:saved?[saved]:[]};
    attempts++;
    if (attempts===1) throw new Error('interrupted metadata insert');
    saved={sha256:values[2],byte_length:values[3],mime_type:values[4],storage_ref:values[5]};
    return {rows:[]};
  }};
  const store=new SketchArtifactStore({db,privateBlobs:blobs,taskFenceReader:async()=>null});
  const args={tenantId:'tenant-1',blobId:'retry-1',bytes,mimeType:'text/html'};
  await assert.rejects(store.stageBlob(auth,args),/interrupted/);
  const ref=await store.stageBlob(auth,args);
  assert.equal(ref.sha256,digest);
  assert.deepEqual(await blobs.getPrivate(args),bytes);
});

test('snapshot keeps presentation state only and rejects stale or cross-context shape', () => {
  const s = validateSketchStudioSnapshotV1({schemaVersion:'sketch.studio.snapshot.v1',tenantId:'tenant-1',actorId:'operator-1',
    objectiveId:'objective-1',siteId:'site-1',selectedRevisionId:'revision-1',comparedRevisionId:null,
    viewport:'tablet',inspectorOpen:false,taskId:'task-1',originView:'living-workspace',version:0});
  assert.equal(Object.isFrozen(s),true);
  assert.throws(()=>validateSketchStudioSnapshotV1({...s,viewport:'wide'}),/presentation/);
  assert.throws(()=>validateSketchStudioSnapshotV1({...s,executionCommand:'run'}),/snapshot/);
});

test('preview router authorizes, isolates rendered content and discloses no storage key', async () => {
  const app = express();
  const m = manifest();
  app.use(createSketchPreviewRouter({store:{getArtifact:async(a,{artifactId})=>{
    if (a.tenantId !== 'tenant-1' || artifactId !== 'artifact-1') { const e=new Error(); e.code='sketch_artifact_missing'; throw e; }
    return {manifest:m,bytes};
  }},authorize:async(req)=>req.headers.authorization==='allowed'?auth:req.headers.authorization==='other'?other:null}));
  const server = await new Promise(resolve => {
    const listener = app.listen(0,'127.0.0.1',()=>resolve(listener));
  });
  try {
    const url = `http://127.0.0.1:${server.address().port}/preview/artifact-1`;
    assert.equal((await fetch(url)).status,403);
    assert.equal((await fetch(url,{headers:{authorization:'other'}})).status,404);
    assert.equal((await fetch(url.replace('artifact-1','guessed'),{headers:{authorization:'allowed'}})).status,404);
    const ok = await fetch(url,{headers:{authorization:'allowed'}});
    assert.equal(ok.status,200);
    assert.equal(await ok.text(),bytes.toString());
    assert.match(ok.headers.get('content-security-policy'),/sandbox allow-scripts/);
    assert.doesNotMatch(ok.headers.get('content-security-policy'),/allow-same-origin/);
    assert.match(ok.headers.get('content-security-policy'),/connect-src 'none'/);
    assert.equal(ok.headers.get('cache-control'),'private, no-store');
  } finally { await new Promise(resolve=>server.close(resolve)); }
});

test('migration defines six tenant-scoped tables, immutable history and no startup application', () => {
  const sql = fs.readFileSync(path.join(__dirname,'../migrations/2026-12-09-sketch-artifact-foundation.sql'),'utf8');
  for (const table of ['sketch_sites','sketch_revisions','sketch_artifacts','sketch_blob_refs','sketch_artifact_events','sketch_studio_views']) {
    assert.match(sql,new RegExp(`CREATE TABLE IF NOT EXISTS ${table} \\(`));
  }
  assert.match(sql,/sketch_artifacts_immutable/);
  assert.match(sql,/sketch_events_immutable/);
  assert.match(sql,/FOREIGN KEY \(tenant_id, site_id, parent_revision_id\)/);
  const server = fs.readFileSync(path.join(__dirname,'../server.js'),'utf8');
  assert.doesNotMatch(server,/2026-12-09-sketch-artifact-foundation/);
});
