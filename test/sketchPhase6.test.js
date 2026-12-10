'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {createSketchArtifactManifestV1,sha256}=require('../packages/max/sketch/ArtifactManifest');
const {validateCanvasSelectionV1,validateStudioCollaborationTurnV1,fingerprintStudioTurn}=require('../packages/max/sketch/StudioCanvasContracts');
const {readStudioCanvas,readCanvasScreenshot,submitStudioTurn,readStudioEventCursor,saveStudioCanvasState}=require('../packages/max/sketch/StudioCanvas');
const tenantId='11',objectiveId='obj-1',siteId='site-1',taskId='task-1',delegationId='del-1',H='a'.repeat(64);
const auth={authenticated:true,tenantId,objectiveId,actorId:'actor-1'};
const selection={schemaVersion:'sketch.canvas.selection.v1',tenantId,objectiveId,siteId,revisionId:'rev-1',comparedRevisionId:null,viewport:'desktop',pagePath:'/',scaleMode:'fit'};
function fixture(){
  const sourceBytes=Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[{path:'/',html:'<!doctype html><h1>Design</h1>'},{path:'/about',html:'<!doctype html><h1>About</h1>'}]}));
  const png=Buffer.from('89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4890000000b49444154789c636000020000050001a5f645400000000049454e44ae426082','hex');
  const artifacts=new Map(),manifests=new Map();
  function add(revisionId,artifactId,kind,bytes,mimeType){const manifest=createSketchArtifactManifestV1({artifactId,kind,tenantId,objectiveId,siteId,revisionId,taskId,delegationId,parentArtifactId:null,
    blob:{blobId:`blob:${artifactId}`,sha256:sha256(bytes),bytes:bytes.length,mimeType},createdAt:'2026-12-10T00:00:00Z'});
    artifacts.set(artifactId,{manifest,bytes});manifests.set(revisionId,[...(manifests.get(revisionId)||[]),manifest]);return manifest;}
  const source=add('rev-1','source-1','source_bundle',sourceBytes,'application/json');
  const shots=['desktop','tablet','mobile'].map((viewport,i)=>{const artifactId=`shot-${viewport}`;add('rev-1',artifactId,'rendered_preview',png,'image/png');return {viewport,artifactId,sha256:sha256(png),width:[1440,768,390][i],height:[900,1024,844][i]};});
  const render={schemaVersion:'sketch.render.evidence.v1',jobId:'job-1',jobFingerprint:H,tenantId,objectiveId,taskId,delegationId,siteId,
    sourceRevisionId:'rev-1',sourceArtifactId:source.artifactId,sourceManifestHash:source.manifestHash,sourceContentHash:source.blob.sha256,
    profileId:'fixture-1',rendererVersion:'renderer-1',browserVersion:'browser-1',status:'completed',screenshots:shots,
    findings:[{viewport:'desktop',route:'/',criterion:'responsive_overflow',verdict:'pass',detail:'No overflow',simulated:false}],
    networkBlockedCount:0,formsSimulated:0,startedAt:'2026-12-10T00:00:00Z',completedAt:'2026-12-10T00:00:01Z'};
  add('rev-1','evaluation-1','evaluation',Buffer.from(JSON.stringify(render)),'application/json');
  const source2=add('rev-2','source-2','source_bundle',Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[{path:'/',html:'<!doctype html><h1>Second</h1>'}]})),'application/json');
  const rows=[{revision_id:'rev-1',parent_revision_id:null,created_at:'2026-12-10T00:00:00Z'},
    {revision_id:'rev-2',parent_revision_id:'rev-1',created_at:'2026-12-10T00:01:00Z'}];
  const db={queries:[],async query(sql,params){this.queries.push({sql,params});if(sql.includes('FROM sketch_sites'))return {rows:[{objective_id:objectiveId,current_revision_id:'rev-1',approved_revision_id:'rev-2'}]};
    if(sql.includes('FROM sketch_revisions'))return {rows};if(sql.includes('FROM sketch_artifact_events'))return {rows:[]};throw Error('unexpected SQL');}};
  const store={db,async listArtifacts(_auth,{revisionId}){return manifests.get(revisionId)||[];},async getArtifact(_auth,{artifactId}){const item=artifacts.get(artifactId);if(!item)throw Error('missing');return item;}};
  return {store,artifacts,manifests,png,source2,add};
}
test('CanvasSelectionV1 and collaboration contracts are closed and exact',()=>{
  assert.equal(validateCanvasSelectionV1(selection).viewport,'desktop');
  assert.throws(()=>validateCanvasSelectionV1({...selection,pagePath:'https://evil.test'}),/contract/);
  assert.throws(()=>validateCanvasSelectionV1({...selection,comparedRevisionId:'rev-1'}),/contract/);
  const turn={schemaVersion:'sketch.studio.turn.v1',tenantId,objectiveId,siteId,baseRevisionId:'rev-1',baseManifestHash:H,
    conversationSessionId:null,turnId:'turn-1',idempotencyKey:'key-1',text:'Make the hero clearer',selectedFindingRefs:['finding:0']};
  assert.equal(fingerprintStudioTurn(turn).length,64);assert.throws(()=>validateStudioCollaborationTurnV1({...turn,extra:true}),/contract/);
  assert.throws(()=>validateStudioCollaborationTurnV1({...turn,selectedFindingRefs:['finding:0','finding:0']}),/contract/);
  const accessor=['finding:0'];Object.defineProperty(accessor,'0',{get(){throw Error('must not execute');}});
  assert.throws(()=>validateStudioCollaborationTurnV1({...turn,selectedFindingRefs:accessor}),/contract/);
});
test('canvas reads verified artifacts, exact revisions, screenshot hashes and comparison without writes',async()=>{
  const f=fixture();const view=await readStudioCanvas({store:f.store,auth,rawSelection:{...selection,comparedRevisionId:'rev-2'}});
  assert.equal(view.selected.render.screenshots.length,3);assert.equal(view.compared.state,'approved');assert.equal(view.changed,true);
  assert.deepEqual(view.comparison.changedViews,[]); // no second render evidence means no claimed visual localization
  assert.deepEqual(view.selected.pages,['/','/about']);
  f.add('rev-2','receipt-1','publication_receipt',Buffer.from('{}'),'application/json');
  const receiptView=await readStudioCanvas({store:f.store,auth,rawSelection:{...selection,revisionId:'rev-2'}});
  assert.equal(receiptView.selected.state,'approved');assert.equal(receiptView.selected.publicationState,'receipt_unverified');
  const bytes=await readCanvasScreenshot({store:f.store,auth,rawSelection:selection,artifactId:'shot-desktop',expectedHash:sha256(f.png)});
  assert.deepEqual(bytes,f.png);assert.ok(f.store.db.queries.every(q=>/^SELECT/.test(q.sql.trim())));
  await assert.rejects(readStudioCanvas({store:f.store,auth:{...auth,tenantId:'12'},rawSelection:selection}),/forbidden/);
  await assert.rejects(readCanvasScreenshot({store:f.store,auth,rawSelection:selection,artifactId:'shot-tablet',expectedHash:sha256(f.png)}),/not_found/);
  f.artifacts.get('shot-desktop').bytes=Buffer.from('tampered');
  await assert.rejects(readCanvasScreenshot({store:f.store,auth,rawSelection:selection,artifactId:'shot-desktop',expectedHash:sha256(f.png)}),/integrity/);
});
test('collaboration replays once, rejects conflict and stale baseline, and blocks absent canonical adapter',async()=>{
  const f=fixture();const base=(await readStudioCanvas({store:f.store,auth,rawSelection:selection})).selected.revisionHash;
  const turn={schemaVersion:'sketch.studio.turn.v1',tenantId,objectiveId,siteId,baseRevisionId:'rev-1',baseManifestHash:base,
    conversationSessionId:null,turnId:'turn-1',idempotencyKey:'key-1',text:'Make the hero clearer',selectedFindingRefs:['finding:0']};
  const ledger={seen:new Map(),async executeOnce({idempotencyKey,fingerprint},fn){const prior=this.seen.get(idempotencyKey);
    if(prior){if(prior.fingerprint!==fingerprint)throw Error('replay_conflict');return prior.result;}
    const result=await fn();this.seen.set(idempotencyKey,{fingerprint,result});return result;}};
  let calls=0;const maxTurn=async({turn:admitted,selectedFindings})=>{calls++;assert.equal(admitted.objectiveId,objectiveId);assert.equal(selectedFindings.length,1);
    return {schemaVersion:'sketch.studio.feedback.v1',turnId:turn.turnId,status:'clarification_required',conversationSessionId:'session-1',reply:'Which headline?',taskId:null,revisionId:'rev-1',clarification:'Choose a headline',uncertainty:''};};
  const first=await submitStudioTurn({store:f.store,auth,rawTurn:turn,ledger,maxTurn});
  const replay=await submitStudioTurn({store:f.store,auth,rawTurn:turn,ledger,maxTurn});
  assert.deepEqual(replay,first);assert.equal(calls,1);
  await assert.rejects(submitStudioTurn({store:f.store,auth,rawTurn:{...turn,text:'Different'},ledger,maxTurn}),/replay_conflict/);
  await assert.rejects(submitStudioTurn({store:f.store,auth,rawTurn:{...turn,idempotencyKey:'key-2',baseManifestHash:H},ledger,maxTurn}),/stale_baseline/);
  const blocked=await submitStudioTurn({store:f.store,auth,rawTurn:{...turn,idempotencyKey:'key-3'},ledger:null,maxTurn:null});assert.equal(blocked.status,'blocked');
});
test('event cursor is tenant and objective scoped',async()=>{
  const f=fixture();const result=await readStudioEventCursor({db:f.store.db,auth,tenantId,objectiveId,siteId,cursor:0});assert.equal(result.cursor,0);
  await assert.rejects(readStudioEventCursor({db:f.store.db,auth,tenantId:'12',objectiveId,siteId,cursor:0}),/forbidden/);
});
test('snapshot compare-and-set preserves durable task identity and rejects stale presentation state',async()=>{
  let row={snapshot:{schemaVersion:'sketch.studio.snapshot.v1',tenantId,actorId:'actor-1',objectiveId,siteId,
    selectedRevisionId:'rev-1',comparedRevisionId:null,viewport:'desktop',inspectorOpen:false,
    taskId:'task-1',originView:'max_workspace',version:2},objective_id:objectiveId};
  const db={async query(sql,params){if(sql.includes('FROM sketch_studio_views v'))return {rows:[row]};
    if(sql.includes('FROM sketch_sites'))return {rows:[{objective_id:objectiveId}]};
    if(sql.includes('FROM sketch_revisions'))return {rows:[{'?column?':1}]};
    if(sql.includes('SELECT version FROM sketch_studio_views'))return {rows:[{version:row.snapshot.version}]};
    if(sql.includes('INSERT INTO sketch_studio_views')){assert.equal(params[5],2);row={...row,snapshot:{...JSON.parse(params[4]),version:3}};return {rows:[{version:3}]};}
    throw Error(`unexpected query ${sql}`);}};
  const store={db,tx:fn=>fn(db)};
  const saved=await saveStudioCanvasState({store,auth,rawSelection:{...selection,comparedRevisionId:'rev-2',viewport:'mobile'},version:2,inspectorOpen:true});
  assert.equal(saved.version,3);assert.equal(saved.taskId,'task-1');assert.equal(saved.originView,'max_workspace');assert.equal(saved.viewport,'mobile');
  await assert.rejects(saveStudioCanvasState({store,auth,rawSelection:selection,version:2,inspectorOpen:false}),/stale_snapshot/);
});
