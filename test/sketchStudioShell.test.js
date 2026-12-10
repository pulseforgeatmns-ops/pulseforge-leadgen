'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { validateStudioOpenIntentV1, validateWorkspaceReturnContextV1, readStudioShell } = require('../packages/max/sketch/StudioShell');

const intent = { schemaVersion:'sketch.studio.open.v1', tenantId:'11', objectiveId:'obj-1', siteId:'site-1', entry:'sketch_objective', revisionId:null, artifactId:null };
const auth = { authenticated:true, tenantId:'11', actorId:'actor-1' };
function dbFor({ objectiveId='obj-1', snapshot=null, revision=true, artifact=true, task=null } = {}) {
  const calls=[];
  return { calls, async query(sql,params) {
    calls.push({ sql,params });
    if (sql.includes('FROM sketch_sites WHERE')) return { rows:[{ objective_id:objectiveId,current_revision_id:'rev-1',approved_revision_id:null }] };
    if (sql.includes('FROM sketch_revisions') && sql.includes('objective_id=$3')) return { rows:revision?[{ '?column?':1 }]:[] };
    if (sql.includes('FROM sketch_artifacts a')) return { rows:artifact?[{ '?column?':1 }]:[] };
    if (sql.includes('FROM sketch_studio_views')) return { rows:snapshot?[{ snapshot,objective_id:objectiveId }]:[] };
    if (sql.includes('FROM sketch_revisions')) return { rows:revision?[{ '?column?':1 }]:[] };
    if (sql.includes('FROM max_durable_execution_tasks')) return { rows:task?[{ id:task.taskId,tenant_id:task.tenantId,objective_id:task.objectiveId,state:task.state }]:[] };
    throw Error('unexpected query '+sql);
  } };
}
const snapshot = { schemaVersion:'sketch.studio.snapshot.v1', tenantId:'11',actorId:'actor-1',objectiveId:'obj-1',siteId:'site-1',selectedRevisionId:'rev-1',comparedRevisionId:null,viewport:'tablet',inspectorOpen:false,taskId:'11111111-1111-1111-1111-111111111111',originView:'living_workspace',version:2 };

test('closed Studio intent and return contracts', () => {
  assert.equal(validateStudioOpenIntentV1(intent).siteId,'site-1');
  for (const entry of ['max_conversation','sketch_objective','objective_artifact','command_deck_link']) {
    assert.equal(validateStudioOpenIntentV1({ ...intent,entry,artifactId:entry==='objective_artifact'?'art-1':null }).entry,entry);
  }
  assert.throws(() => validateStudioOpenIntentV1({ ...intent,extra:true }), /invalid/);
  assert.throws(() => validateStudioOpenIntentV1({ ...intent,tenantId:'../11' }), /invalid/);
  assert.throws(() => validateStudioOpenIntentV1({ ...intent,entry:'objective_artifact' }), /invalid/);
  const result=validateWorkspaceReturnContextV1({ schemaVersion:'sketch.workspace.return.v1',view:'max_workspace',focusId:'mxAskInput',scrollX:0,scrollY:80,maxWasOpen:true,maxDraft:'Keep this draft' });
  assert.equal(result.maxDraft,'Keep this draft');
  assert.throws(() => validateWorkspaceReturnContextV1({ ...result,taskId:'x' }), /invalid/);
});

test('read-only shell binds site, revision, artifact, snapshot and task to one tenant/objective', async () => {
  const db=dbFor({ snapshot,task:{ taskId:snapshot.taskId,tenantId:'11',objectiveId:'obj-1',state:'running' } });
  const result=await readStudioShell({ db,auth,intent:{ ...intent,entry:'objective_artifact',revisionId:'rev-1',artifactId:'art-1' } });
  assert.equal(result.snapshot.viewport,'tablet'); assert.equal(result.task.state,'running');
  assert.ok(db.calls.every(c=>!/^\s*(INSERT|UPDATE|DELETE|POST)\b/i.test(c.sql)));
  assert.ok(db.calls.every(c=>c.params[0]==='11'));
  await assert.rejects(readStudioShell({ db,auth:{ ...auth,tenantId:'12' },intent }), /forbidden/);
  await assert.rejects(readStudioShell({ db:dbFor({ objectiveId:'other' }),auth,intent }), /not_found/);
  await assert.rejects(readStudioShell({ db:dbFor({ revision:false }),auth,intent:{ ...intent,revisionId:'rev-2' } }), /not_found/);
  await assert.rejects(readStudioShell({ db:dbFor({ artifact:false }),auth,intent:{ ...intent,entry:'objective_artifact',artifactId:'art-2' } }), /not_found/);
});

test('snapshot and durable task mismatches fail closed', async () => {
  await assert.rejects(readStudioShell({ db:dbFor({ snapshot:{ ...snapshot,tenantId:'12' } }),auth,intent }), /snapshot/);
  await assert.rejects(readStudioShell({ db:dbFor({ snapshot,task:{ taskId:snapshot.taskId,tenantId:'12',objectiveId:'obj-1',state:'completed' } }),auth,intent }), /snapshot/);
});
