'use strict';

const {test,before,after} = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
const objectives = require('../services/operatorObjectives');
const A = require('../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');
const C = require('../packages/max/objectiveOrchestration/ObjectiveContract');
const {createDurableExecutionOwnership} = require('../services/maxReliability/durableExecutionOwnership');
const {createStageAService} = require('../packages/max/sketch/StageAAdmission');
const {createSketchAdmissionProposalV1,createSketchAdmissionContextSnapshotV1} = require('../packages/max/sketch/StageAContracts');
const {createExecutionRequest} = require('../packages/acquisition-mission/ExecutionRequest');
const {routeExecutionRequest} = require('../packages/acquisition-mission/ExecutionRouter');
const {createDefaultCapabilityRegistry} = require('../packages/max/specialistDelegation/CapabilityRegistry');
const {execFileSync} = require('node:child_process');
const {Pool} = require('pg');
const objectivePolicy = require('../services/maxReliability/objectiveAdmissionAuthorization');

const H='a'.repeat(64); const FUTURE='2030-01-01T00:00:00.000Z';
let fx, store, stageA, fixtureGrant=true;
before(async () => {
  const migrations=[...F.BASE,F.C1,F.C2,F.D1,'2026-12-09-sketch-artifact-foundation.sql',
    '2026-12-10-sketch-stage-a-admission.sql','2026-12-10-sketch-stage-b-turns.sql'];
  try { fx=await F.setup('sketch-stage-b-',{migrations}); }
  catch (cause) {
    if (!/initdb and pg_ctl are required/.test(cause.message)) throw cause;
    const name=`sketch-stage-b-${process.pid}`;
    execFileSync('docker',['run','-d','--rm','--name',name,'-e','POSTGRES_PASSWORD=stageb_test',
      '-e','POSTGRES_DB=stageb_test','-p','127.0.0.1:55440:5432','postgres:18-alpine'],{stdio:'ignore'});
    const pool=new Pool({connectionString:'postgresql://postgres:stageb_test@127.0.0.1:55440/stageb_test',max:16});
    let ready=false;
    for(let i=0;i<50;i++) { try { await pool.query('SELECT 1'); ready=true; break; } catch (_) { await new Promise(r=>setTimeout(r,100)); } }
    if (!ready) throw new Error('Disposable Docker PostgreSQL did not start');
    for(const file of migrations) await pool.query(F.MIG(file));
    const saved={auth:objectivePolicy.authorizeObjectiveAdmission,a:process.env.MAX_AUTONOMOUS_OBJECTIVES,d:process.env.MAX_DURABLE_TASKS};
    process.env.MAX_AUTONOMOUS_OBJECTIVES='true'; process.env.MAX_DURABLE_TASKS='true';
    objectivePolicy.authorizeObjectiveAdmission=async (_db,actor,tenantId) =>
      actor?.id && actor.authorizedTenantId===tenantId ? {authorized:true,policy:'isolated_stage_b_fixture',actorId:actor.id} : {authorized:false};
    const q=async(sql,args=[]) => (await pool.query(sql,args)).rows;
    fx={pool,tasks:createDurableExecutionOwnership(pool),q,n:async(sql,args=[])=>Number((await q(sql,args))[0].n),
      close:async()=>{objectivePolicy.authorizeObjectiveAdmission=saved.auth;
        for(const [k,v] of [['MAX_AUTONOMOUS_OBJECTIVES',saved.a],['MAX_DURABLE_TASKS',saved.d]])
          if(v===undefined) delete process.env[k]; else process.env[k]=v;
        await pool.end();execFileSync('docker',['stop',name],{stdio:'ignore'});}};
  }
  stageA=createStageAService({db:fx.pool,fixtureOnly:true,authorize:async ({context,proposal:p}) => context.tenantId===p.tenantId,
    resolveContext:async ({proposal:p}) => ({authoritative:true,synthetic:true,snapshot:createSketchAdmissionContextSnapshotV1(p,{synthetic:true})})});
  store=createDurableExecutionOwnership(fx.pool,{sketchStageBFixtureAuthority:async ({snapshot}) => fixtureGrant
    ? {synthetic:true,authorized:true,role:snapshot.actor.role,budgetAuthorizationRef:snapshot.limits.budgetAuthorizationRef,
      siteId:snapshot.target.siteId,snapshotHash:snapshot.canonicalHash,remainingChargeMicros:'0',remainingProviderCalls:0} : {synthetic:true,authorized:false}});
});
after(async () => { if(fx) await fx.close(); });
async function root(tenantId,maxTurns=3) {
  const c=F.contract({plan:{maxSteps:8,maxChildren:8,maxReplans:2,maxRetries:4}});
  const objective=await objectives.createOperatorObjective({tenantId,scope:'operator',title:`sketch-${tenantId}`,
    objectiveText:'Create the approved website.',context:{geography:['Manchester NH'],segments:['law_firm']}},{pool:fx.pool});
  const policy={schemaVersion:'sketch.turn-policy.v1',mode:'sketch_turns_v1',maxTurns,maxActiveTurns:maxTurns,synthetic:true};
  const root=(await fx.tasks.accept(C.rootTaskInput({tenantId,objective,contract:c,sketchObjectiveMode:policy}))).task;
  const plan=await A.admitObjectiveTasks({tenantId,rootTaskId:root.id,actor:F.actor(tenantId)},{env:process.env,pool:fx.pool});
  assert.equal(plan.admitted,true);
  await fx.pool.query('INSERT INTO sketch_sites(tenant_id,site_id,objective_id) VALUES($1,$2,$3)',[tenantId,`site-${tenantId}`,String(objective.id)]);
  return {tenantId,objective,root,contract:c,policy};
}
function proposal(o,key,capability='site_design',baseline={siteRevisionId:null,contentHash:null,parentArtifactId:null}) {
  return createSketchAdmissionProposalV1({tenantId:o.tenantId,
    objective:{id:String(o.objective.id),contractVersion:o.contract.version,instruction:'Create the approved website.',successPredicateRefs:['lead_list_ready'],deadlineAt:o.contract.deadlineAt},
    actor:{id:`operator-${o.tenantId}`,role:'admin',authorizedTenantId:o.tenantId},source:'workspace',capability,
    authority:capability==='visual_evaluation'?'observe':'draft',target:{siteId:`site-${o.tenantId}`,canonicalDestinationId:'fixture-destination',routeSet:['/'],environmentId:'preview'},
    baseline,context:{brandSnapshotRef:'brand-1',brandSnapshotHash:H,paigeMessageRefs:[{id:'copy',revision:'1',hash:H}],
      evidenceRefs:[{id:'evidence',tenantId:o.tenantId,hash:H,sourceKind:'operator_instruction',observedAt:FUTURE}],
      operatorDirectionRef:null,constraintsRef:'constraints-1',pins:{operatorDirectionHash:null,constraintsHash:H,
        parentArtifactHash:baseline.parentArtifactId?H:null,targetHash:H}},
    limits:{budgetAuthorizationRef:'fixture-budget',currency:'USD',maximumChargeMicros:'0',maximumProviderCalls:0,maximumRevisionIterations:0,deadlineAt:o.contract.deadlineAt},
    logicalRequestKey:key});
}
async function record(p) {
  const cer=createExecutionRequest({intent:'SKETCH_ADMISSION',source:p.source,operatorId:p.actor.id,objective:p.objective.id,
    runtimeOwner:'max_objective',payload:{sketchProposal:p},metadata:{tenantId:p.tenantId}});
  const routed=await routeExecutionRequest(cer,{tenantId:p.tenantId,authorizedTenantId:p.tenantId,authenticatedActorId:p.actor.id,
    sketchStageAFixtureService:stageA});
  return routed.executionResult;
}
const admit=(o,p) => store.admitSketchObjectiveTurn({tenantId:o.tenantId,rootTaskId:o.root.id,
  logicalRequestKey:p.logicalRequestKey,actor:F.actor(o.tenantId),fixtureOnly:true});
const closeWindow=(o)=>store.closeSketchTurnWindow({tenantId:o.tenantId,rootTaskId:o.root.id,actor:F.actor(o.tenantId),fixtureOnly:true});

test('new-mode root admits multiple immutable, non-claimable turns with stable replay',async () => {
  const o=await root('sb1'); const p1=proposal(o,'sb1-turn-1'); const p2=proposal(o,'sb1-turn-2');
  const a=await record(p1); const b=await record(p2);
  const [t1,t2]=await Promise.all([admit(o,p1),admit(o,p2)]);
  assert.equal(t1.cerId,a.cerId); assert.equal(t2.cerId,b.cerId);
  assert.deepEqual([t1.ordinal,t2.ordinal].sort(),[1,2]);
  assert.notEqual(t1.executionFingerprint,p1.admissionFingerprint);
  assert.equal((await admit(o,p1)).taskId,t1.taskId);
  assert.equal((await admit(o,p1)).replay,true);
  const p3=proposal(o,'sb1-turn-3');await record(p3);
  const [sameA,sameB]=await Promise.all([admit(o,p3),admit(o,p3)]);
  assert.equal(sameA.taskId,sameB.taskId);
  assert.deepEqual([sameA.replay,sameB.replay].sort(),[false,true]);
  assert.equal(await fx.n('SELECT count(*)::int AS n FROM sketch_objective_turns WHERE tenant_id=$1',[o.tenantId]),3);
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND specialist='sketch' AND state='requested'",[o.tenantId]),3);
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM specialist_delegations WHERE tenant_id=$1 AND specialist='sketch'",[o.tenantId]),3);
  assert.equal(await store.claimTask({tenantId:o.tenantId,taskId:t1.taskId,ownerToken:'worker'}),null);
  assert.equal(createDefaultCapabilityRegistry().get('sketch','site_design').callable,false);
  const progress=await store.getObjectiveProgress({tenantId:o.tenantId,rootTaskId:o.root.id});
  assert.equal(progress.rootState,'queued');
  assert.equal(progress.pendingActions.some(x=>x.kind==='root_complete'),false);
  assert.equal(progress.pendingActions.some(x=>x.taskId===t1.taskId&&x.kind==='promote'),false);
  assert.equal((await closeWindow(o)).state,'closing');
  await assert.rejects(closeWindow(o),F.code('sketch_stage_b_turns_unresolved'));
  assert.equal((await admit(o,p3)).replay,true);
  await store.cancel({tenantId:o.tenantId,taskId:t1.taskId,reason:'fixture_cancel'});
  assert.equal((await store.getObjectiveProgress({tenantId:o.tenantId,rootTaskId:o.root.id})).rootState,'queued');
});

test('authority, tenant, stale source and terminal root reject without orphan tasks',async () => {
  const o=await root('sb2'); const p=proposal(o,'sb2-turn-1'); await record(p);
  fixtureGrant=false;
  try { await assert.rejects(admit(o,p),F.code('sketch_stage_b_unauthorized')); }
  finally { fixtureGrant=true; }
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='sb2' AND specialist='sketch'"),0);
  await assert.rejects(store.admitSketchObjectiveTurn({tenantId:'other',rootTaskId:o.root.id,logicalRequestKey:p.logicalRequestKey,
    actor:F.actor('other'),fixtureOnly:true}),F.code('sketch_stage_b_stage_a_missing'));
  await fx.pool.query("UPDATE sketch_sites SET current_revision_id=NULL WHERE tenant_id='sb2' AND site_id='site-sb2'");
  const first=await admit(o,p); assert.equal(first.admitted,true);
  await fx.tasks.cancel({tenantId:o.tenantId,taskId:o.root.id,reason:'operator_cancel'});
  const p2=proposal(o,'sb2-turn-2'); await record(p2);
  await assert.rejects(admit(o,p2),F.code('sketch_stage_b_root_terminal'));
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='sb2' AND specialist='sketch'"),1);
});

test('missing production policy remains blocked',async () => {
  await assert.rejects(createDurableExecutionOwnership(fx.pool).admitSketchObjectiveTurn({fixtureOnly:true,tenantId:'sb1',rootTaskId:'x',logicalRequestKey:'x',actor:F.actor('sb1')}),F.code('sketch_stage_b_authority_unavailable'));
});

test('turn limits, stale revision, and empty-window closure are explicit',async () => {
  const o=await root('sb3',1);
  const overDeadline=createSketchAdmissionProposalV1({...proposal(o,'sb3-over-deadline'),
    objective:{...proposal(o,'sb3-over-deadline').objective,deadlineAt:FUTURE},
    limits:{...proposal(o,'sb3-over-deadline').limits,deadlineAt:FUTURE}});
  await record(overDeadline);
  await assert.rejects(admit(o,overDeadline),F.code('sketch_stage_b_deadline_invalid'));
  const stale=proposal(o,'sb3-stale','site_revision',{siteRevisionId:'old-revision',contentHash:H,parentArtifactId:'artifact-old'});
  await record(stale);
  await assert.rejects(admit(o,stale),F.code('sketch_stage_b_revision_stale'));
  const p1=proposal(o,'sb3-turn-1');await record(p1);await admit(o,p1);
  const p2=proposal(o,'sb3-turn-2');await record(p2);
  await assert.rejects(admit(o,p2),F.code('sketch_stage_b_limit'));
  const empty=await root('sb4');
  assert.equal((await closeWindow(empty)).state,'closing');
  assert.equal((await closeWindow(empty)).state,'closed');
  assert.equal((await closeWindow(empty)).replay,true);
  assert.equal(await fx.n('SELECT count(*)::int AS n FROM sketch_objective_window_events WHERE tenant_id=$1',[empty.tenantId]),3);
  const later=proposal(empty,'sb4-late');await record(later);
  await assert.rejects(admit(empty,later),F.code('sketch_stage_b_window_closed'));
});

test('existing objective roots cannot acquire Sketch mode retroactively',async () => {
  const tenantId='sb-legacy';const c=F.contract();
  const objective=await objectives.createOperatorObjective({tenantId,scope:'operator',title:'legacy-root',
    objectiveText:'Existing objective.',context:{geography:['Manchester NH'],segments:['law_firm']}},{pool:fx.pool});
  const legacy=(await fx.tasks.accept(C.rootTaskInput({tenantId,objective,contract:c}))).task;
  const planned=await A.admitObjectiveTasks({tenantId,rootTaskId:legacy.id,actor:F.actor(tenantId)},{env:process.env,pool:fx.pool});
  assert.equal(planned.admitted,true);
  await fx.pool.query('INSERT INTO sketch_sites(tenant_id,site_id,objective_id) VALUES($1,$2,$3)',[tenantId,`site-${tenantId}`,String(objective.id)]);
  const p=proposal({tenantId,objective,root:legacy,contract:c},'legacy-turn');await record(p);
  await assert.rejects(store.admitSketchObjectiveTurn({tenantId,rootTaskId:legacy.id,logicalRequestKey:p.logicalRequestKey,
    actor:F.actor(tenantId),fixtureOnly:true}),F.code('sketch_stage_b_root_invalid'));
  assert.equal(await fx.n('SELECT count(*)::int AS n FROM sketch_objective_turns WHERE tenant_id=$1',[tenantId]),0);
});

test('unknown graph child fails integrity and interrupted admission leaves no task',async () => {
  const o=await root('sb5');const p=proposal(o,'sb5-turn');await record(p);
  let tripped=false;
  const wrapped={query:(...args)=>fx.pool.query(...args),async connect(){
    const client=await fx.pool.connect();
    return {on:(...a)=>client.on(...a),removeListener:(...a)=>client.removeListener(...a),release:(...a)=>client.release(...a),
      async query(sql,args){if(!tripped && String(sql).includes('INSERT INTO sketch_objective_turns')) {tripped=true;throw new Error('fixture transaction interruption');}
        return client.query(sql,args);}};
  }};
  const interrupted=createDurableExecutionOwnership(wrapped,{sketchStageBFixtureAuthority:async ({snapshot})=>({synthetic:true,authorized:true,
    role:snapshot.actor.role,budgetAuthorizationRef:snapshot.limits.budgetAuthorizationRef,siteId:snapshot.target.siteId,snapshotHash:snapshot.canonicalHash,
    remainingChargeMicros:'0',remainingProviderCalls:0})});
  await assert.rejects(interrupted.admitSketchObjectiveTurn({tenantId:o.tenantId,rootTaskId:o.root.id,
    logicalRequestKey:p.logicalRequestKey,actor:F.actor(o.tenantId),fixtureOnly:true}),/fixture transaction interruption/);
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='sb5' AND specialist='sketch'"),0);
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM specialist_delegations WHERE tenant_id='sb5' AND specialist='sketch'"),0);
  await admit(o,p);
  const client=await fx.pool.connect();
  try {
    await client.query("SET session_replication_role='replica'");
    await client.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,parent_task_id,logical_key,input_fingerprint,
      specialist,execution_scope,immutable_input,state) VALUES(gen_random_uuid(),$1,$2,$3,'rogue-child',$4,'sketch',
      '{"kind":"objective_orchestration","role":"step","sketchTurn":true}'::jsonb,'{}'::jsonb,'requested')`,
    [o.tenantId,String(o.objective.id),o.root.id,H]);
  } finally {await client.query("SET session_replication_role='origin'");client.release();}
  await assert.rejects(store.getObjectivePlan({tenantId:o.tenantId,rootTaskId:o.root.id}),F.code('objective_plan_inconsistent'));
});

test('lost commit acknowledgement reconciles to the admitted turn without duplicate effects',async () => {
  const o=await root('sb6');const p=proposal(o,'sb6-turn');await record(p);
  let lost=false;
  const wrapped={query:(...args)=>fx.pool.query(...args),async connect(){
    const client=await fx.pool.connect();
    return {on:(...a)=>client.on(...a),removeListener:(...a)=>client.removeListener(...a),release:(...a)=>client.release(...a),
      async query(sql,args){const result=await client.query(sql,args);
        if(sql==='COMMIT'&&!lost){lost=true;throw new Error('fixture commit acknowledgement lost');}
        return result;}};
  }};
  const uncertain=createDurableExecutionOwnership(wrapped,{sketchStageBFixtureAuthority:async ({snapshot})=>({synthetic:true,authorized:true,
    role:snapshot.actor.role,budgetAuthorizationRef:snapshot.limits.budgetAuthorizationRef,siteId:snapshot.target.siteId,snapshotHash:snapshot.canonicalHash,
    remainingChargeMicros:'0',remainingProviderCalls:0})});
  await assert.rejects(uncertain.admitSketchObjectiveTurn({tenantId:o.tenantId,rootTaskId:o.root.id,
    logicalRequestKey:p.logicalRequestKey,actor:F.actor(o.tenantId),fixtureOnly:true}),/commit acknowledgement lost/);
  const saved=(await fx.q('SELECT child_task_id,delegation_id,execution_fingerprint FROM sketch_objective_turns WHERE tenant_id=$1',[o.tenantId]))[0];
  const replay=await admit(o,p);
  assert.equal(replay.replay,true);
  assert.equal(replay.taskId,saved.child_task_id);
  assert.equal(replay.delegationId,saved.delegation_id);
  assert.equal(replay.executionFingerprint,saved.execution_fingerprint);
  assert.equal(await fx.n('SELECT count(*)::int AS n FROM sketch_objective_turn_events WHERE tenant_id=$1',[o.tenantId]),1);
});
