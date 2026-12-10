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
const contextAuthority = require('../packages/max/sketch/ContextAuthority');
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
    '2026-12-10-sketch-stage-a-admission.sql','2026-12-10-sketch-stage-b-turns.sql',
    '2026-12-10-sketch-context-authority.sql','2026-12-10-sketch-resource-accounting.sql'];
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
async function root(tenantId,maxTurns=3,budget={caps:{usd:1,calls:10}}) {
  const c=F.contract({plan:{maxSteps:8,maxChildren:8,maxReplans:2,maxRetries:4},budget});
  const objective=await objectives.createOperatorObjective({tenantId,scope:'operator',title:`sketch-${tenantId}`,
    objectiveText:'Create the approved website.',context:{geography:['Manchester NH'],segments:['law_firm']}},{pool:fx.pool});
  const policy={schemaVersion:'sketch.turn-policy.v1',mode:'sketch_turns_v1',maxTurns,maxActiveTurns:maxTurns,synthetic:true};
  const root=(await fx.tasks.accept(C.rootTaskInput({tenantId,objective,contract:c,sketchObjectiveMode:policy}))).task;
  const plan=await A.admitObjectiveTasks({tenantId,rootTaskId:root.id,actor:F.actor(tenantId)},{env:process.env,pool:fx.pool});
  assert.equal(plan.admitted,true);
  await fx.pool.query('INSERT INTO sketch_sites(tenant_id,site_id,objective_id) VALUES($1,$2,$3)',[tenantId,`site-${tenantId}`,String(objective.id)]);
  return {tenantId,objective,root,contract:c,policy};
}
function proposal(o,key,capability='site_design',baseline={siteRevisionId:null,contentHash:null,parentArtifactId:null},limitsOver={}) {
  return createSketchAdmissionProposalV1({tenantId:o.tenantId,
    objective:{id:String(o.objective.id),contractVersion:o.contract.version,instruction:'Create the approved website.',successPredicateRefs:['lead_list_ready'],deadlineAt:o.contract.deadlineAt},
    actor:{id:`operator-${o.tenantId}`,role:'admin',authorizedTenantId:o.tenantId},source:'workspace',capability,
    authority:capability==='visual_evaluation'?'observe':'draft',target:{siteId:`site-${o.tenantId}`,canonicalDestinationId:'fixture-destination',routeSet:['/'],environmentId:'preview'},
    baseline,context:{brandSnapshotRef:'brand-1',brandSnapshotHash:H,paigeMessageRefs:[{id:'copy',revision:'1',hash:H}],
      evidenceRefs:[{id:'evidence',tenantId:o.tenantId,hash:H,sourceKind:'operator_instruction',observedAt:FUTURE}],
      operatorDirectionRef:null,constraintsRef:'constraints-1',pins:{operatorDirectionHash:null,constraintsHash:H,
        parentArtifactHash:baseline.parentArtifactId?H:null,targetHash:H}},
    limits:{budgetAuthorizationRef:'fixture-budget',currency:'USD',maximumChargeMicros:'0',maximumProviderCalls:0,maximumRevisionIterations:0,deadlineAt:o.contract.deadlineAt,...limitsOver},
    logicalRequestKey:key});
}
async function seedAuthority(o,key,{paigeExpired=false,paigeWebsiteUse=true,evidenceStale=false,omitCapabilityRole=false,limitsOver={}}={}) {
  const base=proposal(o,key,'site_design',{siteRevisionId:null,contentHash:null,parentArtifactId:null},limitsOver);
  const observedAt=new Date(Date.now()-(evidenceStale?7_200_000:60_000)).toISOString();
  const contents={
    site_target:{schemaVersion:'sketch.site-target.v1',siteId:base.target.siteId,objectiveId:base.objective.id,
      destinationId:base.target.canonicalDestinationId,environmentId:base.target.environmentId,routes:base.target.routeSet,
      targetVersion:'1',contentHash:null,baselineKind:'draft',baselineRevisionId:null,designUse:true},
    objective:{schemaVersion:'sketch.objective-context.v1',objective:base.objective},
    brand:{schemaVersion:'sketch.brand-context.v1',version:'1',rules:['Use approved navy palette'],assets:[{ref:'logo-1',hash:H}],websiteUse:true},
    paige_website:{schemaVersion:'sketch.paige-website-grant.v1',contentId:'copy-1',revision:'1',claimIds:[{id:'claim-1',hash:H}],
      websiteUse:paigeWebsiteUse,permittedUse:['site_design'],environmentId:base.target.environmentId},
    evidence:{schemaVersion:'sketch.evidence-grant.v1',id:'evidence',sourceKind:'operator_instruction',observedAt,
      provenance:{source:'operator',record:'evidence-1'},freshnessMs:3_600_000},
    direction:{schemaVersion:'sketch.operator-direction.v1',text:'Make the visual hierarchy clear.',approvedBy:base.actor.id},
    constraints:{schemaVersion:'sketch.constraints.v1',technical:['Static preview only'],accessibility:['WCAG 2.2 AA']},
    budget:{schemaVersion:'sketch.budget-grant.v1',currency:'USD',maximumChargeMicros:base.limits.maximumChargeMicros,
      maximumProviderCalls:base.limits.maximumProviderCalls,maximumRevisionIterations:base.limits.maximumRevisionIterations},
  };
  const refs={site_target:'target-v1',objective:`objective:${base.objective.id}:v${base.objective.contractVersion}`,
    brand:'brand-1',paige_website:'copy-1:1',evidence:'evidence',direction:'direction-1',constraints:'constraints-1',budget:'fixture-budget'};
  const hashes=Object.fromEntries(Object.entries(contents).map(([kind,content])=>[kind,C.fingerprint(content)]));
  const p=createSketchAdmissionProposalV1({...base,context:{...base.context,brandSnapshotHash:hashes.brand,
    paigeMessageRefs:[{id:'copy-1',revision:'1',hash:hashes.paige_website}],
    evidenceRefs:[{id:'evidence',tenantId:o.tenantId,hash:hashes.evidence,sourceKind:'operator_instruction',observedAt}],
    operatorDirectionRef:'direction-1',pins:{operatorDirectionHash:hashes.direction,constraintsHash:hashes.constraints,
      parentArtifactHash:null,targetHash:hashes.site_target}}});
  for(const [kind,content] of Object.entries(contents)) {
    await fx.pool.query(`INSERT INTO sketch_context_grants
      (tenant_id,site_id,kind,grant_ref,version,objective_id,environment_id,issuer,content,content_hash,
        approved_at,expires_at,synthetic) VALUES($1,$2,$3,$4,'1',$5,$6,$7,$8::jsonb,$9,
          clock_timestamp()-interval '2 hours',clock_timestamp()+$10::interval,TRUE)`,
    [o.tenantId,p.target.siteId,kind,refs[kind],p.objective.id,p.target.environmentId,
      kind==='paige_website'?'paige':'max',JSON.stringify(content),hashes[kind],
      kind==='paige_website'&&paigeExpired?'-1 hour':'1 hour']);
  }
  for(const operation of ['design_objective_admission',...(omitCapabilityRole?[]:['site_design']),'artifact_review','creative_window_closure'])
    await fx.pool.query(`INSERT INTO sketch_role_grants
      (tenant_id,site_id,actor_id,role,operation,capability,objective_id,approved_at,expires_at,synthetic)
      VALUES($1,$2,$3,$4,$5,$6,$7,clock_timestamp()-interval '1 hour',clock_timestamp()+interval '1 hour',TRUE)`,
    [o.tenantId,p.target.siteId,p.actor.id,p.actor.role,operation,operation==='site_design'?operation:null,p.objective.id]);
  return {p,refs,hashes};
}
async function record(p,service=stageA) {
  const cer=createExecutionRequest({intent:'SKETCH_ADMISSION',source:p.source,operatorId:p.actor.id,objective:p.objective.id,
    runtimeOwner:'max_objective',payload:{sketchProposal:p},metadata:{tenantId:p.tenantId}});
  const routed=await routeExecutionRequest(cer,{tenantId:p.tenantId,authorizedTenantId:p.tenantId,authenticatedActorId:p.actor.id,
    sketchStageAFixtureService:service});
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

test('authoritative Stage A grants bind Stage B and revocation blocks a later turn',async () => {
  const o=await root('sb7');const {p,refs}=await seedAuthority(o,'sb7-turn-1');
  const trustedStageA=createStageAService({db:fx.pool,fixtureOnly:true,
    authorize:contextAuthority.authorizeStageA,resolveContext:contextAuthority.resolveStageA});
  const trustedStore=createDurableExecutionOwnership(fx.pool,{sketchStageBRequireAuthoritativeGrants:true,
    sketchStageBFixtureAuthority:async ({snapshot})=>({synthetic:true,authorized:true,role:snapshot.actor.role,
      budgetAuthorizationRef:snapshot.limits.budgetAuthorizationRef,siteId:snapshot.target.siteId,
      snapshotHash:snapshot.canonicalHash,remainingChargeMicros:'0',remainingProviderCalls:0})});
  const stageAResult=await record(p,trustedStageA);
  assert.equal(stageAResult.status,'proposal_recorded');
  const client=await fx.pool.connect();
  try {
    await client.query('BEGIN');
    assert.equal(await contextAuthority.authorizeSketchRole(client,p,'artifact_review'),true);
    await assert.rejects(contextAuthority.authorizeSketchRole(client,p,'approved_publication'),
      F.code('sketch_role_operation_invalid'));
    await client.query('COMMIT');
  } catch (cause) {await client.query('ROLLBACK').catch(()=>{});throw cause;}
  finally {client.release();}
  const persisted=(await fx.q('SELECT snapshot FROM sketch_admission_context_snapshots WHERE tenant_id=$1 AND snapshot_hash=$2',
    [o.tenantId,stageAResult.snapshotHash]))[0].snapshot;
  assert.equal(persisted.context.pins.targetHash,p.context.pins.targetHash);
  assert.equal(persisted.context.pins.operatorDirectionHash,p.context.pins.operatorDirectionHash);
  assert.equal(persisted.context.paigeMessageRefs[0].hash,p.context.paigeMessageRefs[0].hash);
  const conflict=createSketchAdmissionProposalV1({...p,context:{...p.context,pins:{...p.context.pins,operatorDirectionHash:H}}});
  await assert.rejects(record(conflict,trustedStageA),F.code('sketch_admission_identity_conflict'));
  await assert.rejects(fx.pool.query(`UPDATE sketch_context_grants SET content='{}'::jsonb
    WHERE tenant_id=$1 AND site_id=$2 AND kind='direction'`,[o.tenantId,p.target.siteId]),/immutable/);
  const input=(key)=>({tenantId:o.tenantId,rootTaskId:o.root.id,logicalRequestKey:key,actor:F.actor(o.tenantId),fixtureOnly:true});
  const admitted=await trustedStore.admitSketchObjectiveTurn(input(p.logicalRequestKey));
  assert.equal(admitted.cerId,stageAResult.cerId);
  assert.equal(admitted.executable,false);
  const second=createSketchAdmissionProposalV1({...p,logicalRequestKey:'sb7-turn-2'});
  await record(second,trustedStageA);
  await fx.pool.query(`INSERT INTO sketch_context_grant_revocations
    (tenant_id,site_id,kind,grant_ref,reason) VALUES($1,$2,'paige_website',$3,'editorial_retracted')`,
    [o.tenantId,p.target.siteId,refs.paige_website]);
  await assert.rejects(trustedStore.admitSketchObjectiveTurn(input(second.logicalRequestKey)),
    F.code('sketch_paige_website_authority_unavailable'));
  const replay=await record(p,trustedStageA);
  assert.equal(replay.replay,true);
  assert.equal(replay.cerId,stageAResult.cerId);
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='sb7' AND specialist='sketch'"),1);
  await assert.rejects(trustedStore.closeSketchTurnWindow({tenantId:o.tenantId,rootTaskId:o.root.id,
    siteId:p.target.siteId,actor:{...F.actor(o.tenantId),role:'viewer'},fixtureOnly:true}),F.code('sketch_role_unauthorized'));
  await assert.rejects(trustedStore.closeSketchTurnWindow({tenantId:o.tenantId,rootTaskId:o.root.id,
    siteId:'other-site',actor:{...F.actor(o.tenantId),role:'admin'},fixtureOnly:true}),F.code('sketch_role_unauthorized'));
});

test('missing, revoked and expired context grants fail closed before identity creation',async () => {
  const trustedStageA=createStageAService({db:fx.pool,fixtureOnly:true,
    authorize:contextAuthority.authorizeStageA,resolveContext:contextAuthority.resolveStageA});
  const missing=await root('sb8');const missingP=proposal(missing,'sb8-turn');
  await assert.rejects(record(missingP,trustedStageA),F.code('sketch_role_unauthorized'));
  const revoked=await root('sb9');const {p:revokedP,refs}=await seedAuthority(revoked,'sb9-turn');
  await fx.pool.query(`INSERT INTO sketch_context_grant_revocations(tenant_id,site_id,kind,grant_ref,reason)
    VALUES($1,$2,'brand',$3,'brand_retracted')`,[revoked.tenantId,revokedP.target.siteId,refs.brand]);
  await assert.rejects(record(revokedP,trustedStageA),F.code('sketch_brand_authority_unavailable'));
  const expired=await root('sb10');const {p:expiredP}=await seedAuthority(expired,'sb10-turn',{paigeExpired:true});
  await assert.rejects(record(expiredP,trustedStageA),F.code('sketch_paige_website_authority_unavailable'));
  for(const tenantId of ['sb8','sb9','sb10'])
    assert.equal(await fx.n('SELECT count(*)::int AS n FROM sketch_cer_admission_identities WHERE tenant_id=$1',[tenantId]),0);
});

test('site routes, direction hashes, evidence freshness, Paige use and role scope are exact',async () => {
  const trusted=createStageAService({db:fx.pool,fixtureOnly:true,
    authorize:contextAuthority.authorizeStageA,resolveContext:contextAuthority.resolveStageA});
  const routes=await root('sb11');const {p:r}=await seedAuthority(routes,'sb11-turn');
  const changedRoute=createSketchAdmissionProposalV1({...r,target:{...r.target,routeSet:['/other']}});
  await assert.rejects(record(changedRoute,trusted),F.code('sketch_site_authority_invalid'));
  const changedDestination=createSketchAdmissionProposalV1({...r,target:{...r.target,canonicalDestinationId:'different'}});
  await assert.rejects(record(changedDestination,trusted),F.code('sketch_site_authority_invalid'));
  const changedDirection=createSketchAdmissionProposalV1({...r,context:{...r.context,pins:{...r.context.pins,operatorDirectionHash:H}}});
  await assert.rejects(record(changedDirection,trusted),F.code('sketch_direction_authority_unavailable'));
  const crossTenant=createSketchAdmissionProposalV1({...r,tenantId:'other',actor:{...r.actor,authorizedTenantId:'other'},
    context:{...r.context,evidenceRefs:r.context.evidenceRefs.map(x=>({...x,tenantId:'other'}))}});
  await assert.rejects(record(crossTenant,trusted),F.code('sketch_role_unauthorized'));
  const stale=await root('sb12');const {p:staleP}=await seedAuthority(stale,'sb12-turn',{evidenceStale:true});
  await assert.rejects(record(staleP,trusted),F.code('sketch_evidence_authority_invalid'));
  const social=await root('sb13');const {p:socialP}=await seedAuthority(social,'sb13-turn',{paigeWebsiteUse:false});
  await assert.rejects(record(socialP,trusted),F.code('sketch_paige_authority_invalid'));
  const role=await root('sb14');const {p:roleP}=await seedAuthority(role,'sb14-turn',{omitCapabilityRole:true});
  await assert.rejects(record(roleP,trusted),F.code('sketch_role_unauthorized'));
  for(const tenantId of ['sb11','sb12','sb13','sb14'])
    assert.equal(await fx.n('SELECT count(*)::int AS n FROM sketch_cer_admission_identities WHERE tenant_id=$1',[tenantId]),0);
});

test('Package 4 resource identities share Max root budget across parked turns',async () => {
  const o=await root('sb15',3,{caps:{usd:0.000012,calls:2,revision_iterations:1}});
  const limitsOver={maximumChargeMicros:'10',maximumProviderCalls:2,maximumRevisionIterations:1};
  const {p:p1}=await seedAuthority(o,'sb15-turn-1',{limitsOver});
  const {admissionFingerprint:_fp,...fields}=p1;
  const p2=createSketchAdmissionProposalV1({...fields,logicalRequestKey:'sb15-turn-2'});
  await record(p1);await record(p2);
  const s=createDurableExecutionOwnership(fx.pool,{sketchResourceFixtureReconciler:async ({proof,kind,actualMicro})=>({
    synthetic:true,ref:proof.ref,outcome:kind==='settled'?'charged':'proven_unused',actualMicro}),
    sketchStageBFixtureAuthority:async ({snapshot})=>({
    synthetic:true,authorized:true,role:snapshot.actor.role,budgetAuthorizationRef:snapshot.limits.budgetAuthorizationRef,
    siteId:snapshot.target.siteId,snapshotHash:snapshot.canonicalHash,remainingChargeMicros:'10',remainingProviderCalls:2})});
  const ad=p=>s.admitSketchObjectiveTurn({tenantId:o.tenantId,rootTaskId:o.root.id,
    logicalRequestKey:p.logicalRequestKey,actor:F.actor(o.tenantId),fixtureOnly:true});
  const t1=await ad(p1),t2=await ad(p2);
  const resource=s.sketchResources;
  const use=(t,dimension,effectKey,amountMicro)=>({fixtureOnly:true,tenantId:o.tenantId,rootTaskId:o.root.id,
    childTaskId:t.taskId,fenceEpoch:0,provider:'deterministic_fixture',dimension,effectKey,amountMicro});
  const a=use(t1,'usd','provider-call-1','5');
  const b=use(t1,'usd','provider-call-2','4');
  const c=use(t2,'usd','provider-call-3','5');
  const first=await resource.reserve(a);
  assert.equal((await resource.reserve(a)).replay,true);
  await fx.pool.query(`CREATE FUNCTION sketch_fixture_interrupt() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN IF NEW.effect_key='interrupt-1' THEN RAISE EXCEPTION 'fixture interrupted'; END IF;
    RETURN NEW; END $$`);
  await fx.pool.query(`CREATE TRIGGER sketch_fixture_interrupt BEFORE INSERT ON sketch_resource_use_events
    FOR EACH ROW EXECUTE FUNCTION sketch_fixture_interrupt()`);
  await assert.rejects(resource.reserve(use(t1,'usd','interrupt-1','1')),/fixture interrupted/);
  await fx.pool.query('DROP TRIGGER sketch_fixture_interrupt ON sketch_resource_use_events');
  await fx.pool.query('DROP FUNCTION sketch_fixture_interrupt()');
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM sketch_resource_uses WHERE tenant_id='sb15' AND effect_key='interrupt-1'"),0);
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id='sb15' AND detail->>'sketchEffectKey'='interrupt-1'"),0);
  await assert.rejects(resource.reserve({...a,amountMicro:'6'}),F.code('sketch_resource_replay_conflict'));
  await assert.rejects(resource.reserve({...a,fenceEpoch:1,effectKey:'stale'}),F.code('sketch_resource_task_fenced'));
  const pair=await Promise.all([resource.reserve(b),resource.reserve(c).catch(e=>e)]);
  assert.equal(pair[0].state,'reserved');assert.equal(pair[1].code,'sketch_resource_root_cap');
  assert.equal((await resource.markAttempted({...a,reservationId:first.reservationId})).state,'attempted');
  assert.equal((await resource.markUncertain({...a,reservationId:first.reservationId})).state,'uncertain');
  await assert.rejects(resource.release({...a,reservationId:first.reservationId}),F.code('sketch_resource_proof_required'));
  await assert.rejects(resource.reserve(c),F.code('sketch_resource_root_cap'));
  const meterProof={ref:'fixture-meter-1',outcome:'charged',authority:'isolated_fixture_reconciler'};
  await resource.settle({...a,reservationId:first.reservationId,actualMicro:'3',proof:meterProof});
  assert.equal((await resource.settle({...a,reservationId:first.reservationId,actualMicro:'3',proof:meterProof})).replay,true);
  await assert.rejects(resource.settle({...a,reservationId:first.reservationId,actualMicro:'4',proof:meterProof}),F.code('sketch_resource_replay_conflict'));
  const third=await resource.reserve(c);assert.equal(third.state,'reserved');
  await assert.rejects(createDurableExecutionOwnership(fx.pool).sketchResources.release({...c,
    reservationId:third.reservationId,proof:{ref:'forged',outcome:'proven_unused'}}),F.code('sketch_resource_proof_required'));
  await assert.rejects(resource.reserve(use(t1,'usd','turn-cap','7')),F.code('sketch_resource_turn_cap'));
  const call1=await resource.reserve(use(t1,'calls','call-1','1000000'));
  await resource.reserve(use(t2,'calls','call-2','1000000'));
  await assert.rejects(resource.reserve(use(t1,'calls','call-3','1000000')),F.code('sketch_resource_root_cap'));
  const iteration=await resource.reserve(use(t1,'revision_iterations','revision-1','1000000'));
  await assert.rejects(resource.reserve(use(t2,'revision_iterations','revision-2','1000000')),F.code('sketch_resource_root_cap'));
  await resource.release({...use(t1,'calls','call-1','1000000'),reservationId:call1.reservationId,
    proof:{ref:'fixture-no-effect-1',outcome:'proven_unused',authority:'isolated_fixture_reconciler'}});
  await resource.markAttempted({...use(t1,'revision_iterations','revision-1','1000000'),reservationId:iteration.reservationId});
  await resource.release({...use(t1,'revision_iterations','revision-1','1000000'),reservationId:iteration.reservationId,
    proof:{ref:'fixture-no-effect-2',outcome:'proven_unused',authority:'isolated_fixture_reconciler'}});
  const view=await s.getObjectiveBudget({tenantId:o.tenantId,rootTaskId:o.root.id});
  assert.deepEqual(view.usd,{settledMicro:'3',reservedMicro:'9'});
  assert.equal(view.calls.reservedMicro,'1000000');
  assert.equal(view.revision_iterations,undefined);
  assert.equal(await fx.n('SELECT count(*)::int AS n FROM sketch_resource_uses WHERE tenant_id=$1',[o.tenantId]),6);
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM sketch_resource_use_events WHERE tenant_id='sb15' AND event='attempted'"),2);
  await assert.rejects(resource.reserve({...a,tenantId:'another-tenant',effectKey:'cross'}),F.code('sketch_resource_root_invalid'));
  await assert.rejects(resource.reserve({...a,provider:'unapproved',effectKey:'provider'}),F.code('sketch_resource_provider_ineligible'));
  await assert.rejects(resource.reserve(use(t1,'calls','multi-call','2000000')),F.code('sketch_resource_amount_invalid'));
  await resource.markAttempted({...b,reservationId:pair[0].reservationId});
  await fx.pool.query(`INSERT INTO sketch_context_grant_revocations
    (tenant_id,site_id,kind,grant_ref,reason) VALUES($1,$2,'budget',$3,'fixture_revocation')`,
  [o.tenantId,p1.target.siteId,p1.limits.budgetAuthorizationRef]);
  assert.equal((await resource.reserve(a)).replay,true);
  await assert.rejects(resource.reserve(use(t1,'usd','post-revoke','1')),F.code('sketch_resource_grant_invalid'));
  await resource.markUncertain({...b,reservationId:pair[0].reservationId});
  await assert.rejects(fx.pool.query("DELETE FROM sketch_resource_uses WHERE tenant_id='sb15' AND effect_key='provider-call-2'"),/immutable/);
  await assert.rejects(resource.reserve({...a,fixtureOnly:false,effectKey:'forbidden'}),F.code('sketch_resource_authority_unavailable'));
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='sb15' AND specialist='sketch' AND state<>'requested'"),0);
  assert.equal(createDefaultCapabilityRegistry().get('sketch','site_design').callable,false);
});
