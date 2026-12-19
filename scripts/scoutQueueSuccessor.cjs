'use strict';

// Render operator only. No scheduler, transport, discovery, grant or admission.
const S = require('../services/scoutQueueSuccessor');
const P = require('../services/scoutQueueRecoveryPolicy');
const W = require('../services/scoutQueueWindow');
const { transaction } = require('../services/scoutBoundedAcquisitionBudget');
const { GovernedOutboundStore } = require('../services/governedOutboundStore');
const canary = require('../services/emmettExactCanary');
const { requireGate: need } = P;

async function history(db,store,mode) {
  await canary.containment(db);
  const r = await canary.receipt(store);
  need(r.programMode===mode && r.authority==='consumed' && r.attempts===1 &&
    r.canonicalSends===1 && r.accepted && r.events?.delivered===1 &&
    r.executionId==='amo_send_2c89d45b-755a-4212-b359-45ee4365b67e','canary');
}

async function transition(db,apply,input,approvedDigest,closing) {
  if (!apply) await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
  else {
    await db.query("SELECT pg_advisory_xact_lock(hashtextextended('scout:10:queue-only:v1',0))");
    await db.query("SELECT pg_advisory_xact_lock(hashtextextended('anchor-email-recovery:10',0))");
  }
  const store = new GovernedOutboundStore(db,'10');
  await history(db,store,input?'revoked':'paused');
  await require('../services/scoutQueueAdmission').operator(db,S.actor,'manager');
  let prior,source,next,proof,summary;
  const {rows:[{instant}]}=await db.query('SELECT t AS instant FROM clock_timestamp() t');
  if (input) {
    if(closing) {
      const ctx=await P.binding(db);
      return W.closeBootstrap(db,ctx,input,instant,approvedDigest);
    }
    need(Array.isArray(input.reviews) && input.reviews.every(r=>r?.key),'manifest');
    const ctx=await P.binding(db,input.previousAuthority);
    prior=ctx.program;
    source=ctx.source;
    if (apply) {
      need((await db.query("SELECT id FROM acquisition_outbound_programs WHERE tenant_id='10' AND id=$1 AND mode=$2 FOR UPDATE",[prior.id,prior.mode])).rowCount===1,'program');
      await db.query("SELECT id FROM scout_unenriched WHERE client_id=10 AND id::text=ANY($1::text[]) ORDER BY id FOR UPDATE",
        [(await P.candidates(db,ctx)).filter(x=>input.reviews?.some(y=>y.key===P.subjectKey(x.row.id))).map(x=>x.row.id)]);
    }
    const {window,headroom,requested}=await W.prepareWindow(db,ctx,input,instant);
    next={...W.describe(prior,source,window),window,retired:prior.id};
    proof=next.proof;
    summary={opensAt:window.opensAt,days:window.days,expiresAt:window.expiresAt,previousAuthority:input.previousAuthority,
      orderedSubjects:window.reviews.map(r=>r.key),headroom,requested};
  } else {
    ({source,prior}=await S.prepare(db,apply));
    need(prior.mode==='paused' && (await store.program())?.id===prior.id,'program');
    proof=await S.witness(db);
  }
  const {mission,policy,scopeHash,receipt}=S.build(source,proof,instant.toISOString(),next);
  const {digest,missionId,programId}=receipt;
  need(!apply || approvedDigest===digest,'proposal');
  const {rows:[{clear}]} = await db.query(`SELECT
    NOT EXISTS (SELECT 1 FROM acquisition_outbound_items i
      JOIN acquisition_outbound_envelopes e ON e.id=i.envelope_id
      WHERE e.program_id=$1 AND i.status IN ('pending','attempted','uncertain'))
    AND NOT EXISTS (SELECT 1 FROM acquisition_missions WHERE id=$2)
    AND NOT EXISTS (SELECT 1 FROM acquisition_outbound_programs WHERE id=$3)
    AND NOT EXISTS (SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10'
      AND event_type IN ('scout_queue_successor','scout_queue_claim')
      AND ($4::boolean=false OR program_id=$3)) AS clear`,
  [prior.id,missionId,programId,!!input]);
  need(clear,'transition_conflict');
  const plan = {applied:apply,tenantId:'10',retiring:prior.id,programId,missionId,digest,
    ...summary,priorCycle:proof.proofHash,deferredUntilPriorCycle:true,
    recoveryEnabled:false,executionAuthorized:false};
  if (!apply) return plan;
  need((await require('../services/insertAnchorMission')(db,mission.payload)).rowCount===1,'mission_conflict');
  need((await db.query(`UPDATE acquisition_outbound_programs SET mode='revoked'
    WHERE id=$1 AND tenant_id='10' AND mode=$4 AND policy_hash=$2 AND scope_hash=$3`,
  [prior.id,prior.policy_hash,prior.scope_hash,prior.mode])).rowCount===1,'retire');
  const reason=!input ? 'consumed_exact_successor' :
    (prior.mode==='paused' ? 'scout_abbreviated_successor' : 'scout_window_closed');
  await store.event('program_mode_changed',[prior.id,digest],{
    programId:prior.id,mode:'revoked',actor:S.actor,reason});
  const successor = await store.createProgram(policy,scopeHash,S.actor);
  need(successor.id===receipt.programId && successor.mode==='shadow','shadow');
  await store.event(S.event,digest,receipt);
  const ctx = await P.binding(db);
  need(ctx.predecessorCycle && ctx.program.id===successor.id,'continuity');
  await history(db,store,'revoked');
  return {...plan,mode:successor.mode,historyPreserved:true,binding:ctx.keys.binding};
}

async function main(pool,args,input=null) {
  const [mode,sha,digest] = args, e = process.env;
  const closing=mode==='plan-close' || mode==='apply-close';
  const apply = mode==='apply' || mode==='apply-window' || mode==='apply-close';
  const rolling = closing || mode==='plan-window' || mode==='apply-window';
  need(rolling===!!input && (apply ? args.length===3 && (rolling ? /^[a-f0-9]{64}$/.test(digest) : digest===S.digest)
    : (mode==='plan' || mode==='plan-window' || mode==='plan-close') && args.length===2) &&
    /^[0-9a-f]{40}$/.test(sha) && e.RENDER_GIT_COMMIT===sha &&
    e.RENDER_SERVICE_ID==='srv-dbtgtp3bc2fs73f5ukr0' &&
    Object.entries(P.controls).every(([k,v])=>e[k]===v) &&
    [undefined,'false'].includes(e.SCOUT_P0_QUEUE_ENABLED) && !Object.hasOwn(e,'SCOUT_P0_QUEUE_AUTHORITY') &&
    !/^(1|true|yes|on)$/i.test((e.EMMETT_AUTOSEND_ENABLED||'').trim()),'controls');
  const run = () => transaction(pool,db=>transition(db,apply,input,digest,closing));
  const result = apply ? await new GovernedOutboundStore(pool,'10').lock(run) : await run();
  need(result.applied===apply,'overlap');
  return {...result,release:sha};
}

if (require.main===module) {
  const pool = require('../db');
  const args=process.argv.slice(2);
  Promise.resolve().then(()=>{
    const input=['plan-window','apply-window','plan-close','apply-close'].includes(args[0]) ?
      JSON.parse(require('node:fs').readFileSync(0,'utf8')) : null;
    return main(pool,args,input);
  }).then(r=>console.log(JSON.stringify(r))).catch(err=>{
    console.log(JSON.stringify({stopped:/^(scout_queue_[a-z_]+|bounded_commit_uncertain)$/.test(err.code)
      ? err.code : 'transition_unconfirmed',retryAllowed:false}));
    process.exitCode=1;
  }).finally(()=>pool.end());
}
module.exports = {main};
