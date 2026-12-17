'use strict';

// Render operator only. No scheduler, transport, discovery, grant or admission.
const S = require('../services/scoutQueueSuccessor');
const P = require('../services/scoutQueueRecoveryPolicy');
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

async function transition(db,apply) {
  if (!apply) await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
  else {
    await db.query("SELECT pg_advisory_xact_lock(hashtextextended('scout:10:queue-only:v1',0))");
    await db.query("SELECT pg_advisory_xact_lock(hashtextextended('anchor-email-recovery:10',0))");
  }
  const store = new GovernedOutboundStore(db,'10');
  await history(db,store,'paused');
  await require('../services/scoutQueueAdmission').operator(db,S.actor,'manager');
  const {source,prior} = await S.prepare(db,apply);
  need(prior.mode==='paused' && (await store.program())?.id===prior.id,'program');
  const proof = await S.witness(db);
  const {mission,policy,scopeHash,receipt} = S.build(source,proof,new Date().toISOString());
  const {rows:[{clear}]} = await db.query(`SELECT
    NOT EXISTS (SELECT 1 FROM acquisition_outbound_items i
      JOIN acquisition_outbound_envelopes e ON e.id=i.envelope_id
      WHERE e.program_id=$1 AND i.status IN ('pending','attempted','uncertain'))
    AND NOT EXISTS (SELECT 1 FROM acquisition_missions WHERE id=$2)
    AND NOT EXISTS (SELECT 1 FROM acquisition_outbound_programs WHERE id=$3)
    AND NOT EXISTS (SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10'
      AND event_type IN ('scout_queue_successor','scout_queue_claim')) AS clear`,
  [S.retired,S.successor,receipt.programId]);
  need(clear,'transition_conflict');
  const plan = {applied:apply,tenantId:'10',retiring:S.retired,programId:receipt.programId,
    missionId:S.successor,digest:S.digest,priorCycle:proof.proofHash,deferredUntilPriorCycle:true,
    recoveryEnabled:false,executionAuthorized:false};
  if (!apply) return plan;
  need((await require('../services/insertAnchorMission')(db,mission.payload)).rowCount===1,'mission_conflict');
  need((await db.query(`UPDATE acquisition_outbound_programs SET mode='revoked'
    WHERE id=$1 AND tenant_id='10' AND mode='paused' AND policy_hash=$2 AND scope_hash=$3`,
  [S.retired,prior.policy_hash,prior.scope_hash])).rowCount===1,'retire');
  await store.event('program_mode_changed',[S.retired,S.digest],{
    programId:S.retired,mode:'revoked',actor:S.actor,reason:'consumed_exact_successor'});
  const successor = await store.createProgram(policy,scopeHash,S.actor);
  need(successor.id===receipt.programId && successor.mode==='shadow','shadow');
  await store.event(S.event,S.digest,receipt);
  const ctx = await P.binding(db);
  need(ctx.predecessorCycle && ctx.program.id===successor.id,'continuity');
  await history(db,store,'revoked');
  return {...plan,mode:successor.mode,historyPreserved:true,binding:ctx.keys.binding};
}

async function main(pool,args) {
  const [mode,sha,digest] = args, e = process.env;
  const apply = mode==='apply';
  need((apply ? args.length===3 && digest===S.digest : mode==='plan' && args.length===2) &&
    /^[0-9a-f]{40}$/.test(sha) && e.RENDER_GIT_COMMIT===sha &&
    e.RENDER_SERVICE_ID==='srv-dbtgtp3bc2fs73f5ukr0' &&
    Object.entries(P.controls).every(([k,v])=>e[k]===v) &&
    [undefined,'false'].includes(e.SCOUT_P0_QUEUE_ENABLED) && !Object.hasOwn(e,'SCOUT_P0_QUEUE_AUTHORITY') &&
    !/^(1|true|yes|on)$/i.test((e.EMMETT_AUTOSEND_ENABLED||'').trim()),'controls');
  const run = () => transaction(pool,db=>transition(db,apply));
  const result = apply ? await new GovernedOutboundStore(pool,'10').lock(run) : await run();
  need(result.applied===apply,'overlap');
  return {...result,release:sha};
}

if (require.main===module) {
  const pool = require('../db');
  main(pool,process.argv.slice(2)).then(r=>console.log(JSON.stringify(r))).catch(err=>{
    console.log(JSON.stringify({stopped:/^(scout_queue_[a-z_]+|bounded_commit_uncertain)$/.test(err.code)
      ? err.code : 'transition_unconfirmed',retryAllowed:false}));
    process.exitCode=1;
  }).finally(()=>pool.end());
}
module.exports = {main};
