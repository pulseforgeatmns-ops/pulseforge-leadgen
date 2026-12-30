'use strict';
// No credentials, provider requests, CRM writes, approval or email dispatch.
// Use against the API's existing database with node scripts/anchorInventoryShadow.js.
const {inventory,summarize,nextLookup}=require('../services/anchorInventory');
const {GovernedOutboundStore}=require('../services/governedOutboundStore');
const {clock,hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const V3=require('../services/anchorV3');
async function run(pool) {
  const db=await pool.connect();
  try {
    await db.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await db.query("SET LOCAL statement_timeout='15s'");
    const plan=await inventory(db);
    const store=new GovernedOutboundStore(db,'10');
    const program=await store.program();
    const {rows:[{now}]}=await db.query('SELECT now() AS now');
    const day=clock(now).day;
    const summary=summarize(plan);
    const held=plan.filter(x=>x.retained);
    const result={...summary,day,retainedByDisposition:summarize(held.map(i=>({state:i.address}))).counts,
      providerCalls:0,crmWrites:0,sends:0};
    if(!program || program.policy.anchorV3!==V3.DIGEST || program.policy_hash!==hash(program.policy))
      return {...result,blocked:'no_current_v3'};
    const counts=await store.counts(program,day,{db});
    const {rows:[source]}=await db.query('SELECT payload FROM acquisition_missions WHERE tenant_id=$1 AND id=$2',
      ['10',program.source_mission_id]);
    const reviews=source?.payload?.structuredMission?.anchorV3Reviews || [];
    const {rows:history}=await db.query(`SELECT e.local_day::text AS day,i.snapshot,i.status,i.provider_message_id
      FROM acquisition_outbound_items i JOIN acquisition_outbound_envelopes e ON i.envelope_id=e.id
      WHERE i.tenant_id='10' AND e.tenant_id='10' AND e.program_id=$1 AND i.attempted_at IS NOT NULL
      ORDER BY i.attempted_at`,[program.id]);
    const first=history.filter(i=>i.status==='sent' && i.provider_message_id);
    const next=await nextLookup(db,{id:'shadow',expiresAt:new Date(+now+600000).toISOString()},plan);
    return {...result,nextMonidEligible:!!next,program:{mode:program.mode,expiresAt:program.policy.expiresAt,
      expired:+now>=Date.parse(program.policy.expiresAt),dailyLimit:program.policy.dailyCap,
      totalRemaining:Math.max(0,program.policy.totalCap-counts.total),today:counts.today,
      reviews:reviews.length,expiredReviews:reviews.filter(r=>!(Date.parse(r.validUntil)>+now)).length,
      accepted:first.length,followupDates:first.map(x=>V3.schedule(x.day).slice(1)),
      unconfirmed:history.length-first.length}};
  } finally {try{await db.query('ROLLBACK');}finally{db.release();}}
}
module.exports={run};
if(require.main===module)run(require('../db')).then(r=>{console.log(JSON.stringify(r));process.exit(0);},
  err=>{console.error('anchor_shadow_stopped',err.code||'failure');process.exit(1);});
