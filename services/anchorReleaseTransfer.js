'use strict';
// One release transition. Never rewrite the original authority or its accounting key.
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {need}=require('./anchorV3');
const {transaction}=require('./scoutBoundedAcquisitionBudget');
const fresh=require('../utils/freshConfirmation');
const FROM='49e502eed1de4f2d10309d071d47151220b4e75e';
const purpose='anchor_transfer_30_v1';
const domains=Object.freeze([
  "panerabread.com",
  "apothecaflowers.com",
  "thirstymoosetaphouse.com",
  "putnamswaterview.com",
  "chenyangli.com",
  "locations.carrabbas.com",
  "locations.krispykrunchy.com",
  "vallartatequilabar.com",
  "sweetgingerthai.com",
  "murphystaproom.com",
  "stpetershome.com",
  "sau19.org",
  "novafarmschool.com",
  "goffstowncreativekids.com",
  "mclaughlin.mansd.org",
  "thelearningtreenh.com",
  "mtstmaryacademy.com",
  "affordablecarz.com",
  "lokiautosales.com",
  "bobandsonsauto.com",
  "autocitysalesandservice.net",
  "fcmotorsllc.com",
  "trinity-hs.org",
  "manchester.unh.edu",
  "imscorp-us.com",
  "tinkermfg.com",
  "svnmasiellogroup.com",
  "millyardtechnologypark.com",
  "primmer.com",
  "ameraware.net"
]);
const paths=require('../config/anchorReviewedSourcePaths.json');
const event='anchor_release_transfer';
const key=hash([purpose,FROM,'10']);
async function receipt(db) {
  return (await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type=$2",[key,event])).rows[0]?.payload;
}
function matches(p,revision,row,kind) {
  return p?.purpose===purpose && p.from===FROM && p.to===revision && p.to!==FROM &&
    p.tenant==='10' && p.actor==='33' && p.cohort===hash([domains,paths]) &&
    row?.payload?.scope?.revision===FROM && p[kind]===row.id && row.id===hash(row.payload);
}
async function bound(db,row,revision,kind) {
  if(!row || row.payload?.scope?.revision===revision)return revision;
  const continuous=require('./anchorContinuousGrant');
  if(revision!==continuous.FROM&&(await require('./anchorPairResume').receipt(db))?.to===continuous.FROM)
    return continuous.bound(db,row,revision,kind);
  if(revision!=='f6fd36d5104ca1425840dd3e21dc91490de8302d' && (await receipt(db))?.to==='f6fd36d5104ca1425840dd3e21dc91490de8302d')
    return require('./anchorPairResume').bound(db,row,revision,kind);
  need(matches(await receipt(db),revision,row,kind),'anchor_release_not_confirmed');
  return FROM;
}
async function plan(db,actor) {
  const I=require('./anchorInventoryWorker'),R=require('./anchorRampGrant');
  const {revision,now}=await I.context(db);
  need(revision!==FROM && !await receipt(db),'anchor_transfer_closed');
  await require('./scoutQueueAdmission').operator(db,actor.id,actor.role);
  const r=await R.latest(db),i=await I.last(db);
  const s=R.validate(r,FROM,now),g=I.validateEvent(i,FROM,now);
  need(r.id.startsWith('828a28f467') && i.id.startsWith('d28b2588fc') &&
    s.expiresAt==='2027-01-29T17:34:36.764Z' && g.expiresAt==='2027-01-29T17:35:52.573Z','anchor_transfer_parent');
  const review=require('./anchorThirtyReview');
  const rows=(await review.cohort(db)).map(review.fingerprint);
  return {rows,purpose,from:FROM,to:revision,actor:actor.id,tenant:'10',ramp:r.id,inventory:i.id,
    rampEnd:s.expiresAt,inventoryEnd:g.expiresAt,sender:s.sender,cohort:hash([domains,paths]),count:domains.length};
}
async function approve(pool,actor,request) {
  need(actor?.id==='33' && actor.role==='manager' && actor.sessionId && request &&
    !Array.isArray(request) && Object.keys(request).every(k=>k==='planHash'),'anchor_transfer_actor');
  return transaction(pool,async db=>{
    if(request.planHash) {
      for(const name of ['anchor_emmett_v3_30d','anchor_inventory_monid_v1'])
        await db.query('SELECT pg_advisory_xact_lock(hashtext($1))',[name]);
    } else await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const p=await plan(db,actor),id=hash(p);
    if(!request.planHash)return {plan:p,planHash:id};
    need(request.planHash===id && await fresh.consume(db,{userId:actor.id,sessionId:actor.sessionId,
      purpose,planHash:id}),'anchor_transfer_confirmation');
    const saved=await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
      VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING`,[key,event,p]);
    need(saved.rowCount===1,'anchor_transfer_conflict');
    return {id};
  });
}
module.exports={approve,bound,domains,receipt,matches,key};
