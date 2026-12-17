'use strict';

// Pinned public originals for the two reviewed subjects. A browser cannot
// supply a URL, an identity, a statement or an alternative candidate.
const {createHash} = require('node:crypto');
const P = require('./scoutQueueRecoveryPolicy');
const {hash,transaction} = require('./scoutBoundedAcquisitionBudget');
const {requireGate:need} = P;
const reviews = require('../config/scoutQueueReview.json');
const expiresAt = '2026-12-23T22:15:00.000Z';

function assertAdmissible(row,review,expiry) {
  const spec = reviews[P.subjectKey(row.id)];
  need(spec && spec.queueHash===hash(row),'selection');
  // restaurant_foh maps to restaurant, and promotion copies the business
  // vertical. A public bar does not turn an entertainment venue into one.
  need(spec.classification===row.vertical && row.vertical==='warehouse','business_classification');
  if (review) {
    need(hash(review.pages)===hash(spec.pages) && review.verifiedAt===spec.verifiedAt && expiry===expiresAt,'review_scope');
  }
}

async function preview(pool,key,actor) {
  const {processAdmission,operation} = require('./scoutQueueAdmission');
  need(typeof key==='string' && Object.hasOwn(reviews,key),'selection');
  const spec = reviews[key];
  const row = await transaction(pool,async db=>{
    await db.query('SET TRANSACTION READ ONLY');
    const ctx = await P.binding(db);
    need(ctx.predecessorCycle && !Object.hasOwn(process.env,'SCOUT_P0_QUEUE_AUTHORITY') &&
      [undefined,'false'].includes(process.env.SCOUT_P0_QUEUE_ENABLED),'active');
    const rows = (await P.candidates(db,ctx)).filter(x=>P.subjectKey(x.row.id)===key);
    need(rows.length===1 && hash(rows[0].row)===spec.queueHash,'selection');
    P.preliminary(rows[0].row,ctx);
    return rows[0].row;
  });
  // Re-obtain only the bytes of the independently reviewed captures. Preserve
  // their original identities and times. Never mint a new verification here.
  const captures=[];
  for (const page of spec.pages) {
    const href = page.sourceUrl==='https://theruggedaxe.com/about' ? page.sourceUrl+'/' : page.sourceUrl;
    const res = await fetch(href,{redirect:'error',signal:AbortSignal.timeout(10000)});
    need(res.status===200,'source_unavailable');
    const chunks=[];
    let bytes=0;
    for await(const chunk of res.body) {
      bytes+=chunk.length;
      need(bytes<=256*1024,'capture_size');
      chunks.push(chunk);
    }
    const text = Buffer.concat(chunks).toString('utf8');
    need(createHash('sha256').update(text).digest('hex')===page.snapshotSha256,'source_changed');
    captures.push(text);
  }
  const review={tenantId:'10',candidateId:row.id,queueHash:spec.queueHash,verifiedAt:spec.verifiedAt,pages:spec.pages};
  const packet={review,captures,expiresAt,operation};
  const plan=await processAdmission(pool,packet,null,actor);
  const held=spec.classification!==row.vertical;
  return {plan:{...plan,name:spec.name,classification:spec.classification,
    hold:held?'Entertainment venue with public food service. The current mission requires a restaurant business for front-of-house work.':null},
    packet:held?null:packet};
}
module.exports={preview,assertAdmissible};
