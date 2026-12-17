'use strict';

// Pinned public originals for the reviewed subjects. A browser cannot
// supply a URL, an identity, a statement or an alternative candidate.
const {createHash} = require('node:crypto');
const P = require('./scoutQueueRecoveryPolicy');
const {hash,transaction} = require('./scoutBoundedAcquisitionBudget');
const {requireGate:need} = P;
const reviews = require('../config/scoutQueueReview.json');
const expiresAt = '2026-12-23T22:15:00.000Z';

// Only BGB alone or BGB followed by TEMCO may be proposed. The full row
// hash and admission digest identify an executable slot.
const cohortDay = row => reviews[P.subjectKey(row.id)]?.cohortDay;

// Keep the actual queue row immutable. For this single evidence-short
// manufacturer only, evaluate one independently captured statement alongside
// the retained observation. Admission must still replay BOTH original pages.
function qualificationRow(row,ctx) {
  if (!ctx.predecessorCycle || cohortDay(row)!==2) return row;
  const spec=reviews[P.subjectKey(row.id)];
  const H=require('../utils/scoutUnenrichedQueueHygiene');
  const B=require('./scoutFacilityBuyerEvidenceCompletion');
  need(hash(row)===spec.queueHash && row.client_id===10 && row.source==='max_buffer_replenishment' &&
    row.vertical==='manufacturer' && !/facility_decision\s*:/i.test(row.notes || '') &&
    !B.parseCompletionState(row.notes).autonomousExhausted &&
    H.deferPaidVerificationBeforeBouncer(row)?.reason==='qualification_evidence_deferred','selection');
  const merged=B.mergeBusinessEvidenceIntoNotes(row.notes,[spec.supplement]);
  need(merged.added===1 && merged.evidence.length===2 &&
    hash(B.readPendingContactResolution(row.notes))===hash(B.readPendingContactResolution(merged.notes)),'supplement');
  return {...row,notes:merged.notes};
}

function assertAdmissible(row,review,expiry) {
  const spec = reviews[P.subjectKey(row.id)];
  need(spec && spec.queueHash===hash(row),'selection');
  // restaurant_foh maps to restaurant, and promotion copies the business
  // vertical. A public bar does not turn an entertainment venue into one.
  need(spec.classification===row.vertical &&
    ((spec.cohortDay===1 && row.vertical==='warehouse') || (spec.cohortDay===2 && row.vertical==='manufacturer')),
    'business_classification');
  if (review) {
    need(hash(review.pages)===hash(spec.pages) && review.verifiedAt===spec.verifiedAt && expiry===expiresAt,'review_scope');
  }
}

// Lossless replay of the captured original. TEMCO rotates the hexadecimal
// email-protection attributes on every GET. Retain just those opaque fields
// from the public capture. Every other byte must still come from the live
// first-party page. The complete original SHA is mandatory in both paths.
function originalCapture(text,page,fields) {
  if (fields) {
    let i=0;
    text=text.replace(/(data-cfemail="|href="\/cdn-cgi\/l\/email-protection#)([a-f0-9]+)"/g,
      (_,prefix,value)=>{
        const field=fields[i++];
        need(field?.length===value.length && /^[a-f0-9]+$/.test(field),'source_changed');
        return prefix+field+'"';
      });
    need(i===fields.length,'source_changed');
  }
  need(createHash('sha256').update(text).digest('hex')===page.snapshotSha256,'source_changed');
  return text;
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
  for (const [i,page] of spec.pages.entries()) {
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
    const text=new TextDecoder('utf-8',{fatal:true,ignoreBOM:true}).decode(Buffer.concat(chunks));
    captures.push(originalCapture(text,page,spec.cohortDay===2 ? spec.archiveFields[i] : null));
  }
  const review={tenantId:'10',candidateId:row.id,queueHash:spec.queueHash,verifiedAt:spec.verifiedAt,pages:spec.pages};
  const packet={review,captures,expiresAt,operation};
  const plan=await processAdmission(pool,packet,null,actor);
  const held=spec.classification!==row.vertical;
  return {plan:{...plan,name:spec.name,classification:spec.classification,
    hold:held?'Entertainment venue with public food service. The current mission requires a restaurant business for front-of-house work.':null},
    packet:held?null:packet};
}
module.exports={preview,assertAdmissible,qualificationRow,cohortDay};
