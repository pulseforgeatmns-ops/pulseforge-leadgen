'use strict';

// Pinned public originals for the reviewed subjects. A browser cannot
// supply a URL, an identity, a statement or an alternative candidate.
const {createHash} = require('node:crypto');
const P = require('./scoutQueueRecoveryPolicy');
const {hash,transaction} = require('./scoutBoundedAcquisitionBudget');
const {requireGate:need} = P;
const legacy = require('../config/scoutQueueReview.json');
const {normalizeDomain,resolveOfficialEnrichmentDomain}=require('../utils/canonicalEmailEligibility');
const {statementHash}=require('./paigeGovernancePolicy');
const expiry = (ctx,spec) => ctx.window?.expiresAt || spec.expiresAt;
const specFor = (ctx,key) => ctx.window ? ctx.window.reviews.find(x=>x.key===key) : legacy[key];
const cohortDay = (row,ctx) => {
  const key=P.subjectKey(row.id);
  return ctx.window ? ctx.window.reviews.findIndex(x=>x.key===key)+1 : legacy[key]?.cohortDay;
};

// The original, already-reviewed supplement remains reproducible only for
// that sealed revision. New missions cannot supply supplements or overrides.
function qualificationRow(row,ctx) {
  if (!ctx.predecessorCycle || ctx.window) return row;
  const spec=legacy[P.subjectKey(row.id)];
  if (!spec?.supplement) return row;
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

function validateSpec(row,spec,now) {
  const validTime=t=>typeof t==='string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{3})?Z$/.test(t) &&
    Number.isFinite(Date.parse(t));
  const domain=resolveOfficialEnrichmentDomain(row);
  need(spec && spec.key===P.subjectKey(row.id) && spec.queueHash===hash(row) &&
    !Object.hasOwn(legacy,spec.key) && row.client_id===10 && row.source==='max_buffer_replenishment' &&
    !row.last_attempt_at && Number(row.enrichment_attempts??0)===0 &&
    !/facility_decision\s*:/i.test(row.notes||'') && domain,'selection');
  need(row.vertical===spec.classification,'business_classification');
  need(validTime(spec.verifiedAt) && Date.parse(spec.verifiedAt)<=+now &&
    Array.isArray(spec.pages) && spec.pages.length>0,'review_scope');
  const sources=new Set(), statements=new Set();
  const retained=require('../utils/scoutUnenrichedQueueHygiene').extractQualificationEvidenceFromNotes(row.notes);
  for (const page of spec.pages) {
    need(page && Object.keys(page).sort().join(' ')==='capturedAt snapshotSha256 sourceRecordId sourceSystem sourceUrl statements' &&
      page.sourceSystem==='company_website' && typeof page.sourceRecordId==='string' && /^[a-z0-9_.:@-]{1,180}$/i.test(page.sourceRecordId||'') &&
      !sources.has(page.sourceRecordId) && validTime(page.capturedAt) && Date.parse(page.capturedAt)<=Date.parse(spec.verifiedAt) &&
      /^[0-9a-f]{64}$/.test(page.snapshotSha256) && Array.isArray(page.statements) && page.statements.length,'snapshot');
    sources.add(page.sourceRecordId);
    let url;
    try {url=new URL(page.sourceUrl)} catch {need(false,'source_domain')}
    need(url.protocol==='https:' && url.href===page.sourceUrl && !url.username && !url.password && !url.port &&
      !url.hash && !url.search && normalizeDomain(url.hostname)===domain &&
      [domain,'www.'+domain].includes(url.hostname),'source_domain');
    for (const sha of page.statements) {
      need(!statements.has(sha) && retained.filter(x=>statementHash(x.statement)===sha).length===1,'statement');
      statements.add(sha);
    }
  }
  need(statements.size===retained.length && statements.size>=2,'statement');
}

function assertAdmissible(row,review,expiresAt,ctx) {
  const spec=specFor(ctx,P.subjectKey(row.id));
  need(spec && spec.queueHash===hash(row),'selection');
  need(spec.classification===row.vertical && cohortDay(row,ctx)>0,'business_classification');
  need(hash(review.pages)===hash(spec.pages) && review.verifiedAt===spec.verifiedAt &&
    expiresAt===expiry(ctx,spec),'review_scope');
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

async function replayPage(page,domain) {
  const web=require('./scoutCommercialEvidenceCollection');
  const url=web.validatedUrl(page.sourceUrl,domain);
  const ip=await web.resolvePublicHost(url.hostname);
  const res=await web.httpsTransport(url,ip,{timeoutMs:10000,responseBytes:256*1024});
  need(res.status===200 && typeof res.body==='string' && Buffer.byteLength(res.body)<=256*1024 &&
    !res.body.includes('\uFFFD'),'source_unavailable');
  const {restoreReviewedSnapshot}=require('./scoutReviewedSnapshot');
  return originalCapture(restoreReviewedSnapshot(res.body,page) ?? res.body,page);
}

async function preview(pool,key,actor) {
  const {processAdmission,operation} = require('./scoutQueueAdmission');
  need(typeof key==='string' && /^[0-9a-f]{16}$/.test(key),'selection');
  const {row,spec,expiresAt,rolling} = await transaction(pool,async db=>{
    await db.query('SET TRANSACTION READ ONLY');
    const ctx = await P.binding(db);
    need(ctx.predecessorCycle && !Object.hasOwn(process.env,'SCOUT_P0_QUEUE_AUTHORITY') &&
      [undefined,'false'].includes(process.env.SCOUT_P0_QUEUE_ENABLED),'active');
    const spec=specFor(ctx,key);
    need(spec,'selection');
    const rows = (await P.candidates(db,ctx)).filter(x=>P.subjectKey(x.row.id)===key);
    need(rows.length===1 && hash(rows[0].row)===spec.queueHash,'selection');
    P.preliminary(rows[0].row,ctx);
    if(ctx.window){
      const {rows:[{instant}]}=await db.query('SELECT t AS instant FROM clock_timestamp() t');
      need(ctx.window.release===process.env.RENDER_GIT_COMMIT && +instant<Date.parse(ctx.window.opensAt),'expired');
      validateSpec(rows[0].row,spec,instant);
      need(!await require('./acquisitionCandidateDecision').latestDecision(db,
        {tenantId:'10',candidateId:rows[0].row.id}),'admission_conflict');
    }
    return {row:rows[0].row,spec,expiresAt:expiry(ctx,spec),rolling:!!ctx.window};
  });
  // Re-obtain only the bytes of the independently reviewed captures. Preserve
  // their original identities and times. Never mint a new verification here.
  const captures=[];
  for (const [i,page] of spec.pages.entries()) {
    if(rolling){
      // The immutable digest supplies the destination, never the browser.
      // Pin the validated public IP while retaining TLS hostname validation.
      captures.push(await replayPage(page,resolveOfficialEnrichmentDomain(row)));
      continue;
    }
    const href = spec.captureUrls?.[i] || page.sourceUrl;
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
    captures.push(originalCapture(text,page,spec.archiveFields?.[i]));
  }
  const review={tenantId:'10',candidateId:row.id,queueHash:spec.queueHash,verifiedAt:spec.verifiedAt,pages:spec.pages};
  const packet={review,captures,expiresAt,operation};
  const plan=await processAdmission(pool,packet,null,actor);
  const held=spec.classification!==row.vertical;
  return {plan:{...plan,name:spec.name || row.company,classification:spec.classification,
    hold:held?'Entertainment venue with public food service. The current mission requires a restaurant business for front-of-house work.':null},
    packet:held?null:packet};
}
async function subjects(pool) {
  return transaction(pool,async db=>{
    await db.query('SET TRANSACTION READ ONLY');
    const ctx=await P.binding(db);
    need(ctx.window && ctx.window.release===process.env.RENDER_GIT_COMMIT &&
      !Object.hasOwn(process.env,'SCOUT_P0_QUEUE_AUTHORITY') &&
      [undefined,'false'].includes(process.env.SCOUT_P0_QUEUE_ENABLED),'active');
    return ctx.window.reviews.map(({key,classification})=>({key,classification}));
  });
}
module.exports={replayPage,preview,subjects,validateSpec,assertAdmissible,qualificationRow,cohortDay};
