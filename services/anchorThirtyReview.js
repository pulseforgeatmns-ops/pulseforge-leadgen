'use strict';
const T=require('./anchorReleaseTransfer');
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {normalizeDomain,resolveOfficialEnrichmentDomain}=require('../utils/canonicalEmailEligibility');
const paths=require('../config/anchorReviewedSourcePaths.json');
const reasons=['','category_review','','no_additional_source','','','street_conflict','','','','leadership_conflict','address_conflict','','','','','','','','category_review','insufficient_location','','','','','','','address_conflict'];
function select(rows) {
  return T.domains.map(domain=>{
    const candidates=rows.filter(x=>Number(x.client_id)===10 && normalizeDomain(x.website_url)===domain);
    return candidates.length===1 ? candidates[0] : null;
  });
}
async function cohort(db) {
  return select((await db.query('SELECT * FROM scout_unenriched WHERE client_id=10')).rows);
}
function fingerprint(row) {
  return row ? hash([row.id,row.company,row.location,row.website_url,row.vertical,row.source,row.notes]) : null;
}
async function review(row,index,check) {
  const domain=T.domains[index];
  if(!paths[domain])return {reason:reasons[index]||'hold'};
  if(resolveOfficialEnrichmentDomain(row)!==domain)return {reason:'domain_conflict'};
  const B=require('./scoutFacilityBuyerEvidenceCompletion');
  if(!B.shouldAttemptResearch(B.parseCompletionState(row.notes)))return {reason:'research_exhausted'};
  const pages=[];
  const web=require('./scoutCommercialEvidenceCollection');
  const sources=[];
  for(const {path} of paths[domain].slice(0,2)) {
    if(!/^\/[a-z0-9_-]+(?:\/[a-z0-9_-]+)*(?:\.cfm)?$/i.test(path))continue;
    await check();
    const url=new URL('https://'+domain+path);
    try {
      const res=await require('./scoutSourceFailure').read(web,url,{timeoutMs:6000,responseBytes:256*1024});
      pages.push({url:url.href,text:res.body});
      sources.push({url:url.href,digest:hash(res.body)});
    } catch {sources.push({url:url.href,failed:true});}
  }
  if(!pages.length)return {reason:'source_unavailable',sources};
  const own=require('./scoutIntakeIdentity').speaker(row);
  const statements=B.extractFacilityBuyerStatements(pages,domain,own);
  const result={sources,statements:statements.slice(0,12)};
  if(pages.length!==sources.length)return {...result,reason:'partial_source'};
  try {
    require('./scoutQueueAdmission').substantiveEvidence(result.statements,row);
    return {...result,reason:'source_replay_and_admission_required'};
  } catch {return {...result,reason:'insufficient_verified_evidence'};}
}
async function run(pool) {
  const p=await T.receipt(pool);
  if(!p || p.to!==process.env.RENDER_GIT_COMMIT)return;
  const id=hash([T.key,'review']);
  if((await pool.query("SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1",[id])).rowCount)return;
  const I=require('./anchorInventoryWorker'),R=require('./anchorRampGrant');
  async function check(){
    await I.current(pool,p.inventory);
    const r=await R.latest(pool);
    const {now}=await I.context(pool);
    if(r?.id!==p.ramp)throw Error('ramp_changed');
    R.validate(r,p.from,now);
  }
  await check();
  const insert=(key,type,data)=>pool.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
    VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING`,[key,type,data]);
  if(!(await insert(id,'anchor_review_started',{transfer:T.key})).rowCount)return;
  const plan=await require('./anchorInventory').inventory(pool);
  const rows=await cohort(pool);
  for(const [index,row] of rows.entries()) {
    await check();
    const state=plan.find(x=>x.id===String(row?.id))?.state;
    let result={reason:'scope_or_record_changed'};
    if(row && fingerprint(row)===p.rows[index] && state==='qualification_evidence_deferred'){
      result=await review(row,index,check);
    }
    await insert(hash([id,index]),'anchor_review_result',{review:id,index,domain:T.domains[index],
      queueId:row?.id||null,...result});
  }
  await insert(hash([id,'complete']),'anchor_review_complete',{review:id,count:rows.length});
}
module.exports={select,cohort,fingerprint,review,run};
