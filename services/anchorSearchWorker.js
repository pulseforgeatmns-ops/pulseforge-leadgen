'use strict';
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {resolveOfficialEnrichmentDomain}=require('../utils/canonicalEmailEligibility');
const T=require('./anchorSearchResumeTransfer');
const original=require('./anchorReleaseTransfer');
const review=require('./anchorThirtyReview');
const net=require('./anchorSearchHttp');
const paths=require('../config/anchorReviewedSourcePaths.json');
const {need}=require('./anchorV3');
const providers=['exa','parallel'];
async function research(row,domain,check,record) {
  const web=require('./scoutCommercialEvidenceCollection');
  const discovered={},sources=[],pages=new Map();
  const city=row.location.match(/\b(Manchester|Bedford|Londonderry|Hooksett|Auburn|Goffstown|Nashua|Merrimack),?\s+(?:NH|New Hampshire)\b/i)?.[1];
  if(!city)return {reason:'geography_review'};
  for(const provider of providers){
    await check();
    try {discovered[provider]=await net.search(provider,domain,row.company,city,web);}
    catch(e){
      const reason=net.failure(e);
      await record('anchor_search_stop',{provider,reason});
      return {reason:'provider_hold',provider};
    }
  }
  const urls=new Set((paths[domain]||[]).map(x=>'https://'+domain+x.path));
  for(let i=0;i<5;i++)for(const p of providers)if(discovered[p][i])urls.add(discovered[p][i]);
  for(const url of [...urls].slice(0,4)){
    let page;
    try {page=await net.capture(web,url,domain,check);}
    catch(e){
      await check();
      sources.push({url,failure:net.failure(e)});
      continue;
    }
    sources.push({url,final:page.sourceUrl,digest:require('node:crypto').createHash('sha256').update(page.html).digest('hex'),at:page.capturedAt});
    pages.set(page.sourceUrl,page);
  }
  const result={sources,hits:providers.map(p=>[p,discovered[p].length])};
  if(!pages.size)return {...result,reason:'source_unavailable'};
  const identity=require('./scoutIntakeIdentity');
  const observations=[],facts=[];
  for(const {html,sourceUrl} of pages.values()){
    const observation=identity.qualificationPage(html,{name:row.company,location:row.location});
    observations.push(observation.association);
    facts.push(...identity.statements(observation,sourceUrl,domain).facts);
  }
  if(!identity.bound(observations))return {...result,reason:'premises_unverified'};
  if(sources.some(x=>x.failure))return {...result,reason:'partial_source'};
  try {
    const statements=require('./scoutQueueAdmission').substantiveEvidence([...new Map(facts.map(x=>[x.statement,x])).values()],row);
    return {...result,statements,verifiedAt:new Date().toISOString(),rowHash:require('./scoutBoundedAcquisitionBudget').hash(row),reason:'manager_admission_required'};
  }catch{return {...result,reason:'insufficient_verified_evidence'};}
}
async function cycle(db,p,prior) {
  const I=require('./anchorInventoryWorker'),R=require('./anchorRampGrant');
  async function check(){
    await I.current(db,p.inventory);
    const r=await R.latest(db);
    const {now,revision}=await I.context(db);
    need(p.ramp===r?.id && T.linked(p,prior,revision) && process.env.EXA_API_KEY?.trim() &&
      process.env.PARALLEL_API_KEY?.trim(),'anchor_search_inactive');
    R.validate(r,prior.from,now);
  }
  await check();
  const seen=await db.query("SELECT id,event_type FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type IN ('anchor_search_claim','anchor_search_stop','anchor_search_result')");
  const resolved=hash([hash([p.resumes,'benchmark',0]),'anchor_search_stop']);
  if(seen.rows.some(x=>x.event_type==='anchor_search_stop' && x.id!==resolved))return;
  const ids=new Set(seen.rows.map(x=>x.id));
  const quota=await db.query("SELECT count(*) AS n FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type='anchor_search_claim' AND (payload->>'reserved')='true' AND created_at>=now()-interval '24 hours'");
  if(Number(quota.rows[0].n)>=30)return;
  const rows=(await db.query('SELECT * FROM scout_unenriched WHERE client_id=10 ORDER BY id')).rows;
  const batch=review.select(rows);
  const plan=await require('./anchorInventory').inventory(db);
  const eligible=new Set(plan.filter(x=>x.state==='qualification_evidence_deferred').map(x=>x.id));
  const B=require('./scoutFacilityBuyerEvidenceCompletion');
  const reservedDomains=new Set(T.domains);
  const work=batch.map((row,index)=>({row,index,domain:T.domains[index]}));
  for(const row of rows){
    const domain=resolveOfficialEnrichmentDomain(row);
    if(domain && !reservedDomains.has(domain) && eligible.has(String(row.id)))work.push({row,domain,index:null});
  }
  for(const {row,index,domain} of work){
    const id=hash([T.key,index===null?'inventory':'benchmark',index??row.id]);
    if(ids.has(id)){
      if(!ids.has(hash([id,'anchor_search_result']))){
        // Under the exclusive worker lock a prior interrupted attempt must never re-spend.
        await db.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) SELECT $1,'10','anchor_search_result',payload || $2::jsonb FROM acquisition_outbound_events WHERE id=$3 AND tenant_id='10' AND event_type='anchor_search_claim' ON CONFLICT DO NOTHING",
          [hash([id,'anchor_search_result']),JSON.stringify({reason:'interrupted_hold'}),id]);
      }
      continue;
    }
    let reason=null;
    if(!row || !eligible.has(String(row.id)) || resolveOfficialEnrichmentDomain(row)!==domain ||
      (index!==null && review.fingerprint(row)!==prior.rows[index]))reason='scope_or_record_changed';
    else if(index!==null && !Object.hasOwn(paths,domain))reason='prior_review_hold';
    else if(!B.shouldAttemptResearch(B.parseCompletionState(row.notes)))reason='research_exhausted';
    if(index===null && reason)continue;
    await check();
    const base={index,queueId:row?.id||null,domain,transfer:T.key};
    const insert=(key,type,data)=>db.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING",[key,type,{...base,...data}]);
    const record=(type,data)=>insert(hash([id,type]),type,data);
    if(!(await insert(id,'anchor_search_claim',{reserved:!reason})).rowCount)return;
    let result;
    try { result=reason?{reason}:await research(row,domain,check,record); }
    catch(error){
      await check();
      if(error.code)throw error;
      result={reason:'research_error'};
    }
    await record('anchor_search_result',result);
    if(!reason)return;
  }
}
async function run(pool){
  const p=await T.receipt(pool);
  if(!p || p.to!==process.env.RENDER_GIT_COMMIT)return;
  const db=await pool.connect();
  try{
    if(!(await db.query("SELECT pg_try_advisory_lock(hashtext('anchor_search_v2')) AS ok")).rows[0].ok)return;
    await cycle(db,p,await original.receipt(db));
  }finally{db.release(true);}
}
module.exports={run,research};
