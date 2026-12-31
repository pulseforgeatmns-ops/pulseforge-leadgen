'use strict';
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const G=require('./anchorContinuousGrant'),P=require('./anchorContinuousProjection'),S=require('./anchorContinuousResearch');
const {resolveOfficialEnrichmentDomain}=require('../utils/canonicalEmailEligibility');
const {GovernedOutboundStore,ownershipNameKey,ownershipDomain}=require('./governedOutboundStore');
const {classifyInventoryOwnership}=require('./outboundInventory');
const net=require('./anchorSearchHttp');
const monid=require('./anchorMonidCandidate');
const types=['discovered','research_result','contact_result','verification_result','prepared','hold'];
const event=step=>'anchor_continuous_'+step;
const key=(candidate,step,token)=>hash(['anchor_continuous_v1',candidate,step,token||null]);
async function write(db,candidate,step,token,payload){
  return (await db.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING",
    [key(candidate,step,token),event(step),{candidate,...payload}])).rowCount===1;
}
const reason=e=>/^[a-z_0-9]{3,90}$/.test(e?.code||'')?e.code:'continuous_work_held';
async function clear(db,row,email){
  const store=new GovernedOutboundStore(db,'10'),item={candidateId:S.stableCandidate(row),queueId:String(row.id),domain:row.domain,
    website:row.website_url,company:row.company,location:row.location,companyId:'',...(email?{email}:{})};
  if((await classifyInventoryOwnership(store,item,{pool:db,clientId:10})).kind!=='clear')return false;
  if(await store.preContactSuppression(item,{continuous:true}))return false;
  if(email&&((await db.query("SELECT 1 FROM prospects WHERE lower(email)=$1 LIMIT 1",[email])).rowCount||await store.suppression(item)))return false;
  return true;
}
function latestByCandidate(events){
  const map=new Map();
  for(const e of events){
    const id=e.payload?.candidate;if(!id)continue;
    const c=map.get(id)||{};
    c[e.event_type]=e;map.set(id,c);
  }
  return map;
}
async function inventory(db){
  const plan=await require('./anchorInventory').inventory(db);
  const eligible=new Set(plan.filter(x=>['qualification_evidence_deferred','reconciliation_required','retained_contact_review','assess_monid'].includes(x.state)).map(x=>x.id));
  const {rows}=await db.query("SELECT * FROM scout_unenriched WHERE client_id=10 ORDER BY id");
  const list=[];
  for(const row of rows){
    if(!eligible.has(String(row.id)))continue;
    const source=S.rowFor(row,resolveOfficialEnrichmentDomain(row));
    if(source)list.push({row:source,candidate:S.stableCandidate(source)});
  }
  return list;
}
async function current(pool,id){
  const g=await G.current(pool);
  if(g.id!==id)throw Object.assign(Error('continuous_grant_changed'),{code:'continuous_grant_changed'});
  return g;
}
async function researchOne(pool,g,row,candidate,token){
  const claim=key(candidate,'research_claim',token);
  if(!(await write(pool,candidate,'research_claim',token,{grant:g.id})))return false;
  const check=async()=>{await current(pool,g.id);if(!await clear(pool,row))throw Object.assign(Error('continuous_suppression'),{code:'continuous_suppression'});};
  let result;
  try{
    await check();
    result=await S.research(row,check);
    // Only spend from a confirmed free balance if official direct research
    // failed to establish fit or a named role. A failed provider does not
    // prevent direct/public work or use of the other approved free provider.
    if(result.business!=='qualified'||!result.contact?.person){
      const web=require('./scoutCommercialEvidenceCollection'),hints=[];
      for(const provider of ['exa','parallel']){
        const live=await current(pool,g.id);
        if(!(await G.counts(pool,live,provider)).remaining)continue;
        if(!process.env[provider.toUpperCase()+'_API_KEY']?.trim())continue;
        try{
          await G.reserve(pool,g.id,provider,key(candidate,'research_'+provider,token));
          await check();
          hints.push(...await net.search(provider,row.domain,row.company,S.cityOf(row.location),web));
        }catch(e){await G.hold(pool,g.id,provider,net.failure(e));await write(pool,candidate,'hold',key(candidate,provider,token),{grant:g.id,reason:net.failure(e),stage:'research'});}
      }
      if(hints.length){
        const enhanced=await S.research(row,check,hints);
        if(enhanced.business==='qualified'&&(result.business!=='qualified'||enhanced.contact?.person))result=enhanced;
      }
    }
    await check();
    await write(pool,candidate,'research_result',token,{...result,row,grant:g.id,claim});
    if(result.business==='qualified'&&result.contact?.person&&result.contact.email)
      await write(pool,candidate,'contact_result',key(candidate,'research_result',token),{grant:g.id,researchId:key(candidate,'research_result',token),
        person:result.contact.person,title:result.contact.title,email:result.contact.email,source:'official_directory',evidence:result.contact.evidence});
  }catch(e){await write(pool,candidate,'hold',token,{grant:g.id,reason:reason(e),stage:'research'});}
  return true;
}
async function lookupContact(pool,g,id,c){
  const r=c.anchor_continuous_research_result;
  if(r?.payload?.business!=='qualified'||c.anchor_continuous_contact_result?.payload?.researchId===r.id||!await clear(pool,r.payload.row))return false;
  const provider=r.payload.contact?.person?'monid_enrich':'monid_search';
  if(!(await G.counts(pool,g,provider)).remaining||process.env.ANCHOR_MONID_ENABLED!=='true')return false;
  if(!await write(pool,id,'contact_claim',r.id,{grant:g.id,researchId:r.id}))return false;
  try{
    if(provider==='monid_enrich'){
      const result=await monid.continuousEnrich(pool,g.id,id);
      const p=r.payload.contact;
      await write(pool,id,'contact_result',r.id,{grant:g.id,researchId:r.id,person:p.person,title:p.title,
        evidence:p.evidence,email:result.email,runId:result.runId,source:'provider_chain',reason:result.email?null:'direct_address_missing'});
    }else{
      const result=await monid.continuousSearch(pool,g.id,id);
      await write(pool,id,'contact_result',r.id,{grant:g.id,researchId:r.id,suggestion:result.suggestion,runId:result.runId,
        reason:result.conflict?'conflicting_identities':'official_role_corroboration_required'});
    }
  }catch(e){await G.hold(pool,g.id,provider,reason(e));await write(pool,id,'hold',r.id,{grant:g.id,reason:reason(e),stage:'contact'});}
  return true;
}
async function corroborateOne(pool,g,id,c){
  const r=c.anchor_continuous_research_result,k=c.anchor_continuous_contact_result;
  const suggestion=k?.payload?.suggestion,row=r?.payload?.row;
  if(!suggestion||!row||k.payload.researchId!==r.id||r.payload.contact?.person||
    r.payload.business!=='qualified'||!await clear(pool,row))return false;
  const providers=[];
  for(const provider of ['exa','parallel'])
    if((await G.counts(pool,g,provider)).remaining&&process.env[provider.toUpperCase()+'_API_KEY']?.trim())providers.push(provider);
  if(!providers.length)return false;
  const token=hash([r.id,k.id,g.id,'corroboration']);
  if(!await write(pool,id,'corroboration_claim',token,{grant:g.id,researchId:r.id,contactId:k.id}))return false;
  const check=async()=>{await current(pool,g.id);if(!await clear(pool,row))throw Object.assign(Error('continuous_suppression'),{code:'continuous_suppression'});};
  try{
    const web=require('./scoutCommercialEvidenceCollection'),hints=[];
    for(const provider of providers){
      await G.reserve(pool,g.id,provider,hash([id,token,provider]));
      try{await check();hints.push(...await net.search(provider,row.domain,row.company,S.cityOf(row.location),web,fetch,suggestion.name));}
      catch(e){await G.hold(pool,g.id,provider,net.failure(e));}
    }
    const result=await S.research(row,check,hints);
    if(result.business==='qualified'&&result.contact?.person===suggestion.name){
      await check();
      const researchId=key(id,'research_result',token);
      await write(pool,id,'research_result',token,{...result,row,grant:g.id,corroborates:k.id});
      if(result.contact.email)await write(pool,id,'contact_result',researchId,{grant:g.id,researchId,person:result.contact.person,
        title:result.contact.title,email:result.contact.email,source:'official_directory',evidence:result.contact.evidence});
    }else await write(pool,id,'hold',token,{grant:g.id,reason:result.contact?.person?'conflicting_identities':'official_role_corroboration_required',stage:'contact'});
  }catch(e){await write(pool,id,'hold',token,{grant:g.id,reason:reason(e),stage:'contact'});}
  return true;
}
async function verifyOne(pool,g,id,c){
  const r=c.anchor_continuous_research_result,k=c.anchor_continuous_contact_result;
  if(!k?.payload?.email||!r||k.payload.researchId!==r.id||c.anchor_continuous_verification_result?.payload?.contactId===k.id||
     !await clear(pool,r.payload.row,k.payload.email))return false;
  // Preserve verification credits when the approved sequence cannot be filled.
  if(!S.boundContact(r.payload,k.payload))return false;
  try{
    require('./anchorContinuousPreparation').reviewCopy(require('./anchorV3').catalog(),r.payload.row,r.payload,k.payload);
  }catch(e){
    if(!e.code)throw e;
    await write(pool,id,'hold',hash([k.id,e.code]),{grant:g.id,reason:reason(e),stage:'copy'});return false;
  }
  if(!(await G.counts(pool,g,'bouncer')).remaining||process.env.BOUNCER_ENABLED!=='true')return false;
  if(!await write(pool,id,'verify_claim',k.id,{grant:g.id,researchId:r.id,contactId:k.id}))return false;
  try{
    const result=await monid.continuousVerify(pool,g.id,id);
    await write(pool,id,'verification_result',k.id,{...result,grant:g.id,researchId:r.id,contactId:k.id});
  }catch(e){await G.hold(pool,g.id,'bouncer',reason(e));await write(pool,id,'hold',k.id,{grant:g.id,reason:reason(e),stage:'verification'});}
  return true;
}
async function discoverOne(pool,g){
  const web=require('./scoutCommercialEvidenceCollection');
  // The cursor spans all approved towns and commercial categories; retain
  // prior query checkpoints across deploys. Replay only on a new weekly slot.
  const week=Math.floor(g.now/(7*86400000));
  for(const provider of ['exa','parallel']){
    if(!(await G.counts(pool,g,provider)).remaining||!process.env[provider.toUpperCase()+'_API_KEY']?.trim())continue;
    const lanes=['relationship','renewal','opening','records','turnover','hiring'];
    const start=Math.floor(g.now/86400000)%lanes.length;
    for(const town of S.TOWNS)for(const vertical of S.scopes.concat(['early_learning','str_manager','multi_site','professional_office','executive_office','daycare','childcare']))for(const lane of [...lanes.slice(start),...lanes.slice(0,start)]){
      const task=hash(['anchor_continuous_discovery',week,provider,town,vertical,lane]);
      if(!await write(pool,task,'discovery_claim',null,{grant:g.id,provider,town,vertical,week,lane}))continue;
      try{
        await G.reserve(pool,g.id,provider,task);
        const check=()=>current(pool,g.id);
        await check();
        const urls=await net.discover(provider,town,vertical,web,fetch,lane);
        for(const {domain,url} of urls){
          try{
            const page=await net.capture(web,url,domain,check);
            for(const row of S.discoveredRows(page,town,vertical)){
              await write(pool,S.stableCandidate(row),'discovered',null,{grant:g.id,row,sourceUrl:page.sourceUrl,proof:S.pageProof(page),query:task,lane});
            }
          }catch{/* Unsupported pages remain discovery hints only. */}
        }
        await write(pool,task,'discovery_result',null,{grant:g.id,urls:urls.length});
      }catch(e){await G.hold(pool,g.id,provider,net.failure(e));await write(pool,task,'hold',null,{grant:g.id,reason:net.failure(e),stage:'discovery'});}
      return true;
    }
  }
  return false;
}
async function cycle(pool,g){
  const status=await P.status(pool);
  if(!status.demand||status.demand.state==='green')return status;
  const events=await P.readEvents(pool),map=latestByCandidate(events);
  try{
    const prepared=await require('./anchorContinuousPreparation').run(pool,events,status.demand.shortage);
    if(prepared?.readyForReview)return {step:'prepared',count:prepared.candidateCount};
  }catch(e){if(!e.code)throw e;await write(pool,hash([g.id,'preparation']),'hold',hash([g.id,e.code]),{grant:g.id,reason:e.code,stage:'preparation'});}
  // Always advance existing work before discovering another business.
  for(const [id,c] of map)if(await verifyOne(pool,g,id,c))return {step:'verification'};
  for(const [id,c] of map)if(await corroborateOne(pool,g,id,c))return {step:'corroboration'};
  for(const [id,c] of map)if(await lookupContact(pool,g,id,c))return {step:'contact'};
  const pending=await inventory(pool);
  const found=[...map].filter(([,c])=>c.anchor_continuous_discovered).map(([candidate,c])=>({candidate,row:c.anchor_continuous_discovered.payload.row}));
  const unique=new Map([...pending,...found].map(x=>[x.candidate,x]));
  for(const {row,candidate} of unique.values()){
    const c=map.get(candidate);
    if(c?.anchor_continuous_verification_result||c?.anchor_continuous_prepared)continue;
    const original=c?.anchor_continuous_research_result;
    // A new research epoch is permitted only after seven days. A successful
    // current qualification is retained while provider capacity is exhausted.
    if(original&&original.payload.business==='qualified'&&g.now-Date.parse(original.created_at)<30*86400000)continue;
    const token=hash([row,Math.floor(g.now/(7*86400000))]);
    await write(pool,candidate,'discovered',null,{grant:g.id,row,source:'existing_inventory'});
    if(!await clear(pool,row))continue;
    if(await researchOne(pool,g,row,candidate,token))return {step:'research'};
  }
  if(await discoverOne(pool,g))return {step:'discovery'};
  return {...status,hold:'free_capacity_or_inventory_shortfall'};
}
async function run(pool){
  let grant;try{grant=await G.current(pool);}catch(e){if(e.code)return {held:e.code};throw e;}
  const lock=await pool.connect();
  try{
    if(!(await lock.query("SELECT pg_try_advisory_lock(hashtext('anchor_continuous_worker_v1')) AS ok")).rows[0].ok)return {held:'busy'};
    const claim=await lock.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
      SELECT $1||floor(extract(epoch FROM statement_timestamp())/300)::text,'10','anchor_continuous_cycle',$2::jsonb
      ON CONFLICT DO NOTHING`,['anchor_continuous_cycle:'+grant.id+':',JSON.stringify({grant:grant.id})]);
    if(claim.rowCount!==1)return {held:'already_checked'};
    return await cycle(pool,await current(pool,grant.id));
  }finally{lock.release(true);}
}
module.exports={run,clear,write,key,latestByCandidate,inventory,cycle};
