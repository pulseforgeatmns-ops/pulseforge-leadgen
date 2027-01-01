'use strict';

// Anchor's only Monid transport. The caller owns one durable reservation per
// logical lookup. Inspect and GET never submit work. A POST is never replayed.
const { setTimeout: delay } = require('node:timers/promises');
const { assertResearchProviderAllowed } = require('../utils/anchorResearchProviderPause');
const { getResearchBudgetScope } = require('./anchorTriggerEventResearchBudget');
const { resolveOfficialEnrichmentDomain, isPersonalEmailProviderDomain,
  isHostedBuilderDomain } = require('../utils/canonicalEmailEligibility');
const { invalidOutreachEmailReason } = require('../utils/emailGuard');
const SEARCH = '/free/people/search-by-description';
const ENRICH = '/free/people/enrich';
const ORIGIN = 'https://api.monid.ai/v1/';
function deny(code) { throw Object.assign(new Error(code), { code }); }

// A synchronous, single-use capability for one HTTP check. The generic
// research scope, an environment flag, or a caller-supplied object cannot mint it.
const permits = new WeakSet();
function consumePermit(permit) { return permits.delete(permit); }

function guard(expiresAt) {
  if (process.env.ANCHOR_MONID_ENABLED !== 'true') deny('monid_disabled');
  if (!(Date.parse(expiresAt) > Date.now())) deny('monid_expired');
  // Existing paid/trigger budgets don't confer permission to use this provider.
  if (getResearchBudgetScope()) deny('monid_wrong_budget');
  const token = process.env.ANCHOR_MONID_API_KEY;
  if (!/^monid_live_[a-zA-Z0-9._-]{15,240}$/.test(token || '')) deny('monid_key_unavailable');
  return token;
}

function zero(amount, currency) {
  return typeof amount === 'number' ? amount === 0 && currency === 'USD'
    : amount?.value === 0 && amount.currency === 'USD';
}
function checkPrice(data, endpoint) {
  const price = data?.price;
  if (data?.provider !== 'sft' || data.endpoint !== endpoint || price?.type !== 'PER_CALL'
    || !zero(price.amount, price.currency) || (price.flatFee ?? 0) !== 0)
    deny('monid_free_price_unconfirmed');
}
// A completed provider no-match is a candidate outcome, not an outage.
function searchNoMatch(data){
  return data?.provider==='sft'&&data.endpoint===SEARCH&&data.status==='COMPLETED'&&
    data.providerResponse?.httpStatus===404&&data.providerResponse?.error?.error?.code==='not_found';
}
function runError(code,path,http,data){
  const stage=path==='run'?'submit':path==='inspect'?'inspect':'poll';
  const details={stage,http:Number.isInteger(http)?http:null};
  if(typeof data?.runId==='string' && /^[a-zA-Z0-9_-]{1,100}$/.test(data.runId))details.runId=data.runId;
  if(typeof data?.errorCode==='string' && /^[A-Z][A-Z0-9_]{1,64}$/.test(data.errorCode))details.errorCode=data.errorCode;
  if(['TIMED_OUT','FAILED','BLOCKED','COMPLETED','STOPPED'].includes(data?.status))details.state=data.status;
  if(Number.isInteger(data?.providerResponse?.httpStatus))details.providerStatus=data.providerResponse.httpStatus;
  throw Object.assign(new Error(code),{code,details});
}
async function exchange(path, payload, expiresAt, signal, key) {
  const token = guard(expiresAt);
  const permit = {};
  permits.add(permit);
  try { assertResearchProviderAllowed('monid', '10', permit); }
  finally { permits.delete(permit); }
  if (signal.aborted) deny('monid_timeout');
  try {
    const res = await fetch(ORIGIN + path, {
      method: payload ? 'POST' : 'GET', redirect: 'error', signal,
      headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json', ...(key?{'Idempotency-Key':key}:{}) },
      body: payload ? JSON.stringify(payload) : undefined,
    });
    const data=await res.json().catch(()=>null);
    if(![200,202].includes(res.status)){
      // Monid can expose the upstream 404 as the HTTP response for a completed
      // run. Only the explicit, bound search no-match envelope may proceed to
      // lookup's run identity, input, price and billing checks.
      if(res.status===404&&(path==='run'||path.startsWith('runs/'))&&searchNoMatch(data))return data;
      const code=res.status===429?'monid_rate_limited':res.status===408?'monid_run_timeout':
        res.status===403?'monid_scope_denied':'monid_http_error';
      runError(code,path,res.status,data);
    }
    if(!data)runError('monid_invalid_response',path,res.status);
    return data;
  } catch (err) {
    if(err.details)throw err;
    runError(signal.aborted?'monid_timeout':'monid_unavailable',path);
  }
}

// Serialize reservations across API replicas. Count uncertain attempts too.
// Never put the identity, email, request body, key or response into agent_log.
async function reserveFreeRun(db, endpoint) {
  const { transaction } = require('./scoutBoundedAcquisitionBudget');
  await transaction(db, async client => {
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', ['anchor:monid:' + endpoint]);
    const { rows:[usage] } = await client.query(`SELECT
      count(*) FILTER (WHERE ran_at >= statement_timestamp() - interval '1 minute') AS recent,
      count(*) AS daily FROM agent_log WHERE client_id=10 AND agent_name='scout_monid'
      AND action='reserve_free_run' AND payload->>'tool'=$1 AND ran_at >= statement_timestamp() - interval '24 hours'`, [endpoint]);
    if (!(Number(usage?.recent) < 3 && Number(usage?.daily) < 30)) deny('monid_free_limit');
    const saved = await client.query(`INSERT INTO agent_log(agent_name,action,payload,status,ran_at,client_id)
      VALUES ('scout_monid','reserve_free_run',$1::jsonb,'success',clock_timestamp(),10)`,
      [JSON.stringify({tool:endpoint})]);
    if (saved.rowCount !== 1) deny('monid_counter_unavailable');
  });
}

async function lookup(endpoint, body, expiresAt, db, beforeRun, checkpoint) {
  if (![SEARCH, ENRICH].includes(endpoint)) deny('monid_endpoint');
  const target = { provider: 'sft', endpoint };
  const signal = AbortSignal.timeout(120000);
  let data,id;
  if(checkpoint?.resume){
    // Resume only a run ID loaded from a durable bound checkpoint. GET cannot
    // start work. Validate the same provider/endpoint and exact original input.
    id=checkpoint.resume;
    await beforeRun();
    data=await exchange('runs/'+id,null,expiresAt,signal);
    if(data.provider!=='sft'||data.endpoint!==endpoint||
       require('../packages/acquisition-mission/DailyOutboundPolicy').hash(data.input?.body??null)!==
       require('../packages/acquisition-mission/DailyOutboundPolicy').hash(body))deny('monid_resume_mismatch');
  }else{
    checkPrice(await exchange('inspect', target, expiresAt, signal), endpoint);
    await beforeRun();
    await reserveFreeRun(db, endpoint);
    data = await exchange('run', { ...target, input: { body }, ...(checkpoint?{maxCost:0}:{}) }, expiresAt, signal,checkpoint?.key);
    id=data?.runId;
    if (typeof id !== 'string' || !/^[a-zA-Z0-9_-]{1,100}$/.test(id)) deny('monid_run_identity');
    if(checkpoint)await checkpoint.save(id);
  }
  for (let poll = 0; ; poll++) {
    if (data?.runId !== id) deny('monid_run_identity');
    const phase=poll||checkpoint?.resume?'poll':'run';
    if(['FAILED','TIMED_OUT','STOPPED','BLOCKED'].includes(data.status))
      runError('monid_'+data.status.toLowerCase(),phase,null,data);
    if(data.price || data.status==='COMPLETED')checkPrice(data, endpoint);
    const costs = ['actualCost','reportedCost','calculatedCost']
      .map(k => data.billing?.[k]).filter(v => v != null);
    if (!costs.every(v => zero(v, data.billing?.currency))) deny('monid_cost_mismatch');
    if(data.cost!=null&&!zero(data.cost))deny('monid_cost_mismatch');
    if (data.status === 'COMPLETED') {
      // A synchronous POST can return a terminal summary without the original
      // input. The persisted run GET is the authoritative input receipt.
      // Never submit again; validate all observed prices/costs above before GET.
      if(checkpoint&&!checkpoint.resume&&poll===0){
        data=await exchange('runs/'+id,null,expiresAt,signal);
        continue;
      }
      if(checkpoint||searchNoMatch(data)){
        if(require('../packages/acquisition-mission/DailyOutboundPolicy').hash(data.input?.body??null)!==
          require('../packages/acquisition-mission/DailyOutboundPolicy').hash(body))deny('monid_resume_mismatch');
      }
      // The REST detail exposes terminal cost as cost, not necessarily billing.
      // Every supplied amount must be zero and at least one must be present.
      if(!costs.length&&!zero(data.cost))deny('monid_missing_cost');
      if(searchNoMatch(data))return {id,output:{people:[]},noMatch:true};
      const status = data.providerResponse?.httpStatus;
      if (status === 404 && endpoint === ENRICH) return { id, output: null };
      if (status !== 200 || !data.output) runError('monid_provider_error',phase,null,data);
      return { id, output: data.output };
    }
    if (!['READY','RUNNING','PENDING','QUEUED'].includes(data.status) || poll >= 36) deny('monid_incomplete');
    await delay(3000, undefined, { signal }).catch(() => deny('monid_timeout'));
    data = await exchange('runs/' + id, null, expiresAt, signal);
  }
}

const NAME = /^[\p{L}][\p{L}'’.-]{0,49} [\p{L}][\p{L}'’.-]{0,49}$/u;
const EXCLUDE = /\b(?:former|retired|sales|marketing|student|patient|child|parent|family|intern|assistant to|deputy to)\b/i;
const CITY = /\b(Manchester|Bedford|Londonderry|Hooksett|Auburn|Goffstown|Nashua|Merrimack),?\s+(?:NH|New Hampshire)\b/i;
const org = s => String(s || '').normalize('NFKC').toLowerCase().replace(/[.,]/g,'').replace(/\s+/g,' ').trim();
function contactOk(p) {
  return typeof p?.name === 'string' && NAME.test(p.name) && !EXCLUDE.test(p.name)
    && typeof p.title === 'string' && /^[\p{L} /&.,’'()-]{2,100}$/u.test(p.title)
    && require('./anchorBuyerRole').classify(p.title).score>0 && !EXCLUDE.test(p.title);
}
function validPlan(a) {
  const plan = a?.knownContact == null ? ['professional_role','business_contact_route'] : ['business_contact_route'];
  return a?.kind === 'enrichment' && String(a.tenantId) === '10'
    && JSON.stringify(a.providers) === '["monid"]' && JSON.stringify(a.sourceTypes) === '["provider_api"]'
    && a.maxSpendUsd === 0 && a.providerCostUsd?.monid === 0 && a.maxRequests === plan.length
    && JSON.stringify(a.objectives) === JSON.stringify(plan)
    && (a.knownContact == null || contactOk(a.knownContact));
}
function createMonidProvider({ db, candidate, authority, premisesKey, recheck }) {
  if (!validPlan(authority) || String(candidate.tenant_id) !== '10'
    || !Number.isSafeInteger(Number(candidate.id)) || String(candidate.id) !== String(authority.candidateId) || !premisesKey
    || premisesKey !== authority.premisesKey || typeof recheck !== 'function') deny('monid_scope');
  const domain = resolveOfficialEnrichmentDomain(candidate);
  const city = candidate.location?.match(CITY)?.[1]?.toLowerCase();
  if (!city || !domain || domain !== candidate.domain?.toLowerCase() || isPersonalEmailProviderDomain(domain)
    || isHostedBuilderDomain(domain) || invalidOutreachEmailReason('contact@' + domain)
    || !/^[\p{L}\d &.,'’()/-]{2,120}$/u.test(candidate.company || '')) deny('monid_company');
  guard(authority.expiresAt);
  async function checkGrant() {
    if(String(authority.id).startsWith('anchor-inventory-'))
      await require('./anchorInventoryWorker').current(db,authority.executionRef);
  }
  const result = findings => ({ provider:'monid', sourceType:'provider_api', spendUsd:0, findings });
  const finding = (person, id, email = null) => ({
    tenantId:'10', candidateId:Number(candidate.id), premisesKey, contactIdentity:person.name,
    professionalRole:person.title, organizationAffiliation:candidate.company, contactRoute:email,
    contactVerification:'unverified', sourceType:'provider_api', observedAt:new Date().toISOString(),
    sourceRef:'https://api.monid.ai/v1/runs/' + id,
    statement: email ? 'Monid returned a work address requiring independent verification'
      : 'Monid returned a candidate role requiring employer review',
  });
  let selected = authority.knownContact;
  let index = 0;
  return { boundToExisting:true, async request({ request }) {
    if (request.provider !== 'monid' || request.sourceType !== 'provider_api'
      || request.requestNumber !== index + 1 || index >= authority.maxRequests
      || request.objective !== authority.objectives[index]) deny('monid_plan');
    index++;
    await recheck();
    // The agent has already committed both the durable reservation and
    // request checkpoint. Refuse stale or replayed grants before inspection.
    const { hash } = require('./scoutBoundedAcquisitionBudget');
    const claimed = await db.query(`UPDATE scout_candidate_execution_receipts
      SET result=jsonb_set(result,'{monidRequest}',to_jsonb($2::int))
      WHERE authority_id=$1 AND tenant_id='10' AND kind='enrichment' AND status='claimed'
      AND request_count=$2 AND authority_hash=$3 AND reserved_spend_usd=0
      AND research_mission_id=$4 AND candidate_ids=ARRAY[$5::bigint]
      AND COALESCE((result->>'monidRequest')::int,0)=$2-1
      AND result->'events'->-1->>'status'='request_checkpoint'
      AND result->'events'->-1->'request'=$6::jsonb`,
      [authority.id,index,hash(authority),authority.missionId,candidate.id,JSON.stringify(request)]);
    if (claimed.rowCount !== 1) deny('monid_receipt_mismatch');
    if (request.objective === 'professional_role') {
      const { id, output } = await lookup(SEARCH, {
        description: 'Current facilities managers, office managers, operations directors, directors or owners at '
          + candidate.company + ' (' + domain + ') in ' + city + ', New Hampshire, United States',
      }, authority.expiresAt, db, checkGrant);
      if (!Array.isArray(output?.people) || output.people.length > 10) deny('monid_search_shape');
      const matches = new Map();
      for (const p of output.people) {
        // Keep ambiguous director observations for review, without treating a
        // generic title as authority to enrich.
        const observation=p?.title==='Director' && typeof p.name==='string' &&
          NAME.test(p.name) && !EXCLUDE.test(p.name);
        if ((!contactOk(p) && !observation) || org(p.company) !== org(candidate.company)
          || typeof p.location !== 'string' || p.location.match(CITY)?.[1]?.toLowerCase() !== city) continue;
        matches.set(org(p.name), { name:p.name, title:p.title });
      }
      const people = [...matches.values()];
      selected = people.length === 1 && contactOk(people[0]) ? people[0] : null;
      // Multiple plausible contacts remain separate review findings. Never guess.
      return { ...result(people.map(p => finding(p, id))), stop: !selected };
    }
    if (!selected) deny('monid_no_unique_contact');
    const [firstName,lastName] = selected.name.split(' ');
    const { id, output } = await lookup(ENRICH, { firstName,lastName,companyDomain:domain }, authority.expiresAt, db, checkGrant);
    if (output === null) return result([]);
    const email = typeof output.email === 'string' ? output.email.trim().toLowerCase() : '';
    if ((output.employer != null && (typeof output.employer !== 'object' || Array.isArray(output.employer)))
      // A boolean false is only a lead for independent verification. Neither
      // value can yield a verified contact, admission or send authority here.
      || typeof output.verified !== 'boolean' || invalidOutreachEmailReason(email) || email.split('@')[1] !== domain
      || /^(info|admin|contact|support|customersupport|office|hello|sales|team|help|no-?reply|director|reception|billing|staff|careers|jobs|events|leasing|admissions|service|mail|frontdesk|general|manager|facilities|operations|hr|marketing|accounts)(?:[+._-].*)?@/.test(email)
      || (output.employer?.domain && String(output.employer.domain).toLowerCase() !== domain)
      || (output.employer?.name && org(output.employer.name) !== org(candidate.company)))
      deny('monid_email_unconfirmed');
    await recheck();
    return result([finding(selected, id, email)]);
  }};
}
// The eight-fit worker owns the claim. Never expose the transport or a
// caller-supplied query, destination, endpoint or price to a queue request.
async function researchFit(pool,domain) {
  const worker=require('./anchorContactPolicy');
  const job=await claimFit(pool,domain);
  if(!job)return;
  const {company,city,employer,expiresAt,check}=job;
  try{
    let person,search;
    if(domain==='trinity-hs.org'){
      await check('directory');
      const {source,assessment}=await require('./anchorOfficialDirectory').read(job);
      job.assess({...source,person:assessment?.person||null,decisions:assessment?.decisions||[],conflict:!assessment?.person});
      if(!assessment?.person)return await job.finish({status:'directory_unresolved'});
      person=assessment.person;
      search={id:source.digest};
    }else{
    const id=require('./anchorDirectoryGrant').runs?.[domain];
    if(!id)deny('monid_scope');
    await check('replay');
    const data=await exchange('runs/'+id,null,expiresAt,AbortSignal.timeout(20000));
    const expected='facilities or operations manager at '+company+' in '+city+', NH';
    if(!id || data.runId!==id || data.provider!=='sft' || data.endpoint!==SEARCH ||
       data.status!=='COMPLETED' || data.providerResponse?.httpStatus!==200 ||
       data.input?.body?.description!==expected || data.input.body.limit!==2 ||
       !zero(data.cost) || !Array.isArray(data.output?.people) || data.output.people.length>2 ||
       !(Date.parse(data.createdAt)<=Date.now() && Date.now()-Date.parse(data.createdAt)<30*86400000))
      deny('monid_saved_search_mismatch');
    const assessment=require('./anchorBuyerRole').evaluate(job,data.output.people);
    job.assess({search:id,observedAt:data.createdAt,decisions:assessment.decisions,conflict:assessment.conflict});
    person=assessment.person;
    if(!person)return await job.finish({status:assessment.conflict?'conflicting_identities':'no_unique_local_buyer',search:id});
    search={id};
    }
    const [firstName,lastName]=person.name.split(' ');
    const enriched=await lookup(ENRICH,{firstName,lastName,companyDomain:employer},expiresAt,pool,()=>check('enrich'),job.checkpoint('enrich'));
    const contact={...person,search:search.id,enrichment:enriched.id};
    const email=worker.address(job,person,enriched.output);
    if(!email || invalidOutreachEmailReason(email) || isPersonalEmailProviderDomain(employer) ||
      isHostedBuilderDomain(employer))return await job.finish({...contact,status:'direct_address_missing'});
    if(job.pending && job.pending!==email)
      return await job.finish({...contact,status:'retained_address_conflict'});
    return await job.verify({...contact,email});
  }catch(err){
    await job.finish({status:/^monid_[a-z_]+$/.test(err.code)?err.code:'contact_held',
      ...(err.details && /^monid_/.test(err.code)?{diagnostic:err.details}:{})});
  }
}
module.exports = { validPlan, createMonidProvider, consumePermit };

const verifierPermits=new WeakSet();
module.exports.consumeFitVerifier=permit=>verifierPermits.delete(permit);
const fitHash=v=>require('../packages/acquisition-mission/DailyOutboundPolicy').hash(v);
const fitId=(domain,step)=>fitHash([['claim','result','directory','replay','enrich','enrich_run'].includes(step)?'anchor_contact_v9':'anchor_contact_v6','10',domain,step]);
async function claimFit(pool,domain){
  const T=require('./anchorDirectoryGrant');
  if(!T.targets.includes(domain))deny('monid_scope');
  const p=await T.receipt(pool);
  if(!p || p.to!==process.env.RENDER_GIT_COMMIT)return;
  const index=T.domains.indexOf(domain);
  const id=fitHash([fitHash([T.key,'benchmark',index]),'anchor_search_result']);
  const cohort=require('./anchorThirtyReview');
  const current=async()=>{
    const {contactResearch}=await require('./anchorSearchEvidence').list(pool);
    if(!contactResearch.some(x=>x.id===id && x.domain===domain))deny('monid_fit_changed');
    const row=(await cohort.cohort(pool))[index];
    const origin=await require('./anchorReleaseTransfer').receipt(pool);
    if(!row||row.client_id!==10||resolveOfficialEnrichmentDomain(row)!==domain||
      cohort.fingerprint(row)!==origin.rows[index]||
      (await pool.query(`SELECT 1 FROM scout_research_candidates c JOIN scout_candidate_execution_receipts r
       ON r.tenant_id=c.tenant_id AND c.id=ANY(r.candidate_ids) WHERE c.tenant_id='10'
       AND c.reconciled_queue_id::text=$1 AND r.kind='enrichment' LIMIT 1`,[String(row.id)])).rowCount)deny('monid_fit_changed');
    return row;
  };
  // Claim before a per-record hold so one bad row cannot monopolize every tick.
  const base={domain,index,source:id,approval:fitHash(p)};
  await record('claim');
  let row;
  try {row=await current();}
  catch(err){
    await record('result',{status:err.code==='monid_fit_changed'?err.code:'contact_precheck_held'});
    return;
  }
  base.queueId=row.id;
  const pending=require('./scoutFacilityBuyerEvidenceCompletion').readPendingContactResolution(row.notes)?.email;
  const city=row.location.match(CITY)?.[1],company=row.company;
  const policy=require('./anchorContactPolicy');
  const employer=policy.employerFor(domain);
  if(!city||!company||company.length>120||/[\r\n]/.test(company)||isPersonalEmailProviderDomain(employer)||
    isHostedBuilderDomain(employer)){await record('result',{status:'monid_company'});return;}
  const expiresAt=new Date(Math.min(Date.parse(p.inventoryEnd),Date.parse(p.rampEnd))).toISOString();
  guard(expiresAt);

  async function record(step,data={}){
    const saved=await pool.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
      VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING`,
      [fitId(domain,step),'anchor_contact_'+step,{...base,...data}]);
    if(saved.rowCount!==1)deny('monid_duplicate_attempt');
  }
  const checkpoint=step=>({key:fitId(domain,step),save:runId=>record(step+'_run',{runId})});
  const check=async step=>{await current();await record(step);};
  const finish=data=>record('result',data);
  async function verify(contact){
    const {email}=contact;
    const {GovernedOutboundStore}=require('./governedOutboundStore');
    async function clear(){
      await current();
      const store=new GovernedOutboundStore(pool,'10');
      const item={candidateId:String(row.id),queueId:String(row.id),domain,website:row.website_url,
        company,location:row.location,email,companyId:''};
      if((await pool.query('SELECT 1 FROM prospects WHERE lower(email)=$1 LIMIT 1',[email])).rowCount ||
        await store.suppression(item) || await store.preContactSuppression(item,{unenrichedQueue:true}))
        deny('monid_suppression');
    }
    await clear();
    if(process.env.BOUNCER_ENABLED!=='true'||!process.env.BOUNCER_API_KEY?.trim()||
      getResearchBudgetScope())deny('monid_verification_unavailable');
    const spend=require('../utils/apiSpendControl');
    const start=Date.now();
    // Each reservation is permanent even on network failure or process restart.
    await record('bouncer',{recipient:fitHash(email)});
    const permit={};
    verifierPermits.add(permit);
    try {assertResearchProviderAllowed('bouncer','10',permit);}
    finally {verifierPermits.delete(permit);}
    const {raw,response}=await require('../utils/bouncerSpend').meteredBouncerEmailVerify({
      tenantId:'10',email,apiKey:process.env.BOUNCER_API_KEY,signal:AbortSignal.timeout(12000),
      spend:{...spend,db:pool,reserveApiCall:m=>spend.reserveApiCall(m,{db:pool,existingSchemaOnly:true})},
      fetchImpl:async(url,opts)=>{
        await clear();
        await record('bouncer_request',{recipient:fitHash(email)});
        return fetch(url,{...opts,redirect:'error'});
      }
    });
    const ok=response.ok && policy.deliverable(raw,email);
    const verifiedAt=new Date().toISOString();
    const proof={email,status:ok?'deliverable':'unknown',verifiedAt};
    await pool.query(`INSERT INTO verifier_call_log(vendor,email,status,response_payload,duration_ms)
      VALUES('bouncer',$1,$2,$3,$4)`,[email,ok?'valid':'unknown',proof,Date.now()-start]);
    if(!ok)return finish({...contact,status:'verification_held'});
    await clear();
    await finish({...contact,verifiedAt,provider:'bouncer',status:'verified_pending_admission'});
  }
  return {company,city,domain,employer,expiresAt,check,finish,verify,assess:value=>{base.assessment=value;},checkpoint,vertical:row.vertical,pending:pending?.trim().toLowerCase()};
}
async function runFit(pool){
  const T=require('./anchorDirectoryGrant');
  const p=await T.receipt(pool);
  if(!p||p.to!==process.env.RENDER_GIT_COMMIT)return;
  const {rows}=await pool.query("SELECT id FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type='anchor_contact_claim'");
  const seen=new Set(rows.map(x=>x.id));
  if(T.targets.every(d=>seen.has(fitId(d,'claim'))))return;
  if((await pool.query(`SELECT 1 FROM agent_log WHERE client_id=10 AND agent_name='scout_monid'
    AND action='reserve_free_run' AND payload->>'tool'='/free/people/enrich' AND ran_at>=now()-interval '24 hours' GROUP BY payload->>'tool'
    HAVING count(*)>=30 OR count(*) FILTER(WHERE ran_at>=now()-interval '1 minute')>=3`)).rowCount)return;
  const {contactResearch}=await require('./anchorSearchEvidence').list(pool);
  const next=contactResearch.find(x=>T.targets.includes(x.domain)&&!seen.has(fitId(x.domain,'claim')));
  if(next)await researchFit(pool,next.domain);
}
module.exports.runFit=runFit;


// Continuous Scout uses the same private free transport and verifier permit.
// The exact persisted qualification/contact and standing grant are loaded
// again here; an HTTP caller cannot substitute an email or a provider budget.
async function continuousBinding(pool,expected,candidate,step){
  const G=require('./anchorContinuousGrant'),g=await G.current(pool);
  if(g.id!==expected||!/^[a-f0-9]{64}$/.test(candidate))deny('continuous_grant_changed');
  const {rows}=await pool.query(`SELECT id,payload,event_type FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type=ANY($1::text[]) AND payload->>'candidate'=$2 ORDER BY created_at DESC,id DESC`,
    [['anchor_continuous_research_result','anchor_continuous_contact_result'],candidate]);
  const found=rows.find(r=>r.event_type==='anchor_continuous_research_result'),r=found?.payload;
  const k=rows.find(r=>r.event_type==='anchor_continuous_contact_result')?.payload;
  if(!r||r.business!=='qualified'||r.candidate!==candidate||
     !r.row||r.row.client_id!==10||!r.pages?.length||
     !r.pages.every(p=>Date.parse(p.capturedAt)<=g.now&&g.now-Date.parse(p.capturedAt)<30*86400000)||
     (step==='verify'&&(!k?.email||!k.person||k.researchId!==found.id||!require('./anchorContinuousResearch').boundContact(r,k))))deny('continuous_contact_scope');
  const row=r.row,domain=row.domain,company=row.company,city=require('./anchorContinuousResearch').cityOf(row.location);
  if(!city||!domain||resolveOfficialEnrichmentDomain(row)!==domain)deny('continuous_contact_scope');
  return {G,g,r,k,row,domain,company,city,employer:require('./anchorContactPolicy').employerFor(domain),researchId:found.id};
}
async function continuousCheckpoint(pool,b,candidate,step,options={}){
  const attempt=options.attempt||b.researchId;
  if(!/^[a-f0-9]{64}$/.test(attempt))deny('continuous_contact_attempt');
  // Initial task IDs remain compatible with pre-recovery immutable reservations.
  const task=fitHash(attempt===b.researchId?[candidate,b.researchId,step]:[candidate,b.researchId,step,attempt]);
  const runKey=fitHash([task,'run']);
  const checkpoint={key:task,save:async runId=>{
    const saved=await pool.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES($1,'10','anchor_continuous_monid_run',$2) ON CONFLICT DO NOTHING",
      [runKey,{candidate,runId,researchId:b.researchId,grant:b.g.id,step,attempt,...(step==='search'?{queryVersion:2}:{})}]);
    if(saved.rowCount!==1)deny('continuous_monid_run_conflict');
  }};
  if(options.resume){
    const found=(await pool.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type='anchor_continuous_monid_run'",[runKey])).rows[0]?.payload;
    if(!found||found.candidate!==candidate||found.researchId!==b.researchId||
       (found.step&&found.step!==step)||(found.attempt&&found.attempt!==attempt)||
       !/^[a-zA-Z0-9_-]{1,100}$/.test(found.runId||''))deny('monid_resume_mismatch');
    checkpoint.resume=found.runId;checkpoint.queryVersion=found.queryVersion;
  }
  return {task,checkpoint};
}
async function continuousEnrich(pool,expected,candidate,options){
  const b=await continuousBinding(pool,expected,candidate,'enrich');
  const p=b.r.contact;
  if(!p?.person||!p.title||p.email)deny('continuous_enrich_scope');
  const person={name:p.person,title:p.title};
  if(!contactOk(person)||!b.r.pages.some(s=>s.sourceUrl===p.evidence?.sourceUrl&&s.digest===p.evidence?.sourceDigest))deny('continuous_role_scope');
  const [firstName,lastName]=person.name.split(' ');
  const {task,checkpoint}=await continuousCheckpoint(pool,b,candidate,'enrich',options);
  const before=async()=>{
    await continuousBinding(pool,expected,candidate,'enrich');
    if(!await require('./anchorContinuousWorker').clear(pool,b.row))deny('continuous_suppression');
    if(!checkpoint.resume)await b.G.reserve(pool,expected,'monid_enrich',task);
  };
  const out=await lookup(ENRICH,{firstName,lastName,companyDomain:b.employer},b.g.expiresAt,pool,before,checkpoint);
  return {email:require('./anchorContactPolicy').address(b,person,out.output),runId:out.id};
}
// Short, sector-specific descriptions reduce search timeouts and preserve
// exact official company/location corroboration after candidate discovery.
function continuousSearchDescription(b){
  const titles={restaurant:'general manager',school:'facilities manager',campus:'facilities manager',
    daycare:'center director',childcare:'center director',early_learning:'center director',
    dental:'practice manager',medical:'practice manager',law_firm:'office manager',
    cpa:'office manager',property_manager:'property manager',str_manager:'property manager',
    dealership:'general manager',warehouse:'facilities manager',manufacturer:'facilities manager'};
  const title=titles[b.row.vertical]||'office manager';
  return title+' at '+b.company+' in '+b.city+', NH';
}
async function continuousSearch(pool,expected,candidate,options){
  const b=await continuousBinding(pool,expected,candidate,'search');
  if(b.r.contact?.person)deny('continuous_search_scope');
  const {task,checkpoint}=await continuousCheckpoint(pool,b,candidate,'search',options);
  // Resume the original exact input for known historical checkpoints; never
  // resubmit it. New independent candidates receive the shorter query.
  const oldDescription='Current facilities manager, purchasing manager, office manager or operations director at '+b.company+' ('+b.domain+') in '+b.city+', NH';
  const description=options?.resume&&checkpoint.queryVersion!==2?oldDescription:continuousSearchDescription(b);
  const out=await lookup(SEARCH,{description,limit:2},
    b.g.expiresAt,pool,async()=>{await continuousBinding(pool,expected,candidate,'search');if(!await require('./anchorContinuousWorker').clear(pool,b.row))deny('continuous_suppression');if(!checkpoint.resume)await b.G.reserve(pool,expected,'monid_search',task);},
    checkpoint);
  if(!Array.isArray(out.output?.people)||out.output.people.length>2)deny('continuous_search_response');
  const result=require('./anchorBuyerRole').evaluate(b,out.output.people);
  // Provider-only suggestions are queued for independent official role review.
  // They do not become an admitted contact.
  return {suggestion:result.person,conflict:result.conflict,runId:out.id,noMatch:out.noMatch===true};
}
async function continuousVerify(pool,expected,candidate){
  const b=await continuousBinding(pool,expected,candidate,'verify'),email=b.k.email;
  const policy=require('./anchorContactPolicy');
  const official=b.r.contact;
  if(official?.person!==b.k.person||official.title!==b.k.title||
    !policy.address(b,{name:b.k.person,title:b.k.title},{email,verified:false})||
    invalidOutreachEmailReason(email)||isPersonalEmailProviderDomain(b.employer)||isHostedBuilderDomain(b.employer))
    deny('continuous_verify_scope');
  const clear=async()=>{
    await continuousBinding(pool,expected,candidate,'verify');
    if(!await require('./anchorContinuousWorker').clear(pool,b.row,email))deny('continuous_suppression');
  };
  await clear();
  if(process.env.BOUNCER_ENABLED!=='true'||!process.env.BOUNCER_API_KEY?.trim()||getResearchBudgetScope())deny('continuous_verifier_unavailable');
  const task=fitHash([candidate,b.researchId,email,'verify']);
  const reservation=await b.G.reserve(pool,expected,'bouncer',task);
  const permit={};verifierPermits.add(permit);
  try{assertResearchProviderAllowed('bouncer','10',permit);}finally{verifierPermits.delete(permit);}
  const spend=require('../utils/apiSpendControl'),start=Date.now();
  const {raw,response}=await require('../utils/bouncerSpend').meteredBouncerEmailVerify({
    tenantId:'10',email,apiKey:process.env.BOUNCER_API_KEY,signal:AbortSignal.timeout(12000),
    spend:{...spend,db:pool,reserveApiCall:m=>spend.reserveApiCall(m,{db:pool,existingSchemaOnly:true})},
    fetchImpl:async(url,opts)=>{await clear();return fetch(url,{...opts,redirect:'error'});}
  });
  const verifiedAt=new Date().toISOString(),ok=response.ok&&policy.deliverable(raw,email);
  await pool.query("INSERT INTO verifier_call_log(vendor,email,status,response_payload,duration_ms) VALUES('bouncer',$1,$2,$3,$4)",
    [email,ok?'valid':'unknown',{email,status:ok?'deliverable':'unknown',verifiedAt},Date.now()-start]);
  await clear();
  return {email,verifiedAt,provider:'bouncer',reservation,status:ok?'verified':'held',reason:ok?null:'verification_held'};
}
module.exports.continuousEnrich=continuousEnrich;
module.exports.continuousSearch=continuousSearch;
module.exports.continuousVerify=continuousVerify;

module.exports.continuousSearchDescription=continuousSearchDescription;
