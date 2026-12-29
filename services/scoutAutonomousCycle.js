'use strict';

const {hostKey,historicalHosts}=require('./scoutHostIdentity');

const { AsyncLocalStorage } = require('node:async_hooks');
const { randomUUID } = require('node:crypto');
const { hash, transaction } = require('./scoutBoundedAcquisitionBudget');
const { resolveOfficialEnrichmentDomain } = require('../utils/canonicalEmailEligibility');
const { reserveApiCall } = require('../utils/apiSpendControl');
const { candidateKey } = require('./scoutCandidateTickets');
const intakeIdentity = require('./scoutIntakeIdentity');
const protection = require('./scoutDiscoveryProtection');
const { currentAuthority, authorize, lock, prices, searchTerm, handledSearches,
  requireSharedRequestLimits } = require('./scoutAutonomousAuthority');
const W = require('./scoutQueueWindow');
const ledger = require('./scoutRecoveryLedger');
const P = require('./scoutQueueRecoveryPolicy');
const intake = require('./scoutQueueIntake');
const admission = require('./scoutQueueAdmission');
const decisions = require('./acquisitionCandidateDecision');
const review = require('./scoutQueueReview');
const { withPlacesContext } = require('../utils/placesCostAttribution');
const { assertResearchProviderAllowed, withResearchProviderScope } = require('../utils/anchorResearchProviderPause');

const budgetScope = ledger.autonomousBudgetScope;
const types = {google_places:'search_text',...W.operations};
const writer = new AsyncLocalStorage();
const prefix = 'scout_autonomous_';
const pageSize = 20;
const perDayCandidates = 5;
const need = (ok,reason) => P.requireGate(ok,'autonomous_'+reason);

function locked(pool,fn) {
  return transaction(pool,async db=>{await lock(db); return fn(db)});
}

async function event(db,claim,type,data={}) {
  const id = hash([prefix,type,claim.authority,claim.day,
    ['candidate','candidate_rejected','identity_hold'].includes(type) ? data.identity.place : null]);
  const result = await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
    VALUES($1,'10',$2,$3,$4)`,[id,claim.programId,prefix+type,{...claim,...data}]);
  need(result.rowCount===1,'receipt');
}

async function events(db,claim,type) {
  return (await db.query(`SELECT id,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND program_id=$1 AND event_type=$2 AND payload->>'fence'=$3`,
  [claim.programId,prefix+type,claim.fence])).rows;
}

async function unfinished(db,claim) {
  return (await events(db,claim,'claim')).length===1 && !(await events(db,claim,'outcome')).length;
}

async function authority(pool) {
  const id = currentAuthority();
  // First use can load the entire control loop. Do that before holding the
  // shared scheduler lock so a cold worker cannot time out another worker.
  require('./emmettExactCanary');
  require('./maxOutboundControlLoop');
  return locked(pool,async db=>{
    const ctx=await authorize(db,id);
    return {id,programId:ctx.program.id,missionId:ctx.source.id,
      release:ctx.reviewed.release,approvalRef:ctx.reviewed.approvalRef};
  });
}

async function claimDay(pool,a) {
  return locked(pool,async db=>{
    const ctx=await authorize(db,a.id);
    const today=await db.query(`SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10'
      AND event_type IN ('scout_autonomous_claim','scout_queue_claim','scout_queue_observation')
      AND payload->>'day'=$1 LIMIT 1`,[ctx.date]);
    if(today.rowCount) return null;
    const unsettled=await db.query(`SELECT 1 FROM acquisition_outbound_events c WHERE c.tenant_id='10'
      AND c.event_type='scout_autonomous_claim' AND NOT EXISTS (
        SELECT 1 FROM acquisition_outbound_events o WHERE o.tenant_id=c.tenant_id AND o.program_id=c.program_id
        AND o.event_type='scout_autonomous_outcome' AND o.payload->>'fence'=c.payload->>'fence'
        AND o.payload->>'halted'='false') LIMIT 1`);
    need(!unsettled.rowCount,'prior_hold');
    await requireSharedRequestLimits(db);
    need(process.env.GOOGLE_PLACES_KEY?.trim() && process.env.HUNTER_API_KEY?.trim() &&
      process.env.BOUNCER_API_KEY?.trim() && process.env.BOUNCER_ENABLED==='true','provider_unavailable');
    const claim={authority:a.id,programId:a.programId,missionId:a.missionId,release:a.release,
      day:ctx.date,fence:randomUUID()};
    await event(db,claim,'claim');
    return claim;
  });
}

async function fence(db,a,claim,context) {
  const ctx=context || await authorize(db,a.id);
  const {queueId,admissionId,...base}=claim;
  const [saved]=await events(db,base,'claim');
  need(saved && hash(saved.payload)===hash(base) && ctx.date===claim.day &&
    currentAuthority()===claim.authority && ctx.program.id===claim.programId &&
    !(await events(db,base,'outcome')).length,'fence');
  const admitted=await events(db,base,'admission');
  need(queueId ? admitted.length===1 && admitted[0].id===admissionId &&
    admitted[0].payload.queueId===queueId : admitted.length===0,'admission');
  return ctx;
}

async function storedAdmission(db,ctx,claim,promotionId=null) {
  // Membership and saved pages can change while an external operation is
  // in flight. Recheck under the writers' lock before contact reservations,
  // canonical promotion and the final transaction confirmation.
  await protection.lock(db);
  const [receipt]=await events(db,claim,'admission');
  const [row]=(await db.query('SELECT * FROM scout_unenriched WHERE client_id=10 AND id=$1 FOR UPDATE',[claim.queueId])).rows;
  const binding = receipt.payload;
  need(row && row.source==='max_buffer_replenishment' &&
    row.notes?.startsWith(require('../utils/scoutEnrichmentEligibility').POLICY_INTAKE_PREFIX) &&
    (promotionId || hash(row)===binding.queueHash),'candidate_changed');
  const {place,candidateKey:key}=binding.identity;
  const history=await protection.history(db);
  need(place && !history.hold(row,place,key,row.id),'discovery_identity');
  const {rows:decisionsRows}=await db.query(`SELECT * FROM acquisition_candidate_decisions WHERE tenant_id='10'
    AND candidate_id=$1`,[row.id]);
  const decision=decisionsRows.find(x=>x.id===binding.decisionId);
  need(decision && decisionsRows.length===(promotionId ? 2 : 1) &&
    (!promotionId || decisionsRows.some(x=>x.id===promotionId && x.disposition==='pursue')) &&
    decision.disposition==='pursue' && decision.mission_id===ctx.source.id && decision.program_id===ctx.program.id &&
    !decision.prospect_id && decision.record_hash===decisions.recordHash(decision.record) &&
    hash(decision.record.policyVersions?.scoutAutonomousAdmission)===hash({
      authority:claim.authority,fence:claim.fence,queueHash:binding.queueHash,evidenceHash:binding.evidenceHash,
    }),'admission_changed');
  const ids=decision.record.evidence.map(x=>x.id);
  const {rows:records}=await db.query(`SELECT id,body,metadata FROM knowledge_evidence WHERE tenant_id='10'
    AND id=ANY($1::text[]) ORDER BY id`,[ids]);
  need(records.length===ids.length && hash(records)===binding.evidenceHash &&
    records.every(r=>r.metadata?.businessBinding===admission.businessBinding(row)),'source_changed');
  const evidence=records.map(({id,body})=>({id,...body}));
  admission.substantiveEvidence(evidence,row);
  // Page and ticket writers serialize on the discovery lock. Reviews
  // can commit independently while policy checks or inventory queries run.
  const checkReviews=async(final=false)=>{
    if(final) await require('./scoutReviewOrdering').lockPromotion(db,10,row,[place,key,row.id]);
    const reviews=await require('./scoutHistoricalEligibility').loadOperatorReviews(db);
    need(!reviews.matches(row,[place,key,row.id]),'discovery_identity');
  };
  return {row,evidence,admittedAt:decision.decided_at,checkReviews};
}

async function refresh(db,a,claim,contact) {
  const ctx=await fence(db,a,claim);
  if(!claim.queueId) return {ctx};
  const {row,evidence,admittedAt,checkReviews}=await storedAdmission(db,ctx,claim);
  const checked=await P.evaluate(db,ctx,row,evidence,contact);
  return {ctx,row,...checked,admissionId:claim.admissionId,admittedAt,checkReviews};
}

async function confirm(db,a,claim,row,admissionId,decisionId) {
  const ctx=await fence(db,a,claim);
  const saved=await storedAdmission(db,ctx,claim,decisionId);
  need(saved.row.id===row.id && claim.admissionId===admissionId,'admission_changed');
}

async function reserve(db,a,claim,contact,meta,provider) {
  const {ctx,checkReviews}=await refresh(db,a,claim,contact);
  need(Object.hasOwn(types,provider) && provider===meta.provider && String(meta.tenantId)==='10' &&
    meta.operation===types[provider] && (provider==='google_places' ? !claim.queueId :
      !!claim.queueId && (provider==='hunter' ? !contact : !!contact?.email)),'provider');
  assertResearchProviderAllowed(provider,'10');
  const usage=await ledger.readLedger(db,{provider,day:claim.day,authority:a.id});
  need(!usage.blocked,'accounting_uncertain');
  const cost=prices[provider], limits=ctx.reviewed.limits;
  const expected=cost+(provider==='hunter' ? prices.bouncer : 0);
  need(provider!=='hunter' || (usage.bouncer<ledger.contactCeiling('bouncer',ctx.reviewed) && usage.verification_granted<limits.bouncer &&
    usage.verification_today===0),'budget_exhausted');
  need(!usage.today && usage.granted<limits[provider] &&
    (provider==='google_places' || usage[provider]<ledger.contactCeiling(provider,ctx.reviewed)) &&
    Number(usage.spent)+expected<=limits.maxMicros && Number(usage.daily)+expected<=limits.dailyMicros &&
    Number(usage.cumulative)+expected<=ledger.maximumCumulativeMicros,'budget_exhausted');
  const identity={budgetScope,cycleId:claim.fence,day:claim.day,authority:a.id,slot:claim.queueId||null,
    targetingHash:ctx.reviewed.targetingHash,priceReference:ctx.reviewed.prices[provider].reference,
    ...(provider!=='google_places' && usage[provider]>=ledger.baseRequests ? {
      successorBudgetRef:ctx.reviewed.successorBudget.approvalRef,
    } : {})};
  if(provider!=='google_places') await checkReviews();
  const id=await reserveApiCall({...meta,missionId:a.missionId,usage:identity,estimatedUsd:cost/1000000,
    requireRequestLimits:true,pricingBasis:'verified_request_upper_bound'},{client:db,existingSchemaOnly:true});
  await fence(db,a,claim,ctx);
  return {id,usage:identity};
}

function listing(raw,sector) {
  if (raw?.businessStatus !== 'OPERATIONAL') return null;
  const {id,formattedAddress:address,websiteUri:website}=raw;
  const companyName=raw.displayName?.text;
  if (![id,address,website,companyName].every(x=>typeof x==='string' && x.trim()===x && x.length>0 && x.length<=500))
    return null;
  const domain=resolveOfficialEnrichmentDomain({website});
  if (!domain || require('../utils/anchorFacilityResearch').validateFacilityGeography({address},[sector.city]).status!=='eligible')
    return null;
  let official;
  try {official=require('./scoutCommercialEvidenceCollection').validatedUrl(website,domain)}
  catch {return null}
  if (official.search) return null;
  const name=intakeIdentity.name(companyName,address);
  const location=intakeIdentity.address(address);
  if (!name || !location) return null;
  const identity={candidateKey:candidateKey({placeId:id}),place:hash(id),domain:hash(hostKey(domain)),name:hash(name),premises:hash(location),
    business:protection.premisesKey({name:companyName,domain,address})};
  return {identity,companyName,address,website:official.href,domain,businessStatus:raw.businessStatus};
}

async function discover(pool,a,sector,buy) {
  const result=await buy('google_places',() => withResearchProviderScope('10',() =>
    withPlacesContext({tenantId:'10',missionId:a.missionId,caller:'Scout autonomous',feature:'Discovery',triggerMode:'scheduler'},
      () => require('../utils/placesApi').v1SearchText({
        apiKey:process.env.GOOGLE_PLACES_KEY,timeout:8000,
        fieldMask:'places.id,places.displayName,places.formattedAddress,places.websiteUri,places.businessStatus,nextPageToken',
        body:{textQuery:searchTerm(sector),regionCode:'US',pageSize},
      },{db:pool,existingSchemaOnly:true,strictAttribution:true,noRedirect:true})),'google_places'));
  const places=result?.data?.places;
  need(result?.ok && result.data && typeof result.data==='object' && !result.data.error &&
    !Array.isArray(result.data) && (places===undefined || Array.isArray(places) && places.length<=pageSize) &&
    (result.data.nextPageToken===undefined || typeof result.data.nextPageToken==='string' && result.data.nextPageToken.length>0),'provider_response');
  return {candidates:(places || []).map(hit=>listing(hit,sector)).filter(Boolean),truncated:!!result.data.nextPageToken};
}

async function nextWork(db,ctx,claim) {
  await protection.lock(db);
  const {rows:pages}=await db.query(`SELECT payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND program_id=$1 AND event_type='scout_autonomous_page'
    AND payload->>'authority'=$2 ORDER BY created_at,id`,[claim.programId,claim.authority]);
  const places=[...new Set(pages.flatMap(({payload})=>payload.candidates.map(c=>c.identity.place)))];
  const {rows:seen}=await db.query(`SELECT event_type,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type IN ('scout_autonomous_candidate','scout_autonomous_identity_hold',
      'scout_autonomous_candidate_rejected') AND payload#>>'{identity,place}'=ANY($1::text[])`,[places]);
  const prior=new Set(seen.map(r=>r.payload.identity.place));
  let unresolved=seen.some(({payload})=>payload.history?.blockedBy?.some(reason=>
    /uncertain|ambiguous|unresolved|missing_canonical|conflicting_discovery|work_unlinked/.test(reason)));
  let history;
  for(const {payload} of pages) for(const candidate of payload.candidates) {
    const {identity}=candidate;
    if(prior.has(identity.place)) continue;
    history ||= await protection.history(db);
    // Cross-ID disputes get their own receipts here. Same-ID differences
    // go through the locked intake check below, after prior work and before
    // reservation, preserving a more specific attempted-work exclusion.
    const hold=history.aliasHold(candidate,identity.place);
    if(!hold) return {candidate,sector:payload.sector};
    // Separate receipts preserve each conflicting provider identity. These
    // are exclusions, never attempts or completed qualification work.
    await event(db,claim,'identity_hold',{identity,reason:hold,history:{blockedBy:[hold]}});
    prior.add(identity.place);
    if(hold.startsWith('unresolved_')) unresolved=true;
  }
  const unsearched=ctx.reviewed.sectors.filter(s=>!pages.some(x=>hash(x.payload.sector)===hash(s)));
  const handled=unsearched.length ? await handledSearches(db,unsearched) : [];
  const sector=unsearched.find(s=>!handled.includes(s));
  if(sector) return {sector};
  const budgetHold=await db.query(`SELECT 1 FROM acquisition_outbound_events
    WHERE tenant_id='10' AND program_id=$1 AND event_type='scout_autonomous_outcome'
    AND payload->>'authority'=$2 AND payload->>'reason'='budget_exhausted' LIMIT 1`,[claim.programId,claim.authority]);
  return {reason:unresolved || handled.length || budgetHold.rowCount || pages.some(x=>x.payload.truncated) ?
    'scope_incomplete' : 'scope_exhausted'};
}

const candidateErrors=new Set(['intake_identity','intake_history','ownership','premises','qualification',
  'contact','quarantine','preliminary','admission','evidence_authority','insufficient_verified',
  'source_domain','source_unavailable','source_changed','provenance','statement','snapshot','captures']
  .map(x=>'scout_queue_'+x).concat(['destination_not_official_public_https','destination_not_public','url_invalid','ENOTFOUND']));
function contactRejected(err) {
  return ['scout_queue_contact','scout_queue_duplicate_contact'].includes(err?.code);
}
function budgetRejected(err) {
  return err?.code==='scout_queue_autonomous_budget_exhausted';
}

// The discovery lock is held only for a fresh preflight, never across
// website I/O. A new conflicting observation cannot justify another read.
async function sourcePreflight(db,a,claim,candidate,queueId) {
  const ctx=await fence(db,a,claim);
  await protection.lock(db);
  const {place,candidateKey:key}=candidate.identity;
  const hold=(await protection.history(db)).hold(candidate,place,key,queueId);
  if(hold) {
    const error=require('./scoutBoundedAcquisitionBudget').error('scout_queue_intake_history');
    error.history={blockedBy:[hold]};
    throw error;
  }
  return ctx;
}

async function capture(candidate,scope,beforeRead,previousAuthority) {
  const web=require('./scoutCommercialEvidenceCollection');
  const url=web.validatedUrl(candidate.website,candidate.domain);
  need(!url.search,'candidate_url');
  const urls=[url.href];
  const originals=[];
  for(const href of urls){
    const {now}=await beforeRead();
    const source=new URL(href);
    const response=await require('./scoutSourceFailure').read(web,source,{timeoutMs:8000,responseBytes:256*1024});
    originals.push({sourceUrl:href,html:response.body,capturedAt:now.toISOString()});
    // Follow only links actually observed on an official page, with the same
    // URL safety checks and a four-capture ceiling. No guessed locations,
    // directory evidence, redirects or paid location-detail requests.
    try {
      intake.prepareDiscoveredPacket({candidate,originals,previousAuthority,scope,now});
      break;
    } catch(error) {
      if(!['scout_queue_intake_identity','scout_queue_insufficient_verified'].includes(error.code)) throw error;
    }
    if(urls.length<4) {
      const {parseDocument,DomUtils}=require('htmlparser2');
      const links=DomUtils.findAll(n=>n.name==='a' && n.attribs?.href,parseDocument(response.body).children);
      for(const link of links) {
        let target;
        try {target=web.validatedUrl(new URL(link.attribs.href,source).href,candidate.domain)} catch {continue}
        const city=intakeIdentity.city(candidate.address);
        const locationPath=/(?:locations?|contact|facilit(?:y|ies))/i.test(target.pathname) ||
          (city && intakeIdentity.words(target.pathname).includes(city));
        if(target.search || urls.includes(target.href) || !locationPath) continue;
        urls.push(target.href);
        if(urls.length===4) break;
      }
      const root=new URL('/',url).href;
      if(urls.length<4 && !urls.includes(root)) urls.push(root);
    }
  }
  return originals;
}

function assertIntakeScope(db,ctx,company,verified) {
  const s=writer.getStore();
  need(s?.active && s.db===db && s.ctx===ctx && s.company===company && s.verified===verified &&
    currentAuthority()===s.id,'writer');
}

async function admit(db,a,claim,packet,verified,candidate) {
  const ctx=await fence(db,a,claim);
  const company={...packet.company,website:'https://'+packet.company.domain+'/'};
  for(const key of ['10:domain:'+hostKey(company.domain),'10:name:'+company.name.toLowerCase()].sort())
    await db.query('SELECT pg_advisory_xact_lock(261023,hashtext($1))',[key]);
  const existing=await intake.checkHistory(db,ctx,company,null,
    {stage:'first_party_qualification',fence:claim.fence,identity:candidate.identity});
  const s={active:true,db,ctx,company,verified,id:a.id};
  let written;
  try {
    if(existing.queueId) {
      // Preserve the canonical queue identity and all attempt columns. Fresh
      // evidence may advance only this untouched qualification stage.
      const old=existing.priorQueue.notes;
      if(old) verified.notes+=' | '+old;
      const result=await db.query(`UPDATE scout_unenriched SET notes=$2
        WHERE client_id=10 AND id=$1 AND enrichment_attempts=0 AND last_attempt_at IS NULL
        AND notes IS NOT DISTINCT FROM $3 AND vertical=$4 RETURNING id`,
      [existing.queueId,verified.notes,old,company.vertical]);
      verified.queueId=existing.queueId;
      written={inserted:result.rowCount};
    } else {
      written=await writer.run(s,()=>require('./maxOutboundControlLoop').intakePolicyCandidate(db,ctx,company,verified));
    }
  } finally {s.active=false}
  need(written.inserted===1 && verified.queueId,'queue_write');
  const row=await ctx.store.one('SELECT * FROM scout_unenriched WHERE client_id=10 AND id=$1',[verified.queueId]);
  need(row?.notes===verified.notes && row.domain===company.domain && row.vertical===company.vertical,'queue_write');
  const queueHash=hash(row);
  const spec={tenantId:'10',candidateId:row.id,key:P.subjectKey(row.id),queueHash,classification:row.vertical,
    verifiedAt:ctx.now.toISOString(),pages:verified.sources};
  review.validateSpec(row,spec,ctx.now);
  const {records,evidence}=admission.materialize(row,spec,verified.captures);
  records.sort((a,b)=>a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
  const evidenceHash=hash(records);
  for(const r of records) await db.query(`INSERT INTO knowledge_evidence(tenant_id,id,body,metadata,created_at,updated_at)
    VALUES('10',$1,$2,$3,clock_timestamp(),clock_timestamp())`,[r.id,r.body,r.metadata]);
  const {evaluation}=await P.evaluate(db,ctx,row,evidence);
  const binding={authority:a.id,fence:claim.fence,queueHash,evidenceHash};
  const decision=await decisions.persistDecision(db,{...evaluation.record,tenantId:'10',candidateId:row.id,
    missionId:a.missionId,programId:a.programId,disposition:evaluation.disposition,
    policyVersions:{scoutAutonomousAdmission:binding}});
  need(decision.persisted,'decision');
  await require('./scoutUnfinishedIntake').complete(db,existing,claim,row.id,decision.id);
  await event(db,claim,'admission',{queueId:row.id,decisionId:decision.id,queueHash,evidenceHash,
    identity:candidate.identity,unfinishedStage:existing.trace,reusedQueue:!!existing.queueId,priorQueue:existing.priorQueue});
  const [receipt]=await events(db,claim,'admission');
  return {...claim,queueId:row.id,admissionId:receipt.id};
}

async function select(pool,a,claim,buy) {
  let searched=false;
  for(let processed=0;processed<perDayCandidates;){
    const {ctx,work}=await locked(pool,async db=>{
      const ctx=await fence(db,a,claim);
      const work=await nextWork(db,ctx,claim);
      if(work.candidate) {
        const {identity,companyName,domain,address,website}=work.candidate;
        // A new provider ID may still point at an already owned facility.
        // Record the exclusion against its own ID and leave its work untouched.
        const owned=await db.query(`SELECT 1 FROM acquisition_outbound_events a
          JOIN acquisition_outbound_events h ON h.tenant_id=a.tenant_id
            AND h.payload->>'fence'=a.payload->>'fence' AND h.event_type='scout_autonomous_handoff'
          WHERE a.tenant_id='10' AND a.event_type='scout_autonomous_admission'
            AND a.payload#>>'{identity,domain}'=ANY($1::text[]) AND a.payload#>>'{identity,premises}'=ANY($2::text[]) LIMIT 1`,
        // Older discovery receipts hashed the street spelling verbatim.
        [[identity.domain,...historicalHosts(domain).map(d=>hash(d))],[identity.premises,...intakeIdentity.historicalPremises(address).map(site=>hash(site)),
          hash(address.toLowerCase().replace(/[^a-z0-9]+/g,' ').trim())]]);
        if(owned.rowCount) {
          await event(db,claim,'identity_hold',{identity,reason:'prior_handoff_same_domain_and_premises'});
          work.held=true;
        } else {
          // Check and reserve in the same fenced transaction. A competing
          // ticket claim must see this receipt or win before this check.
          try {
            const reference=await intake.checkHistory(db,ctx,{name:intakeIdentity.displayName(companyName,address),
              domain,location:address,website},null,
              {stage:'first_party_qualification',fence:claim.fence,identity});
            work.queueId=reference.queueId;
          } catch(error) {
            if(!error.history || !candidateErrors.has(error.code)) throw error;
            await event(db,claim,'candidate_rejected',{identity,reason:error.code,
              stage:'eligibility',attempted:false,history:error.history});
            work.held=true;
          }
          if(!work.held) await event(db,claim,'candidate',{identity});
        }
      }
      return {ctx,work};
    });
    if(work.reason) return work;
    if(!work.candidate){
      if(searched) return {reason:'discovery_zero_yield'};
      const page=await discover(pool,a,work.sector,buy);
      await locked(pool,async db=>{
        await fence(db,a,claim);
        await protection.lock(db);
        await event(db,claim,'page',{sector:work.sector,...page});
      });
      searched=true;
      continue;
    }
    if(work.held) continue;
    processed++;
    const {candidate,sector}=work;
    try{
      const scope={...ctx.scope,cities:[sector.city]};
      const beforeRead=()=>locked(pool,db=>sourcePreflight(db,a,claim,candidate,work.queueId));
      const originals=await capture(candidate,scope,beforeRead,a.id);
      const packet=intake.prepareDiscoveredPacket({candidate,originals,previousAuthority:a.id,scope,now:new Date(originals.at(-1).capturedAt)});
      P.requireGate(packet.company.vertical===sector.vertical,'premises');
      // Fresh network replay must match the complete original before admission.
      const verified=await intake.replay(packet,true,beforeRead);
      return await locked(pool,db=>admit(db,a,claim,packet,verified,candidate));
    }catch(err){
      if(!candidateErrors.has(err.code) && !err.sourceFailure && err.code!=='scout_queue_autonomous_candidate_url') throw err;
      await locked(pool,async db=>{
        await fence(db,a,claim);
        await event(db,claim,'candidate_rejected',{identity:candidate.identity,reason:err.code || 'source_failure',
          ...(err.history ? {history:err.history} : {}),...(err.sourceFailure ? {failure:err.sourceFailure} : {})});
      });
    }
  }
  return {reason:'candidate_scan_limit'};
}

module.exports={authority,currentAuthority,claimDay,event,unfinished,fence,refresh,confirm,reserve,select,
  assertIntakeScope,contactRejected,budgetRejected};
