'use strict';

// Tenant 10 only. Read a fresh, request-local projection for both the
// scheduler and ticket store. Only IDs and reasons escape into receipts.
const I=require('./scoutIntakeIdentity');
const {companyOf,profile,businessIndex}=require('./scoutBusinessIdentity');
const {parse,compareSites}=require('./scoutPremises');
const {ownershipNameKey:nameKey}=require('./governedOutboundStore');
const {hostKey:host,historicalHosts}=require('./scoutHostIdentity');
const {candidateKey}=require('./scoutCandidateTickets');
const {hash}=require('./scoutBoundedAcquisitionBudget');
const {parseCompletionState}=require('./scoutFacilityBuyerEvidenceCompletion');
const {parseNotesPayload}=require('../utils/scoutUnenrichedQueueHygiene');
const {POLICY_INTAKE_PREFIX}=require('../utils/scoutEnrichmentEligibility');

function queueHold(row,identity) {
  const notes=row.notes || '';
  const research=parseCompletionState(notes);
  if(research.autonomousExhausted) return 'queue_research_exhausted';
  if(research.attempts || research.lastResearchAt || research.pathsAttempted.length || research.crawlComplete)
    return 'queue_research_attempted';
  // A broken or repeated marker cannot turn an existing decision into a
  // pristine record. Only untouched discovery provenance can be carried on.
  if(/operator[ _-]?(?:hold|review)|manual[ _-]?review/i.test(notes)) return 'queue_operator_review';
  if(/business_evidence|buyer_evidence_completion/i.test(notes)) return 'queue_evidence_reconciliation_required';
  if(/terminal|decision|pending_contact|suppressed|quarantine/i.test(notes)) return 'queue_prior_disposition';
  const [intro,...markers]=notes.split('|').map(x=>x.trim());
  if(intro && !/^(?:Discovered by Max-directed Scout inventory replenishment; no contact performed\.|Discovered; unfinished qualification|Unfinished discovery|Discovery)$/i.test(intro))
    return 'queue_notes_unrecognized';
  if(markers.length) {
    const provenance=parseNotesPayload(notes,'discovery');
    if(markers.length!==1 || !provenance) return 'queue_notes_unrecognized';
    if((provenance.candidateKey && provenance.candidateKey!==identity.candidateKey) ||
       ((provenance.placeId || provenance.place_id) && candidateKey(provenance)!==identity.candidateKey))
      return 'queue_identity_uncertain';
  }
  return null;
}

// An exact provider reference takes precedence over spelling. A single
// shared field on two well-identified listings is not a candidate key.
function related(company,row) {
  const other=companyOf(row);
  const name=I.name(other.name,other.location);
  const sameName=name && (name===I.name(company.name,company.location) ||
    (nameKey(other.name) && nameKey(other.name)===nameKey(company.name)));
  const relation=compareSites(parse(other.location),parse(company.location));
  const sameSite=relation!=='distinct' && relation!=='unresolved_premises';
  const sameHost=other.domain && other.domain===host(company.domain);
  if(!sameName && !sameSite && !sameHost) return false;
  // Unresolved queue collisions must never authorize reuse. A pending
  // admission also retains the existing reconciliation hold for aliases.
  if(!name || !other.domain || !I.complete(other.location) || row.notes?.startsWith(POLICY_INTAKE_PREFIX))
    return true;
  // A legacy queue row without an independent provider reference cannot
  // prove relocation or authorize reuse at another address.
  return !!(sameSite && (sameName || sameHost) || sameName && sameHost);
}

const events=['scout_autonomous_candidate','scout_autonomous_identity_hold','scout_autonomous_candidate_rejected',
  'scout_autonomous_admission','scout_autonomous_handoff','scout_autonomous_promotion',
  'scout_queue_claim','scout_queue_promotion','scout_ordinary_intake'];

// Preserve legacy queue references as well as the canonical key and
// hash(placeId). Do not search free-form provider JSON for a lone domain.
function references(value) {
  if(!value) return [];
  const id=value.placeId || value.place_id;
  return [value.candidateKey,value.reviewTicketKey,value.candidateId,value.candidate_id,value.queueId,value.slot,
    value.identity?.candidateKey,value.identity?.place,value.identity?.business,typeof id==='string' && id ? hash(id) : null]
    .filter(x=>typeof x==='string' || typeof x==='number').map(String);
}
// A historical reference can predate the provider ID. Use the complete
// identity when present, and keep unlinked attempts on partial identities
// unresolved. A different explicit key plus a common domain is not a match.
function recordKeys(raw) {
  const keys=[...references(raw),...references(raw?.candidate),...references(raw?.company)];
  // Additional references are exclusion-only. They cannot assign work.
  if(Array.isArray(raw?.reviewReferences))
    keys.push(...raw.reviewReferences.filter(ref=>typeof ref==='string' && ref));
  const ref=raw?.identity;
  if(ref?.name && ref.domain && ref.premises)
    keys.push(JSON.stringify([ref.name,ref.domain,ref.premises]));
  const candidates=[raw,raw?.company,raw?.candidate,raw?.identity].filter(v=>v && typeof v==='object');
  for(const record of candidates) {
    const {name,domain,location}=companyOf(record);
    const business=typeof name==='string' && I.name(name,location);
    if(business && domain) {
      if(I.complete(location)) keys.push(JSON.stringify([business,domain,I.postal(location).key]));
      else if(location || !keys.length) keys.push(JSON.stringify([business,domain]));
    } else if(!keys.length && domain) keys.push('unresolved-domain:'+domain);
    else if(!keys.length && business) keys.push('unresolved-name:'+business);
  }
  return keys;
}
function index(rows,keys) {
  const map=new Map();
  for(const row of rows) for(const key of keys(row)) {
    if(!key) continue;
    if(!map.has(key)) map.set(key,[]);
    map.get(key).push(row);
  }
  return ids=>[...new Set(ids.flatMap(id=>map.get(id)||[]))];
}
// Stable references, older digests and structured facts coexist. Keep
// conservative partial-site matches out of the exact-key namespace.
function historicalIndex(rows,value,extra=()=>[]) {
  const exact=index(rows,row=>[...extra(row),...recordKeys(value(row))]);
  const sites=businessIndex();
  for(const row of rows) {
    const raw=value(row);
    for(const part of [raw,raw?.candidate,raw?.company,raw?.identity]) {
      if(part && typeof part==='object') sites.add(profile(part),row);
    }
  }
  return (keys,facts)=>{
    const hits=new Set(exact(keys));
    for(const {records} of sites.matches(facts)) for(const row of records) hits.add(row);
    return [...hits];
  };
}
function fields(raw) {
  const c=companyOf(raw);
  const name=I.name(c.name,c.location);
  return [name && 'name:'+name,nameKey(c.name) && 'alias:'+nameKey(c.name),
    c.domain && 'domain:'+c.domain,I.complete(c.location) && 'location:'+I.postal(c.location).key];
}
function identities(rows) {
  const find=index(rows,r=>[...fields(r),...references(parseNotesPayload(r.notes||'','discovery'))]);
  return (ids,company)=>find([...ids,...fields(company)]).filter(r=>
    references(parseNotesPayload(r.notes||'','discovery')).some(k=>ids.includes(k)) || related(company,r));
}

// The same exclusion-only representations apply before and after intake.
// In particular a business digest can predate DNS or suite normalization.
function historicalLookup(company,keys) {
  const words=I.name(company.name,company.location);
  const names=I.historicalNames(company.name,company.location);
  const domains=historicalHosts(company.domain).map(domain=>({domain,digest:hash(domain)}));
  const sites=I.historicalPremises(company.location,{includePartial:true});
  const siteHashes=sites.map(site=>hash(site));
  // Match the compound and the three-field receipt formats. Keep the
  // full triple together, including the relationship to the same site.
  const previous=names.flatMap(label=>{
    const nameHash=hash(label);
    return domains.flatMap(({domain,digest})=>sites.flatMap((site,i)=>[
      hash([label,domain,site]),JSON.stringify([nameHash,digest,siteHashes[i]])]));
  });
  const lookup=[...keys,...recordKeys(company),
    ...previous,
    JSON.stringify([words,company.domain]),
    'unresolved-domain:'+company.domain,'unresolved-name:'+words];
  const facts=profile(company);
  return {words,lookup,facts};
}

// Load only operator actions at in-flight boundaries. Reapplying the whole
// prior-work policy here would reject this fence's own immutable receipts.
async function loadOperatorReviews(db,tenant=10) {
  const {rows}=await db.query(`SELECT payload FROM agent_actions
    WHERE client_id=$1 AND action_type='scout_acquisition_operator_review'`,[tenant]);
  const find=historicalIndex(rows,r=>r.payload);
  const keys=new Set(),incomplete=new Set();
  for(const {payload} of rows) {
    if(!payload) continue;
    for(const key of [payload.candidateKey,payload.reviewTicketKey,payload.identity?.candidateKey])
      if(key) keys.add(key);
    const facts=profile(payload);
    if(facts && !facts.site) incomplete.add(facts.organization);
  }
  function matches(raw,ids,known) {
    if(!rows.length) return false;
    if(ids.some(id=>keys.has(id))) return true;
    const {lookup,facts}=known || historicalLookup(companyOf(raw),ids.filter(Boolean).map(String));
    return incomplete.has(facts?.organization) || find(lookup,facts).length>0;
  }
  return {keys,matches};
}

async function loadEligibility(db) {
  const rows=async(sql,params)=>(await db.query(sql,params)).rows;
  const queue=identities(await rows('SELECT * FROM scout_unenriched WHERE client_id=10'));
  const research=identities(await rows("SELECT * FROM scout_research_candidates WHERE tenant_id='10'"));
  // Keep large unrelated payloads out of this lookup. In particular, a
  // page receipt's candidates constitute discovery, not provider attempts.
  const project=column=>`(SELECT jsonb_object_agg(k,${column}->k) FROM unnest(ARRAY[
    'candidateKey','candidateId','candidate_id','queueId','slot','identity','placeId','place_id',
    'company','companyName','candidate','name','domain','website','website_url','location','address','fence',
    'formattedAddress','displayName','websiteUri'
  ]) k WHERE ${column} ? k)`;
  const receipts=historicalIndex(await rows(`SELECT id,event_type,${project('payload')} AS payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type=ANY($1::text[])`,[events]),row=>row.payload);
  // Older reviews can have only a digest, with neither a current
  // membership nor an address. Use the same historical lookup as attempts.
  const reviews=await loadOperatorReviews(db);
  const decisions=historicalIndex(await rows(`SELECT id,candidate_id,disposition,${project('record')} AS record
    FROM acquisition_candidate_decisions WHERE tenant_id='10'`),row=>row.record,row=>[row.candidate_id]);
  const attempts=historicalIndex(await rows(`SELECT id,provider,status,${project('usage')} AS usage
    FROM api_usage_events WHERE tenant_id=10`),row=>row.usage);
  const prior=await rows(`SELECT concat_ws(' ',organization_key,evidence,provenance) AS data
    FROM anchor_trigger_event_records WHERE tenant_id='10'
    UNION ALL SELECT payload::text FROM acquisition_mission_outbound_executions WHERE tenant_id='10'`);
  const ownership=await rows("SELECT name,domain,website FROM companies WHERE client_id=10");
  const leads=await rows(`SELECT l.business_name AS name,c.email FROM ao_leads l
    LEFT JOIN ao_contacts c ON c.lead_id=l.id WHERE l.client_id=10
    UNION ALL SELECT co.name,p.email FROM prospects p JOIN companies co ON co.id=p.company_id
    WHERE p.client_id=10 AND co.client_id=10 AND (p.do_not_contact OR p.assigned_ao_id IS NOT NULL OR
      p.closer_id IS NOT NULL OR p.last_contacted_at IS NOT NULL OR p.last_reply_at IS NOT NULL OR
      EXISTS (SELECT 1 FROM ao_leads a WHERE a.client_id=10 AND a.crm_prospect_id=p.id) OR
      EXISTS (SELECT 1 FROM ao_prospect_tasks t WHERE t.client_id=10 AND t.prospect_id=p.id) OR
      EXISTS (SELECT 1 FROM touchpoints t WHERE t.client_id=10 AND t.prospect_id=p.id AND
        t.action_type IN ('email_sent','sent','outbound_email','call','call_attempt','inbound_reply','reply','email_reply','reply_received')))`);
  const suppressed=await rows(`SELECT l.email,to_jsonb(l)->>'candidate_id' AS candidate_id,c.name,c.domain,c.website
    FROM acquisition_outbound_lifecycle l LEFT JOIN companies c ON c.client_id=10 AND c.id::text=l.company_id
    WHERE l.tenant_id='10' AND l.suppressed=true`);
  const quarantine=await rows("SELECT * FROM anchor_email_quarantines WHERE tenant_id='10'");
  const {verifiedQuarantine}=require('./anchorEmailQuarantine');
  const invalid=quarantine.some(q=>!verifiedQuarantine(q));
  // Ownership and explicit suppression are distinct safety gates. These
  // matches cannot transfer work or mark a different identity completed.
  const aliasKeys=r=>[nameKey(r.name),nameKey(I.name(r.name,r.location)),host(r.domain),host(r.website),host(r.email),r.candidate_id];
  const owned=index([...ownership,...leads],aliasKeys);
  const blocked=index(suppressed,aliasKeys);

  function assess(identity,company,{fence,verticals}={}) {
    company={...company,domain:host(company.domain)};
    const canonical=[identity.place,identity.candidateKey].filter(Boolean);
    const matches=queue(canonical,company),holds=research(canonical,company);
    const trace={queueIds:matches.map(r=>String(r.id)),researchIds:holds.map(r=>String(r.id || r.domain))};
    const hold=reason=>({reason,trace});
    if(!company.domain) return hold('unresolved_domain');
    if(holds.length) return hold('research_reconciliation_required');
    if(matches.length>1) return hold('ambiguous_queue_identity');
    const row=matches[0];
    if(row) {
      if(!I.same(companyOf(row),company) || (row.website_url && host(row.website_url)!==company.domain))
        return hold('queue_identity_uncertain');
      const reason=queueHold(row,identity);
      if(reason) return hold(reason);
      // An equivalent hostname is evidence for exclusion. It does not
      // authorize rewriting a stored domain or switching a signed URL.
      if(row.domain!==company.domain) return hold('queue_source_domain_reconciliation');
      if(row.source!=='max_buffer_replenishment' || row.enrichment_attempts!==0 || row.last_attempt_at ||
        (verticals && !verticals.includes(row.vertical)) || (company.vertical && company.vertical!==row.vertical))
        return hold('queue_not_untouched_eligible');
    }
    const keys=[...canonical,...trace.queueIds];
    const {words,lookup,facts}=historicalLookup(company,keys);
    if(reviews.matches(company,keys,{lookup,facts})) return hold('discovery_operator_review');
    const historical=receipts(lookup,facts).filter(r=>!(fence && r.event_type==='scout_autonomous_candidate' && r.payload.fence===fence));
    if(historical.length) {
      trace.events=historical.map(({id,event_type})=>({id,event_type}));
      if(historical.some(x=>/_(?:handoff|promotion)$/.test(x.event_type))) return hold('completed_promotion');
      if(historical.some(x=>x.event_type==='scout_autonomous_admission')) return hold('completed_qualification');
      return hold('prior_attempt_or_intake');
    }
    const decided=decisions(lookup,facts);
    if(decided.length) {
      trace.decisions=decided.map(({id,disposition})=>({id,disposition}));
      return hold('prior_queue_decision');
    }
    const used=attempts(lookup,facts);
    if(used.length) {
      trace.providerAttempts=used.map(({id,provider,status})=>({id,provider,status}));
      return hold('prior_provider_attempt');
    }
    if(prior.some(r=>r.data && (keys.some(k=>r.data.includes(k)) ||
       (r.data.toLowerCase().includes(company.domain) && (' '+I.words(r.data)+' ').includes(' '+words+' '))))) return hold('trigger_or_execution_history');
    if(invalid || quarantine.some(q=>keys.includes(q.candidate_id) ||
      [nameKey(company.name),nameKey(words)].includes(q.company_name_key) || host(q.company_domain)===company.domain))
      return hold('quarantine');
    const aliases=[...keys,nameKey(company.name),nameKey(words),company.domain];
    if(blocked(aliases).length) return hold('suppression');
    if(owned(aliases).length) return hold('ownership');
    return {trace,row};
  }
  return {assess};
}
module.exports={historicalLookup,recordKeys,loadOperatorReviews,loadEligibility,queueHold,related,companyOf};
