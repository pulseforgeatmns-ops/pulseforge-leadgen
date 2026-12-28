'use strict';

const {createHash}=require('node:crypto');
const identity=require('./scoutIntakeIdentity');

// The original page receipt stores hash(placeId), including JSON quoting.
const digest=value=>createHash('sha256').update(JSON.stringify(value)).digest('hex');

function businessFacts(raw) {
  const location=raw.location || raw.address || raw.formattedAddress;
  const name=identity.name(raw.name || raw.companyName || raw.company || raw.displayName?.text,location);
  const domain=require('./governedOutboundStore').ownershipDomain(raw.domain || raw.website || raw.website_url || raw.websiteUri);
  if(!name || !domain || !domain.includes('.')) return null;
  return {name,domain,location};
}
function premisesKey(raw) {
  const facts=businessFacts(raw);
  if(!facts) return null;
  const {name,domain,location}=facts;
  const {key}=identity.postal(location);
  return key ? digest([name,domain,key]) : null;
}

// The lock protects only the short transactions that publish a new membership,
// reserve autonomous work or claim tickets. Network I/O never holds it. Take
// this before per-key and row locks, then read a fresh READ COMMITTED snapshot.
async function lock(db) {
  await db.query('SELECT pg_advisory_xact_lock(261025,10)');
}

async function history(db,knownMembers) {
  const places=new Map(), businesses=new Map(), excluded=new Set(), attempted=new Set();
  // An unresolved prior address can hold a matching business for
  // reconciliation, but cannot establish equivalence or transfer work.
  const uncertain=new Set();
  function organization(raw) {
    const facts=businessFacts(raw);
    return facts && digest([facts.name,facts.domain]);
  }
  function rememberIncomplete(raw) {
    const org=organization(raw);
    if(org) uncertain.add(org);
  }
  function observe(raw,place,key) {
    if(!place) return;
    if(key) places.set(place,key);
    const business=premisesKey(raw);
    if(!business) {
      rememberIncomplete(raw);
      if(key && businessFacts(raw)) excluded.add(key);
      return;
    }
    let group=businesses.get(business);
    if(!group) businesses.set(business,group={ids:new Set(),extensions:new Set(),ambiguous:false});
    group.ids.add(place);
    const postal=identity.postal(raw.location || raw.address || raw.formattedAddress);
    if(postal.extension) group.extensions.add(postal.extension);
    group.ambiguous ||= postal.ambiguous || group.extensions.size>1;
  }
  // Membership gives identity and provenance. Only attempt receipts, ticket
  // state and operator actions tell us whether a stage may run.
  const members=knownMembers || (await db.query(`SELECT candidate_key,raw_candidate FROM scout_candidate_memberships
    WHERE tenant_id='10' AND (raw_candidate ? 'placeId' OR raw_candidate ? 'place_id')`)).rows;
  for(const {candidate_key:key,raw_candidate:raw} of members) {
    const id=raw.placeId || raw.place_id;
    if(typeof id==='string' && id) observe(raw,digest(id),key);
  }
  const {rows:events}=await db.query(`SELECT payload->'candidates' AS candidates,payload->'identity' AS identity
    FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type IN
      ('scout_autonomous_page','scout_autonomous_candidate','scout_autonomous_candidate_rejected',
       'scout_autonomous_identity_hold','scout_autonomous_admission')`);
  for(const event of events) {
    for(const row of event.candidates || []) observe(row,row.identity.place,row.identity.candidateKey);
    if(event.identity?.place) attempted.add(event.identity.place);
    if(event.identity?.candidateKey) excluded.add(event.identity.candidateKey);
  }
  const {rows:actions}=await db.query(`SELECT payload FROM agent_actions
    WHERE client_id=10 AND action_type='scout_acquisition_operator_review'`);
  const heldBusinesses=new Set();
  for(const {payload} of actions) {
    if(payload?.candidateKey) excluded.add(payload.candidateKey);
    const business=payload && premisesKey(payload);
    if(business) heldBusinesses.add(business);
    else if(payload) rememberIncomplete(payload);
  }
  for(const place of attempted) if(places.has(place)) excluded.add(places.get(place));
  const conflicts=new Map();
  for(const [business,{ids,ambiguous}] of businesses) {
    if(ids.size===1 && !ambiguous && !heldBusinesses.has(business)) continue;
    for(const place of ids) {
      if(places.has(place)) excluded.add(places.get(place));
      conflicts.set(place,heldBusinesses.has(business)?'discovery_operator_review':
        ambiguous?'unresolved_postal_extension':'unresolved_provider_identity');
    }
  }
  function hold(raw,place) {
    // An already disputed ID cannot shed its hold by changing the listing.
    if(conflicts.has(place)) return conflicts.get(place);
    const business=premisesKey(raw);
    if(!business || uncertain.has(organization(raw))) return 'unresolved_premises';
    if(heldBusinesses.has(business)) return 'discovery_operator_review';
    const group=businesses.get(business);
    const {extension,ambiguous}=identity.postal(raw.location || raw.address || raw.formattedAddress);
    if(ambiguous || group?.ambiguous || (extension && group?.extensions.size && !group.extensions.has(extension)))
      return 'unresolved_postal_extension';
    return group && !group.ids.has(place) ? 'unresolved_provider_identity' : null;
  }
  return {hold,excluded:[...excluded]};
}

async function ticketExclusions(db,tenant,onlyKeys=null) {
  if(tenant!=='10') return [];
  const {loadEligibility,companyOf,related}=require('./scoutHistoricalEligibility');
  const {ownershipDomain}=require('./governedOutboundStore');
  const {candidateKey}=require('./scoutCandidateTickets');
  const members=(await db.query("SELECT candidate_key,raw_candidate FROM scout_candidate_memberships WHERE tenant_id='10'")).rows;
  const discovery=await history(db,members);
  const excluded=new Set(discovery.excluded);
  const policy=await loadEligibility(db);
  const known=new Map();
  const unresolved=members.filter(({raw_candidate:r})=>!r.placeId && !r.place_id);
  for(const {candidate_key:key,raw_candidate:raw} of members) {
    if(excluded.has(key) || (onlyKeys && !onlyKeys.has(key))) continue;
    const ids=[raw.placeId,raw.place_id].filter(x=>typeof x==='string' && x);
    const company=companyOf(raw);
    if(!ids.length || unresolved.some(m=>related(company,m.raw_candidate)) || ids.some(x=>x!==ids[0]) || candidateKey(raw)!==key ||
       (raw.domain && company.website && ownershipDomain(company.website)!==company.domain)) {
      excluded.add(key);
      continue;
    }
    const previous=known.get(key);
    if(previous && !identity.same(previous,company)) {
      excluded.add(key);
      continue;
    }
    known.set(key,company);
    const ref={place:digest(ids[0]),candidateKey:key};
    if(discovery.hold(raw,ref.place)) {excluded.add(key);continue}
    const result=policy.assess(ref,company);
    if(result.reason || (result.row && discovery.hold(result.row,ref.place))) excluded.add(key);
  }
  return [...excluded];
}

function retiredPlace(tenant) {
  // A new search is not a retry grant. Missing membership on any
  // historical work row also makes the provider association uncertain.
  return tenant!=='10' ? 'FALSE' : `EXISTS (
    SELECT 1 FROM scout_candidate_work prior
    WHERE prior.tenant_id=w.tenant_id AND prior.candidate_key=w.candidate_key
      AND (prior.state<>'pending' OR prior.attempts>0 OR prior.reason IS NOT NULL
        OR prior.outcome_evidence IS NOT NULL OR prior.claim_token IS NOT NULL
        OR prior.last_completion_token IS NOT NULL OR prior.dependency_key IS NOT NULL
        OR prior.next_attempt_at IS NULL OR prior.next_attempt_at>clock_timestamp()
        OR NOT EXISTS (SELECT 1 FROM scout_candidate_memberships m
          WHERE m.tenant_id=prior.tenant_id AND m.candidate_key=prior.candidate_key
            AND m.search_fingerprint=prior.search_fingerprint AND m.plan_version=prior.plan_version
            AND m.ticket_version=prior.ticket_version)))`;
}

// Both diagnostics and scheduling must apply this same policy before LIMIT.
function dueSql(tenant,dependency,exclusions) {
  return `NOT (${retiredPlace(tenant)}) AND NOT (w.candidate_key=ANY(${exclusions}::text[]))
    AND (w.claim_token IS NULL OR w.lease_until <= clock_timestamp())
    AND (w.next_attempt_at IS NULL OR w.next_attempt_at <= clock_timestamp())
    AND (w.state IN ('pending','deferred') OR (w.state='blocked' AND ${dependency}::text IS NOT NULL
      AND w.dependency_key IS DISTINCT FROM ${dependency}))`;
}
module.exports={lock,history,ticketExclusions,dueSql,retiredPlace,premisesKey};
