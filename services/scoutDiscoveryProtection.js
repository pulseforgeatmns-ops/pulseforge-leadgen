'use strict';

const {createHash}=require('node:crypto');
const identity=require('./scoutIntakeIdentity');
const {compareSites}=require('./scoutPremises');
const {hostKey}=require('./scoutHostIdentity');

// The original page receipt stores hash(placeId), including JSON quoting.
const digest=value=>createHash('sha256').update(JSON.stringify(value)).digest('hex');

const {companyOf,profile,businessIndex}=require('./scoutBusinessIdentity');
function premisesKey(raw) {
  const facts=profile(raw);
  return facts?.site ? digest([facts.name,facts.domain,facts.site.key]) : null;
}

// The lock protects only the short transactions that publish a new membership,
// reserve autonomous work or claim tickets. Network I/O never holds it. Take
// this before per-key and row locks, then read a fresh READ COMMITTED snapshot.
async function lock(db) {
  await db.query('SELECT pg_advisory_xact_lock(261025,10)');
}

// A stable provider ID and a ticket key must describe a single business
// at one compatible site. This is a veto index, never a source of keys
// for completion. Older page receipts can contain only the place digest.
function providerIndex() {
  const byPlace=new Map(),byKey=new Map(),disputed=new Set(),unlinked=new Set();
  function conflict(prior,facts,key) {
    if(!prior) return false;
    if(prior.key && key && prior.key!==key) return true;
    return !!(prior.facts && facts?.site &&
      (prior.facts.organization!==facts.organization ||
       compareSites(prior.facts.site,facts.site)!=='same'));
  }
  function add(place,key,facts,raw) {
    if(!place) {
      if(key) unlinked.add(key);
      return;
    }
    const previous=byPlace.get(place);
    if(key) {
      const linked=byKey.get(key);
      if(linked && linked!==place) {
        disputed.add(place);
        disputed.add(linked);
      } else byKey.set(key,place);
    }
    if(conflict(previous,facts,key)) disputed.add(place);
    const company=companyOf(raw);
    if(company.website && hostKey(company.website)!==company.domain) disputed.add(place);
    // Retain a known ZIP extension for comparison across ZIP5-only
    // observations. An intermediate short spelling cannot erase a conflict.
    const known=previous?.facts;
    byPlace.set(place,{key:previous?.key || key,
      facts:facts?.site && (!known || facts.site.extension) ? facts : known});
  }
  function inconsistent(place,key,facts) {
    return disputed.has(place) || unlinked.has(key || byPlace.get(place)?.key) ||
      (key && byKey.has(key) && byKey.get(key)!==place) ||
      conflict(byPlace.get(place),facts,key);
  }
  return {add,inconsistent};
}

async function history(db,knownMembers) {
  const providers=providerIndex();
  const places=new Map(), businesses=businessIndex(), reviews=businessIndex();
  const excluded=new Set(), attempted=new Set(), uncertain=new Set();
  const observations=[],pendingReview=new Set();
  function observe(raw,place,key) {
    const facts=profile(raw);
    providers.add(place,key,facts,raw);
    if(!place) {
      if(key) excluded.add(key);
      return;
    }
    if(key) places.set(place,key);
    if(!facts?.site) {
      if(facts) {
        uncertain.add(facts.organization);
        if(key) excluded.add(key);
      }
      return;
    }
    businesses.add(facts,place);
    observations.push({facts,place,key});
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
    for(const row of event.candidates || []) observe(row,row.identity?.place,row.identity?.candidateKey);
    if(event.identity?.place) attempted.add(event.identity.place);
    if(event.identity?.candidateKey) excluded.add(event.identity.candidateKey);
  }
  const {rows:actions}=await db.query(`SELECT payload FROM agent_actions
    WHERE client_id=10 AND action_type='scout_acquisition_operator_review'`);
  for(const {payload} of actions) {
    if(payload?.candidateKey) {
      excluded.add(payload.candidateKey);
      pendingReview.add(payload.candidateKey);
    }
    if(!payload) continue;
    const facts=profile(payload);
    if(facts?.site) reviews.add(facts,payload);
    else if(facts) uncertain.add(facts.organization);
  }
  for(const place of attempted) if(places.has(place)) excluded.add(places.get(place));

  function reason(facts,place) {
    if(!facts?.site || uncertain.has(facts.organization)) return 'unresolved_premises';
    if(!reviews.matches(facts).next().done) return 'discovery_operator_review';
    let disputed=false;
    for(const {relation,records} of businesses.matches(facts)) {
      if(relation!=='same') return relation;
      if(records.size>1 || !records.has(place)) disputed=true;
    }
    return disputed ? 'unresolved_provider_identity' : null;
  }
  // Preserve the conflict against each observed ID even if the current
  // listing is edited. Membership by itself is never a completed stage.
  const conflicts=new Map();
  for(const {facts,place,key} of observations) {
    if(key && providers.inconsistent(place,key,facts)) excluded.add(key);
    const conflict=reason(facts,place);
    if(!conflict) continue;
    if(places.has(place)) excluded.add(places.get(place));
    conflicts.set(place,conflict);
  }
  function aliasHold(raw,place) {
    return conflicts.get(place) || reason(profile(raw),place);
  }
  function hold(raw,place,key) {
    if(pendingReview.has(key || places.get(place))) return 'discovery_operator_review';
    const facts=profile(raw);
    return conflicts.get(place) || reason(facts,place) ||
      (providers.inconsistent(place,key,facts) ? 'conflicting_discovery_identity' : null);
  }
  return {aliasHold,hold,excluded:[...excluded]};
}

async function ticketExclusions(db,tenant,onlyKeys=null) {
  if(tenant!=='10') return [];
  const {loadEligibility,related}=require('./scoutHistoricalEligibility');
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
       (raw.domain && company.website && hostKey(company.website)!==company.domain)) {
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
    if(discovery.hold(raw,ref.place,key)) {excluded.add(key);continue}
    const result=policy.assess(ref,company);
    if(result.reason || (result.row && discovery.hold(result.row,ref.place,key))) excluded.add(key);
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
