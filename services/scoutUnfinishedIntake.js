'use strict';

const P=require('./scoutQueueRecoveryPolicy');
const I=require('./scoutIntakeIdentity');
const protection=require('./scoutDiscoveryProtection');
const {candidateKey}=require('./scoutCandidateTickets');
const {ownershipNameKey:nameKey,ownershipDomain:host}=require('./governedOutboundStore');
const {hash}=require('./scoutBoundedAcquisitionBudget');
const {parseCompletionState}=require('./scoutFacilityBuyerEvidenceCompletion');
const {parseNotesPayload}=require('../utils/scoutUnenrichedQueueHygiene');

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

const workId=row=>JSON.stringify([row.search_fingerprint,row.plan_version,row.ticket_version,row.candidate_key]);

async function discovery(db,ctx,identity,company,matches,trace,block) {
  await protection.lock(db);
  let key=identity.candidateKey;
  if(!key) {
    // Previously stored pages have only the hash of the provider ID. They
    // can regain the canonical key only from that exact ID in a membership.
    const legacy=await db.query(`SELECT raw_candidate FROM scout_candidate_memberships
      WHERE tenant_id='10' AND (raw_candidate ? 'placeId' OR raw_candidate ? 'place_id')`);
    const exact=legacy.rows.find(({raw_candidate:raw})=>
      [raw.placeId,raw.place_id].some(id=>typeof id==='string' && id && hash(id)===identity.place));
    if(!exact) block('missing_canonical_identity');
    key=candidateKey(exact.raw_candidate);
  }
  trace.candidateKey=key;
  await db.query('SELECT pg_advisory_xact_lock(261024,hashtext($1))',[key]);
  // Ticket scopes include a search and plan. The provider identity does not.
  // Lock before reading membership, in the same order as the ticket writer.
  const {rows:work}=await db.query(`SELECT * FROM scout_candidate_work WHERE tenant_id='10'
    AND candidate_key=$1 ORDER BY search_fingerprint,plan_version,ticket_version FOR UPDATE`,[key]);
  const all=(await db.query("SELECT * FROM scout_candidate_memberships WHERE tenant_id='10'")).rows;
  const members=[];
  for(const row of all) {
    const raw=row.raw_candidate;
    const ids=[raw.placeId,raw.place_id].filter(x=>typeof x==='string' && x);
    const samePlace=ids.some(id=>hash(id)===identity.place);
    if(row.candidate_key!==key && !samePlace) {
      if(!ids.length && matches(raw)) block('unresolved_discovery_identity');
      continue;
    }
    if(!samePlace || ids.some(id=>hash(id)!==identity.place) || candidateKey(raw)!==key || row.candidate_key!==key)
      block('conflicting_discovery_identity');
    members.push(row);
  }
  trace.memberships=members.map(row=>({searchFingerprint:row.search_fingerprint,planVersion:row.plan_version,
    ticketVersion:row.ticket_version,candidateKey:row.candidate_key}));
  const locked=new Set(work.map(workId)), linked=new Set(members.map(workId));
  for(const row of work) {
    if(row.state!=='pending' || String(row.attempts)!=='0' || row.reason!=null || row.dependency_key!=null ||
       row.claim_token!=null || row.lease_until!=null || row.claim_revision!=null ||
       row.last_completion_token!=null || row.last_completion_outcome!=null || row.last_completion_revision!=null ||
       row.outcome_evidence!=null || !row.next_attempt_at || !(+new Date(row.next_attempt_at)<=+ctx.now))
      block('discovery_work_not_unattempted_pending');
  }
  if(locked.size!==linked.size || members.some(m=>!locked.has(workId(m)))) block('discovery_work_unlinked');
  // An untouched ticket still needs consistent identifying facts. A stable
  // provider ID binds the history even when all of those facts have changed.
  for(const {raw_candidate:raw} of members) {
    const label=raw.company || raw.name || raw.companyName;
    const site=raw.domain || raw.website_url || raw.website;
    const location=raw.location || raw.address;
    if((label && I.name(label,location || company.location)!==I.name(company.name,company.location)) ||
       (site && host(site)!==company.domain) ||
       (location && I.address(location)!==I.address(company.location))) block('conflicting_discovery_identity');
  }
  const actions=await db.query(`SELECT 1 FROM agent_actions WHERE client_id=10
    AND action_type='scout_acquisition_operator_review' AND payload->>'candidateKey'=$1 LIMIT 1`,[key]);
  if(actions.rowCount) block('discovery_operator_review');
  // Reconcile again after snapshot replay, while the admission transaction
  // still owns the lock. Discovery may have changed during the network read.
  const hold=(await protection.history(db,all)).hold(company,identity.place);
  if(hold) block(hold);
}

// This path is called only inside the autonomous fenced, locked intake. It
// grants fresh qualification of untouched discovery, never a retry policy.
async function check(db,ctx,company,claim) {
  P.requireGate(claim.stage==='first_party_qualification' && claim.fence && claim.identity,'unfinished_stage');
  const trace={stage:'first_party_qualification',queueIds:[],memberships:[],researchIds:[],blockedBy:[]};
  const block=reason=>{
    trace.blockedBy.push(reason);
    const error=require('./scoutBoundedAcquisitionBudget').error('scout_queue_intake_history');
    error.history=trace;throw error;
  };
  const sameDomain=value=>{
    const domain=host(value);
    return domain && (domain===company.domain || domain.endsWith('.'+company.domain) || company.domain.endsWith('.'+domain));
  };
  const normalizedName=I.name(company.name,company.location);
  const matches=row=>nameKey(row.company || row.name || row.companyName)===nameKey(company.name) ||
    I.name(row.company || row.name || row.companyName,row.location || row.address)===normalizedName ||
    sameDomain(row.domain) || sameDomain(row.website_url || row.website) ||
    ((row.location || row.address) && I.address(row.location || row.address)===I.address(company.location));
  const sameDiscovery=row=>{
    const provenance=parseNotesPayload(row.notes,'discovery');
    return provenance && (provenance.candidateKey===claim.identity.candidateKey && !!claim.identity.candidateKey ||
      [provenance.placeId,provenance.place_id].some(id=>id && hash(id)===claim.identity.place));
  };
  const queue=(await db.query('SELECT * FROM scout_unenriched WHERE client_id=10')).rows
    .filter(row=>matches(row) || sameDiscovery(row));
  trace.queueIds=queue.map(row=>String(row.id));
  const research=(await db.query("SELECT * FROM scout_research_candidates WHERE tenant_id='10'")).rows.filter(matches);
  trace.researchIds=research.map(row=>String(row.id || row.domain));
  if(research.length) block('research_reconciliation_required');
  await discovery(db,ctx,claim.identity,company,matches,trace,block);
  if(queue.length>1) block('ambiguous_queue_identity');
  const row=queue[0] ? (await db.query('SELECT * FROM scout_unenriched WHERE client_id=10 AND id=$1 FOR UPDATE',[queue[0].id])).rows[0] : null;
  if(queue.length && !row) block('queue_identity_changed');
  if(row) {
    if(!I.same({name:row.company,domain:host(row.domain || row.website_url),location:row.location},company) ||
      (row.website_url && host(row.website_url)!==company.domain)) block('queue_identity_uncertain');
    const hold=queueHold(row,trace);
    if(hold) block(hold);
    if(row.source!=='max_buffer_replenishment' || row.enrichment_attempts!==0 || row.last_attempt_at ||
       !ctx.verticals.includes(row.vertical) || (company.vertical && company.vertical!==row.vertical))
      block('queue_not_untouched_eligible');
  }
  const keys=[claim.identity.place,trace.candidateKey];
  const historical=await db.query(`SELECT id,event_type FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type=ANY($1::text[]) AND (
      payload#>>'{identity,place}'=ANY($2::text[]) OR payload#>>'{identity,candidateKey}'=ANY($2::text[])
      OR payload->>'queueId'=ANY($3::text[]) OR strpos(lower(payload::text),$4)>0)
      AND NOT (event_type='scout_autonomous_candidate' AND payload->>'fence' IS NOT DISTINCT FROM $5::text)`,[
    ['scout_autonomous_candidate','scout_autonomous_identity_hold','scout_autonomous_candidate_rejected','scout_autonomous_admission','scout_autonomous_handoff','scout_autonomous_promotion',
      'scout_queue_claim','scout_queue_promotion','scout_ordinary_intake'],keys,trace.queueIds,company.domain,claim.fence]);
  if(historical.rowCount) {
    trace.events=historical.rows;
    if(historical.rows.some(x=>/_(?:handoff|promotion)$/.test(x.event_type))) block('completed_promotion');
    if(historical.rows.some(x=>x.event_type==='scout_autonomous_admission')) block('completed_qualification');
    block('prior_attempt_or_intake');
  }
  const priorDecision=await db.query(`SELECT 1 FROM acquisition_candidate_decisions
    WHERE tenant_id='10' AND candidate_id=ANY($1::text[]) LIMIT 1`,[[...trace.queueIds,...keys]]);
  if(priorDecision.rowCount) block('prior_queue_decision');
  const identityPredicate="strpos(lower(data),$1)>0 OR " +
    "strpos(' '||regexp_replace(lower(data),'[^a-z0-9]+',' ','g')||' ',' '||$2||' ')>0";
  const decisions=await db.query(`SELECT id,disposition FROM
    (SELECT id,disposition,record::text AS data FROM acquisition_candidate_decisions WHERE tenant_id='10') d
    WHERE ${identityPredicate}`,[company.domain,normalizedName]);
  if(decisions.rowCount) {trace.decisions=decisions.rows;block('prior_decision')}
  const prior=await db.query(`SELECT 1 FROM (
    SELECT concat_ws(' ',organization_key,evidence,provenance) AS data FROM anchor_trigger_event_records WHERE tenant_id='10'
    UNION ALL SELECT payload::text FROM acquisition_mission_outbound_executions WHERE tenant_id='10'
  ) h WHERE strpos(lower(data),$1)>0 OR
    strpos(' '||regexp_replace(lower(data),'[^a-z0-9]+',' ','g')||' ',' '||$2||' ')>0
    LIMIT 1`,[company.domain,normalizedName]);
  if(prior.rowCount) block('trigger_or_execution_history');
  const attempts=await db.query(`SELECT id,provider,status FROM
    (SELECT id,provider,status,usage::text AS data,usage FROM api_usage_events WHERE tenant_id=10) p
    WHERE usage->>'slot'=ANY($3::text[]) OR usage->>'queueId'=ANY($3::text[]) OR
      usage->>'candidateId'=ANY($3::text[]) OR usage->>'candidateKey'=ANY($3::text[])
      OR usage#>>'{identity,place}'=ANY($3::text[]) OR ${identityPredicate}`,
  [company.domain,normalizedName,[...trace.queueIds,...keys]]);
  if(attempts.rowCount) {trace.providerAttempts=attempts.rows;block('prior_provider_attempt')}
  // Queue quarantine checks bind an actual row. New queue identities are
  // checked by P.evaluate in the same admission transaction, before any paid
  // contact work; rejection rolls that tentative insert back.
  if(row) {
    try {await P.assertCleanIdentity(db,ctx,row,null)}
    catch(error) {error.history={...trace,blockedBy:[error.code]};throw error}
  }
  return {queueId:row?.id || null,priorQueue:row || null,trace};
}
async function complete(db,reference,claim,queueId,decisionId) {
  const seen=new Set();
  for(const member of reference.trace.memberships) {
    P.requireGate(member.candidateKey && member.candidateKey===reference.trace.candidateKey,'unfinished_identity_changed');
    const key=JSON.stringify(member);
    if(seen.has(key)) continue;
    seen.add(key);
    const updated=await db.query(`UPDATE scout_candidate_work SET state='handled',reason='autonomous_qualification_completed',
      next_attempt_at=NULL,updated_at=clock_timestamp(),outcome_evidence=$5
      WHERE tenant_id='10' AND search_fingerprint=$1 AND plan_version=$2 AND ticket_version=$3 AND candidate_key=$4
        AND state='pending' AND attempts=0 AND claim_token IS NULL AND reason IS NULL
        AND dependency_key IS NULL AND last_completion_token IS NULL AND outcome_evidence IS NULL`,
    [member.searchFingerprint,member.planVersion,member.ticketVersion,member.candidateKey,
      {stage:'first_party_qualification',queueId,decisionId,authority:claim.authority,fence:claim.fence}]);
    P.requireGate(updated.rowCount===1,'unfinished_stage_changed');
  }
}
module.exports={check,complete,queueHold};
