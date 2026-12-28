'use strict';

const P=require('./scoutQueueRecoveryPolicy');
const I=require('./scoutIntakeIdentity');
const protection=require('./scoutDiscoveryProtection');
const {candidateKey}=require('./scoutCandidateTickets');
const {hostKey:host}=require('./scoutHostIdentity');
const {companyOf}=require('./scoutBusinessIdentity');
const {hash}=require('./scoutBoundedAcquisitionBudget');
const {loadEligibility,queueHold,related}=require('./scoutHistoricalEligibility');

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
    const {name:label,domain,location,website}=companyOf(raw);
    if((label && I.name(label,location || company.location)!==I.name(company.name,company.location)) ||
       ((raw.domain || website) && domain!==company.domain) || (website && host(website)!==company.domain) ||
       (location && !I.compatible(location,company.location))) block('conflicting_discovery_identity');
  }
  const actions=await db.query(`SELECT 1 FROM agent_actions WHERE client_id=10
    AND action_type='scout_acquisition_operator_review' AND payload->>'candidateKey'=$1 LIMIT 1`,[key]);
  if(actions.rowCount) block('discovery_operator_review');
  // Reconcile again after snapshot replay, while the admission transaction
  // still owns the lock. Discovery may have changed during the network read.
  const history=await protection.history(db,all);
  const hold=history.hold(company,identity.place,key);
  if(hold) block(hold);
  return history;
}

// This path is called only inside the autonomous fenced, locked intake. It
// grants fresh qualification of untouched discovery, never a retry policy.
async function check(db,ctx,company,claim) {
  P.requireGate(claim.stage==='first_party_qualification' && claim.fence && claim.identity,'unfinished_stage');
  const trace={stage:'first_party_qualification',queueIds:[],memberships:[],researchIds:[],blockedBy:[]};
  const block=reason=>{
    trace.blockedBy.push(reason);
    const code=reason==='ownership'?'ownership':(['suppression','quarantine'].includes(reason)?'quarantine':'intake_history');
    const error=require('./scoutBoundedAcquisitionBudget').error('scout_queue_'+code);
    error.history=trace;throw error;
  };
  const observedDomain=company.domain;
  company={...company,domain:host(observedDomain)};
  if(!company.domain || (company.website && host(company.website)!==company.domain)) block('conflicting_discovery_identity');
  const matches=row=>related(company,row);
  const history=await discovery(db,ctx,claim.identity,company,matches,trace,block);
  const identity={...claim.identity,candidateKey:trace.candidateKey};
  const policy=await loadEligibility(db);
  const result=policy.assess(identity,company,{fence:claim.fence,verticals:ctx.verticals});
  Object.assign(trace,result.trace);
  if(result.reason) block(result.reason);
  // Source replay and packet validation require the exact official host.
  // Never spend a read on an alias that cannot satisfy that requirement.
  if(company.website && observedDomain!==company.domain) block('source_domain_reconciliation');
  const row=result.row;
  if(row) {
    const hold=history.hold(row,identity.place,identity.candidateKey,row.id);
    if(hold) block(hold);
    // Lock and re-read before authorizing reuse. The policy snapshot may
    // have observed a different disposition while waiting for this lock.
    const locked=await db.query('SELECT * FROM scout_unenriched WHERE client_id=10 AND id=$1 FOR UPDATE',[row.id]);
    if(!locked.rowCount || hash(locked.rows[0])!==hash(row)) block('queue_identity_changed');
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
