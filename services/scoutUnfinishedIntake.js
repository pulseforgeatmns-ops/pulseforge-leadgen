'use strict';

const P=require('./scoutQueueRecoveryPolicy');
const I=require('./scoutIntakeIdentity');
const {ownershipNameKey:nameKey,ownershipDomain:host}=require('./governedOutboundStore');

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
  const matches=row=>nameKey(row.company || row.name || row.companyName)===nameKey(company.name) ||
    sameDomain(row.domain) || sameDomain(row.website_url || row.website) ||
    ((row.location || row.address) && I.address(row.location || row.address)===I.address(company.location));
  const queue=(await db.query('SELECT * FROM scout_unenriched WHERE client_id=10')).rows.filter(matches);
  trace.queueIds=queue.map(row=>String(row.id));
  const research=(await db.query("SELECT * FROM scout_research_candidates WHERE tenant_id='10'")).rows.filter(matches);
  trace.researchIds=research.map(row=>String(row.id || row.domain));
  if(research.length) block('research_reconciliation_required');
  const memberships=(await db.query("SELECT * FROM scout_candidate_memberships WHERE tenant_id='10'")).rows
    .filter(row=>matches(row.raw_candidate));
  trace.memberships=memberships.map(row=>({searchFingerprint:row.search_fingerprint,planVersion:row.plan_version,
    ticketVersion:row.ticket_version,candidateKey:row.candidate_key}));
  // All matched work must be explicitly pending and never attempted. Missing
  // state is uncertainty, not permission to infer a new candidate.
  for(const member of trace.memberships) {
    const {rows}=await db.query(`SELECT * FROM scout_candidate_work WHERE tenant_id='10'
      AND search_fingerprint=$1 AND plan_version=$2 AND ticket_version=$3 AND candidate_key=$4 FOR UPDATE`,
    [member.searchFingerprint,member.planVersion,member.ticketVersion,member.candidateKey]);
    if(rows.length!==1 || rows[0].state!=='pending' || Number(rows[0].attempts)!==0 ||
      rows[0].reason || rows[0].claim_token || rows[0].last_completion_token || rows[0].outcome_evidence ||
      !rows[0].next_attempt_at || +new Date(rows[0].next_attempt_at)>+ctx.now)
      block('discovery_work_not_unattempted_pending');
  }
  if(queue.length>1) block('ambiguous_queue_identity');
  const row=queue[0] ? (await db.query('SELECT * FROM scout_unenriched WHERE client_id=10 AND id=$1 FOR UPDATE',[queue[0].id])).rows[0] : null;
  if(queue.length && !row) block('queue_identity_changed');
  if(row && (!I.same({name:row.company,domain:host(row.domain || row.website_url),location:row.location},company) ||
    row.source!=='max_buffer_replenishment' || row.enrichment_attempts!==0 || row.last_attempt_at ||
    !ctx.verticals.includes(row.vertical) || /queue_terminal:|geography_terminal|pending_contact_resolution:|_decision\s*:/i.test(row.notes || '') ||
    /^(?:Policy-governed|Operator-reviewed) ordinary Scout intake\./.test(row.notes || '')))
    block('queue_not_untouched_eligible');
  const keys=Object.values(claim.identity);
  const historical=await db.query(`SELECT id,event_type FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type=ANY($1::text[]) AND (
      payload#>>'{identity,place}'=ANY($2::text[]) OR payload#>>'{identity,domain}'=ANY($2::text[])
      OR payload#>>'{identity,name}'=ANY($2::text[]) OR payload#>>'{identity,premises}'=ANY($2::text[])
      OR payload->>'queueId'=ANY($3::text[]) OR strpos(lower(payload::text),$4)>0)
      AND NOT (event_type='scout_autonomous_candidate' AND payload->>'fence'=$5)`,[
    ['scout_autonomous_candidate','scout_autonomous_admission','scout_autonomous_handoff','scout_autonomous_promotion',
      'scout_queue_claim','scout_queue_promotion','scout_ordinary_intake'],keys,trace.queueIds,company.domain,claim.fence]);
  if(historical.rowCount) {
    trace.events=historical.rows;
    if(historical.rows.some(x=>/_(?:handoff|promotion)$/.test(x.event_type))) block('completed_promotion');
    if(historical.rows.some(x=>x.event_type==='scout_autonomous_admission')) block('completed_qualification');
    block('prior_attempt_or_intake');
  }
  const priorDecision=await db.query(`SELECT 1 FROM acquisition_candidate_decisions
    WHERE tenant_id='10' AND candidate_id=ANY($1::text[]) LIMIT 1`,[trace.queueIds]);
  if(priorDecision.rowCount) block('prior_queue_decision');
  const identityPredicate="strpos(lower(data),$1)>0 OR " +
    "strpos(' '||regexp_replace(lower(data),'[^a-z0-9]+',' ','g')||' ',' '||$2||' ')>0";
  const decisions=await db.query(`SELECT id,disposition FROM
    (SELECT id,disposition,record::text AS data FROM acquisition_candidate_decisions WHERE tenant_id='10') d
    WHERE ${identityPredicate}`,[company.domain,I.words(company.name)]);
  if(decisions.rowCount) {trace.decisions=decisions.rows;block('prior_decision')}
  const prior=await db.query(`SELECT 1 FROM (
    SELECT concat_ws(' ',organization_key,evidence,provenance) AS data FROM anchor_trigger_event_records WHERE tenant_id='10'
    UNION ALL SELECT payload::text FROM acquisition_mission_outbound_executions WHERE tenant_id='10'
  ) h WHERE strpos(lower(data),$1)>0 OR
    strpos(' '||regexp_replace(lower(data),'[^a-z0-9]+',' ','g')||' ',' '||$2||' ')>0
    LIMIT 1`,[company.domain,I.words(company.name)]);
  if(prior.rowCount) block('trigger_or_execution_history');
  const attempts=await db.query(`SELECT id,provider,status FROM
    (SELECT id,provider,status,usage::text AS data,usage FROM api_usage_events WHERE tenant_id=10) p
    WHERE usage->>'slot'=ANY($3::text[]) OR usage->>'queueId'=ANY($3::text[]) OR
      usage->>'candidateId'=ANY($3::text[]) OR ${identityPredicate}`,
  [company.domain,I.words(company.name),trace.queueIds]);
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
    const key=JSON.stringify(member);
    if(seen.has(key)) continue;
    seen.add(key);
    const updated=await db.query(`UPDATE scout_candidate_work SET state='handled',reason='autonomous_qualification_completed',
      next_attempt_at=NULL,updated_at=clock_timestamp(),outcome_evidence=$5
      WHERE tenant_id='10' AND search_fingerprint=$1 AND plan_version=$2 AND ticket_version=$3 AND candidate_key=$4
        AND state='pending' AND attempts=0 AND claim_token IS NULL`,
    [member.searchFingerprint,member.planVersion,member.ticketVersion,member.candidateKey,
      {stage:'first_party_qualification',queueId,decisionId,authority:claim.authority,fence:claim.fence}]);
    P.requireGate(updated.rowCount===1,'unfinished_stage_changed');
  }
}
module.exports={check,complete};
