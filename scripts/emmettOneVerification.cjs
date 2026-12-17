'use strict';

// Operator entrypoint only. No server route, cron, callback grant or provider flag.
const permits = new WeakSet();
module.exports.consume = token => permits.delete(token);
const { createHash } = require('node:crypto');
const digest = fields => createHash('sha256').update(JSON.stringify(fields)).digest('hex');
const binding = 'dc304773f4198565f2879e5c2587e124be8144cb67ccbf9c01d6a67f4558263c';
const sourceDigest = 'a87ee4dcf0e27eb905db7df5098c9d5b7cde1f2b64374539aed2e0e47dcce0e1';
const budgetScope = 'emmett_one_verification_v1';
const tenantId = '10';
function need(ok, code) {
  if (!ok) throw Object.assign(new Error(code), { stop: code });
}

async function containment(db){
 const {rows:[a]}=await db.query(`
 WITH unresolved AS (
 SELECT e.* FROM acquisition_mission_outbound_executions e WHERE status='attempted'
 AND NOT EXISTS(SELECT FROM acquisition_mission_outbound_executions f
 WHERE f.execution_identity=e.execution_identity AND f.status IN ('sent','failed'))),
 failed AS (SELECT * FROM tenant_outreach_messages WHERE direction='OUTBOUND' AND status='failed')
 SELECT count(*)::int AS attempts, count(*) FILTER(WHERE provider_message_id IS NULL
 AND coalesce(payload->'providerResponse','null'::jsonb)='null'::jsonb
 AND NOT EXISTS(SELECT FROM acquisition_mission_provider_events p WHERE p.execution_record_id=u.id))::int AS unknown,
 md5(string_agg(u.id::text,',' ORDER BY u.id)) AS hold_ids,
 (SELECT count(*)::int FROM failed) AS failed,
 (SELECT count(*)::int FROM failed WHERE provider_message_id IS NULL AND sent_at IS NULL AND (
 failure_code IN ('outreach_review_required','CALL_SUPPRESSED','tenant_pilot_policy_denied','anchor_recovery_scope_invalid','EAUTH','EENVELOPE','EDNS')
 OR failure_message ~* '^(connect|getaddrinfo) E[A-Z]+'
 OR (failure_code='EMESSAGE' AND failure_message ~ '(^|[^0-9])[45][0-9]{2}([^0-9]|$)'))) AS definitive,
 (SELECT count(*)::int FROM tenant_outreach_scheduled_sends WHERE tenant_id='10' AND status IN ('SCHEDULED','EXECUTING')) AS live_schedules
 FROM unresolved u`);

 need(a.attempts===20 && a.unknown===20 && a.failed===1 && a.definitive===1 && a.live_schedules===0,'containment_drift');
}

async function qualify(db, id) {
  await containment(db);
  const D = require('../services/acquisitionCandidateDecision');
  const Q = require('../services/acquisitionFacilityBuyerQualification');
  const { loadPaigeEvidenceAuthority } = require('../services/paigeEvidenceAuthority');
  const { checkScopedEvidence } = require('../services/paigeGovernancePolicy');
  const { GovernedOutboundStore } = require('../services/governedOutboundStore');
  const { rows: [decision] } = await db.query(`SELECT d.* FROM acquisition_candidate_decisions d
    WHERE tenant_id='10' AND id=$1 AND disposition='pursue' AND NOT EXISTS (
      SELECT FROM acquisition_candidate_decisions n WHERE n.tenant_id=d.tenant_id AND n.id<>d.id
      AND (n.prospect_id=d.prospect_id OR n.company_id=d.company_id OR n.candidate_id=d.candidate_id)
      AND n.decided_at>=d.decided_at)`, [id]);
  need(decision && D.recordHash(decision.record) === decision.record_hash, 'decision');
  const { candidate_id: candidateId, prospect_id: prospectId, company_id: companyId, record } = decision;
  const prev = record.policyVersions?.reassessment;
  need(prev && prev.release === '2ee9686be54368ecfaa092d2be7ff68813e61282' &&
    prev.request === 'EMMETT-P0 Final Josh Canary Authorization', 'authorization');
  const { rows: [original] } = await db.query(`SELECT record FROM acquisition_candidate_decisions
    WHERE tenant_id='10' AND id=$1 AND record_hash=$2 AND prospect_id=$3 AND company_id=$4
    AND candidate_id=$5 AND disposition='reject'`, [prev.priorId, prev.priorHash, prospectId, companyId, candidateId]);
  need(original && D.recordHash(original.record) === prev.priorHash &&
    original.record.disqualifiers.includes('misclassified_office_interiors_without_buyer_evidence'), 'history');
  const { rows: [crm] } = await db.query(`SELECT p.*,c.name AS company FROM prospects p JOIN companies c
    ON c.id=p.company_id AND c.client_id=p.client_id WHERE p.client_id=10 AND p.id=$1 AND c.id=$2
    AND NOT coalesce(p.do_not_contact,false) AND NOT coalesce(p.is_synthetic,false) FOR UPDATE OF p`, [prospectId, companyId]);
  const email = crm?.email?.trim().toLowerCase();
  need(crm && digest([prospectId, companyId, email, crm.company, crm.first_name, crm.last_name, crm.job_title]) === binding, 'identity');
  const evidence = record.evidence;
  need(digest(evidence.map(x => [x.kind,x.statement,x.sourceUrl])) === sourceDigest, 'sources');
  const authority = await loadPaigeEvidenceAuthority(db, { tenantId, candidateId, row: record });
  need(checkScopedEvidence(record, { tenantId, candidateId, ...authority }).ok, 'evidence');
  const gate = await Q.canonicalQualificationForCandidate(db, { tenantId, candidateId, crm });
  need(gate.ok && gate.decision.id === id, 'qualification');
  const history = await db.query(`SELECT 1 FROM acquisition_mission_outbound_executions
    WHERE tenant_id='10' AND (prospect_id IN ($1,$2) OR lower(trim(payload->>'email'))=$3)
    UNION ALL SELECT 1 FROM email_events WHERE client_id=10 AND lower(trim(recipient_email))=$3
    AND event_type IN ('sent','delivered','hard_bounce','blocked','spam','complaint','unsubscribed') LIMIT 1`,
    [companyId,prospectId,email]);
  need(history.rowCount===0,'prior_activity');
  const item = { candidateId, companyId, prospectId, company: crm.company, email };
  need(!await new GovernedOutboundStore(db, tenantId).suppression(item), 'suppressed');
  need(require('../utils/replenishmentPaidVerification').replenishmentPaidVerificationGate(email, { clientId: 10 }).allowed, 'contact');
  need(require('../utils/emailVerificationFreshness').evaluateEmailVerificationFreshness(crm).code === 'verification_stale', 'not_stale');
  return item;
}

async function run(pool, id) {
  const { transaction } = require('../services/scoutBoundedAcquisitionBudget');
  const { assertResearchProviderAllowed, armed } = require('../utils/anchorResearchProviderPause');
  const { meteredBouncerEmailVerify, BOUNCER_VERIFY_URL } = require('../utils/bouncerSpend');
  const { reserveApiCall, settleApiCall } = require('../utils/apiSpendControl');
  const { mapBouncerResponse } = require('../utils/emailVerifier');
  const apiKey = process.env.BOUNCER_API_KEY;
  need(armed() && process.env.BOUNCER_ENABLED === 'true' && apiKey?.trim(), 'configuration');
  const { email, prospectId, companyId } = await transaction(pool, db => qualify(db,id));
  let reservation, dispatched = false;
  const spend = {
    async reserveApiCall(meta) {
      need(!reservation && meta.provider === 'bouncer' && String(meta.tenantId) === tenantId &&
        meta.operation === 'email.verify' && meta.requireRequestLimits === true, 'scope');
      reservation = await transaction(pool, async db => {
        await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [budgetScope]);
        const prior = await db.query(`SELECT id FROM api_usage_events WHERE provider='bouncer'
          AND tenant_id=10 AND usage->>'budgetScope'=$1 LIMIT 1`, [budgetScope]);
        need(!prior.rowCount, 'already_reserved');
        await qualify(db,id);
        const token = {};
        permits.add(token);
        try { assertResearchProviderAllowed('bouncer',tenantId,token); } finally { permits.delete(token); }
        return reserveApiCall({ ...meta, usage: { budgetScope,cycleId:id } }, { client:db, existingSchemaOnly:true });
      });
      return reservation;
    },
    async settleApiCall(key, outcome) {
      need(key && key === reservation, 'reservation');
      return settleApiCall(key, { ...outcome,usage:{ budgetScope,cycleId:id } }, { db:pool });
    },
  };
  const start = Date.now();
  const {response,raw} = await meteredBouncerEmailVerify({ tenantId,email,apiKey,spend,
    signal:AbortSignal.timeout(10000),
    async fetchImpl(url, opts) {
      const target = new URL(BOUNCER_VERIFY_URL);
      target.searchParams.set('email',email);
      need(!dispatched && reservation && url === target.href && opts.method === 'GET', 'transport');
      dispatched = true;
      await transaction(pool, async db => {
        await qualify(db,id);
        const check = await db.query(`SELECT u.id FROM api_usage_events u JOIN api_spend_policies p USING(provider)
          WHERE u.id=$1 AND u.provider='bouncer' AND u.tenant_id=10 AND u.status='reserved' AND p.paused=false
          AND u.usage->>'budgetScope'=$2 AND u.usage->>'cycleId'=$3`, [reservation,budgetScope,id]);
        need(armed() && check.rowCount===1,'reservation_changed');
      });
      return fetch(url,{...opts,redirect:'error'});
    },
  });
  const settled = await pool.query(`SELECT id FROM api_usage_events WHERE id=$1 AND status='ok'
    AND usage->>'budgetScope'=$2 AND usage->>'cycleId'=$3`, [reservation,budgetScope,id]);
  need(dispatched && settled.rowCount===1 && response.ok && raw?.email?.trim().toLowerCase()===email, 'uncertain');
  const result=mapBouncerResponse(raw);
  await pool.query(`INSERT INTO verifier_call_log(vendor,email,status,response_payload,duration_ms,prospect_id)
    VALUES('bouncer',$1,$2,$3,$4,$5)`,[email,result.status,raw,Date.now()-start,prospectId]);
  need(result.valid && result.status==='valid', 'not_deliverable');
  await transaction(pool,async db=>{
    await qualify(db,id);
    const updated=await db.query(`UPDATE prospects SET email_verified=true,email_status='valid',
      email_verification_method='bouncer',verified_at=now(),verifier_checked_at=now(),verifier_response=$1
      WHERE client_id=10 AND id=$2 AND company_id=$3 AND lower(trim(email))=$4 RETURNING *`,[raw,prospectId,companyId,email]);
    need(updated.rowCount===1 && require('../utils/emailVerificationFreshness')
      .evaluateEmailVerificationFreshness(updated.rows[0]).eligible,'freshness');
  });
  console.log(JSON.stringify({reservation, verification:'valid', sent:false}));
}

async function main() {
  const [id,sha,...extra]=process.argv.slice(2);
  need(!extra.length && /^acd_[a-f0-9]{40}$/.test(id) && /^[a-f0-9]{40}$/.test(sha) &&
    process.env.RENDER_GIT_COMMIT===sha && process.env.RENDER_SERVICE_ID==='srv-dbtgtp3bc2fs73f5ukr0' &&
    new URL(process.env.DATABASE_URL).pathname==='/pulseforge_production', 'runtime');
  const check = require('node:child_process').spawnSync(process.execPath,
    ['scripts/database/check-runtime.cjs','pulseforge_production',sha],{stdio:'inherit'});
  need(check.status===0,'control_drift');
  const pool=require('../db');
  try { await run(pool,id); } finally { await pool.end(); }
}
if(require.main===module) main().catch(e=>{
  console.error('STOP',e.stop||e.code||'uncertain','No retry.');
  process.exitCode=1;
});
