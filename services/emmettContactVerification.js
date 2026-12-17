'use strict';

// SPEC-117. Manual, verification-only admission. Never enters a Scout budget,
// invokes enrichment, prepares copy, or grants an outbound capability.
const { hash, fail } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { GovernedOutboundStore } = require('./governedOutboundStore');
const { assertGovernedEnvelopeOperator } = require('./governedEnvelopeOperatorAuth');
const { authorizeObjectiveAdmission } = require('./maxReliability/objectiveAdmissionAuthorization');
const { RECOVERY_LOCK_KEY } = require('./anchorEmailQuarantine');
const { uncertaintyState } = require('./anchorEmailRecoveryIntegration');
const { getResearchBudgetScope } = require('./anchorTriggerEventResearchBudget');
const { hasResearchProviderScope, assertPilotPaidResearchAllowed } = require('../utils/anchorResearchProviderPause');
const { governedContactReason } = require('../utils/governedContactEligibility');
const { replenishmentPaidVerificationGate } = require('../utils/replenishmentPaidVerification');
const { evaluateEmailVerificationFreshness } = require('../utils/emailVerificationFreshness');
const { recordHash } = require('./acquisitionCandidateDecision');
const { canonicalQualificationForCandidate } = require('./acquisitionFacilityBuyerQualification');
const { loadPaigeEvidenceAuthority } = require('./paigeEvidenceAuthority');
const { checkScopedEvidence } = require('./paigeGovernancePolicy');
const { meteredBouncerEmailVerify, BOUNCER_VERIFY_URL } = require('../utils/bouncerSpend');
const { mapBouncerResponse } = require('../utils/emailVerifier');
const { reserveApiCall, settleApiCall, ApiSpendError } = require('../utils/apiSpendControl');
const { transaction } = require('./scoutBoundedAcquisitionBudget');

const tenantId = '10';
const scope = 'emmett_p0_contact_verification_v1';
// This canary gets one slot across approval rotations, restarts and releases.
const claimId = hash([tenantId, scope, 'claim']);
const disabled = key => !Object.hasOwn(process.env, key) || process.env[key] === 'false';
const text = s => typeof s === 'string' && !!s && s === s.trim() && !/[\x00-\x1f\x7f]/.test(s);
function gate(ok, reason) {
  if (!ok) fail('emmett_verify_' + reason);
}
function exact(obj, keys) {
  const expected = keys.split(' ');
  return obj && typeof obj === 'object' && !Array.isArray(obj) &&
    expected.length === Object.keys(obj).length && expected.every(k => Object.hasOwn(obj,k));
}
function subject(input) {
  gate(exact(input, 'tenantId email firstName lastName company') && input.tenantId === tenantId &&
    Object.values(input).every(text) && input.email === input.email.toLowerCase(), 'subject');
  return Object.freeze({ ...input });
}
function authority() {
  const e = process.env;
  let a;
  try { a = JSON.parse(e.EMMETT_CONTACT_VERIFICATION_AUTHORITY); } catch { fail('emmett_verify_authority'); }
  gate(exact(a, 'tenantId release operation binding approvalRef operatorId maxCredits validFrom expiresAt') &&
    a.tenantId === tenantId && a.operation === scope && a.maxCredits === 1 &&
    text(a.release) && /^[0-9a-f]{40}$/.test(a.release) && a.release === e.RENDER_GIT_COMMIT &&
    text(a.binding) && /^[0-9a-f]{64}$/.test(a.binding) && text(a.approvalRef) &&
    Number.isSafeInteger(a.operatorId) && a.operatorId > 0 &&
    [a.validFrom, a.expiresAt].every(t => text(t) && Number.isFinite(Date.parse(t)) &&
      new Date(t).toISOString() === t) && a.validFrom < a.expiresAt, 'authority');
  return Object.freeze(a);
}
function controls() {
  const e = process.env;
  gate(e.ANCHOR_RESEARCH_PROVIDERS_PAUSED === 'true' && e.PF_DISABLE_BACKGROUND_WORKERS === '1' &&
    ['SCOUT_P0_QUEUE_ENABLED','EMMETT_AUTOSEND_ENABLED','ANCHOR_GOVERNED_PREPARATION_ENABLED',
      'ANCHOR_GOVERNED_OUTBOUND_ENABLED','ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED',
      'GOVERNED_OUTBOUND_EXECUTION_CLOCK_ENABLED','ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED',
      'ANCHOR_EMAIL_RECOVERY_MAINTENANCE'].every(disabled) &&
    !hasResearchProviderScope() && !getResearchBudgetScope(), 'isolation');
  assertPilotPaidResearchAllowed('bouncer', tenantId);
}
async function admitted(db, a) {
  controls();
  gate(hash(authority()) === hash(a), 'authority_changed');
  gate(process.env.BOUNCER_ENABLED === 'true' && process.env.BOUNCER_API_KEY?.trim(), 'provider_disabled');
  const { rows: [r] } = await db.query(
    'SELECT clock_timestamp() >= $1::timestamptz AND clock_timestamp() < $2::timestamptz AS active',
    [a.validFrom, a.expiresAt]);
  gate(r.active, 'outside_window');
}

async function qualify(db, s, lock) {
  const { rows } = await db.query(`SELECT p.*, co.name company_name, co.domain company_domain,
      co.website company_website FROM prospects p JOIN companies co
      ON co.client_id=p.client_id AND co.id=p.company_id
      JOIN clients t ON t.id=p.client_id AND t.active AND t.autosend_enabled=false
      WHERE p.client_id=10 AND lower(trim(p.email))=$1 ${lock ? 'FOR UPDATE OF p,co FOR SHARE OF t' : ''}`, [s.email]);
  const x = rows[0];
  gate(rows.length === 1 && x.first_name === s.firstName && x.last_name === s.lastName &&
    x.company_name === s.company && x.do_not_contact === false && !x.assigned_ao_id && !x.closer_id, 'identity');
  gate(!x.last_contacted_at && !x.last_reply_at && !governedContactReason(x, { tenantId }) &&
    replenishmentPaidVerificationGate(s.email, { clientId:10 }).allowed, 'contact');
  const prospectId = String(x.id), companyId = String(x.company_id);
  const { rows:[d] } = await db.query(`SELECT * FROM acquisition_candidate_decisions
    WHERE tenant_id='10' AND prospect_id=$1 AND company_id=$2
    ORDER BY decided_at DESC,id DESC LIMIT 1`,[prospectId, companyId]);
  gate(d?.disposition === 'pursue' && text(d.candidate_id) && d.record?.tenantId === tenantId &&
    d.record.disposition === 'pursue' && d.record.candidateId === d.candidate_id &&
    d.record.prospectId === prospectId && d.record.companyId === companyId &&
    recordHash(d.record) === d.record_hash, 'qualification');
  const candidateId = d.candidate_id;
  gate(!(await db.query(`SELECT 1 FROM acquisition_candidate_decisions
    WHERE tenant_id='10' AND (candidate_id=$1 OR prospect_id=$3) AND id<>$2 AND decided_at >=
    (SELECT decided_at FROM acquisition_candidate_decisions WHERE id=$2 AND tenant_id='10') LIMIT 1`,
  [candidateId,d.id,prospectId])).rowCount, 'conflicting_decision');
  // Require the same latest decision by candidate as by exact CRM identity.
  // Missing decisions must never enter historical requalification from here.
  const result = await canonicalQualificationForCandidate(db, { tenantId, candidateId, crm:x });
  gate(result.ok && result.decision.id === d.id, 'qualification');
  const row = { candidateId, evidence:d.record.evidence };
  const verified = await loadPaigeEvidenceAuthority(db, { tenantId, candidateId, row });
  gate(checkScopedEvidence(row, { tenantId, candidateId, ...verified }).ok, 'evidence');
  const state = await uncertaintyState(db, tenantId);
  gate(state?.recovery_mode === 'retired' && state.blocking_uncertain === 0, 'containment');
  const hold = await new GovernedOutboundStore(db, tenantId).suppression({
    candidateId, prospectId, companyId, email:s.email, company:x.company_name, domain:x.company_domain,
  });
  gate(!hold, 'suppression');
  // The shared history check uses the candidate key. A CRM UUID may differ.
  gate(!(await db.query(`SELECT 1 FROM acquisition_mission_outbound_executions
    WHERE tenant_id='10' AND prospect_id=$1 AND status IN ('attempted','sent','failed') LIMIT 1`,
  [prospectId])).rowCount, 'prior_attempt');
  const now = (await db.query('SELECT clock_timestamp() AS at')).rows[0].at;
  const freshness = evaluateEmailVerificationFreshness(x, { now:+now });
  gate(freshness.code === 'verification_stale', 'stale_verification_required');
  const binding = hash([scope, s, prospectId, companyId, candidateId, d.id, d.record_hash, freshness.verifiedAt]);
  return { binding, prospectId, companyId, candidateId };
}

async function unused(db) {
  const prior = await db.query(`SELECT 1 FROM acquisition_outbound_events WHERE id=$1
    UNION ALL SELECT 1 FROM api_usage_events WHERE tenant_id=10 AND usage->>'budgetScope'=$2`, [claimId,scope]);
  gate(prior.rowCount === 0, 'already_reserved');
}
async function plan(pool, input) {
  const s = subject(input);
  controls();
  const db = await pool.connect();
  try {
    await db.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await db.query("SET LOCAL statement_timeout='15s'; SET LOCAL lock_timeout='2s'");
    await unused(db);
    const { binding } = await qualify(db,s,false);
    return { operation:scope, tenantId, binding, maxCredits:1, applied:false };
  } finally {
    try { await db.query('ROLLBACK'); } finally { db.release(); }
  }
}
async function validate(db, a, s) {
  await admitted(db,a);
  await db.query('SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))',[RECOVERY_LOCK_KEY]);
  const { rows:[user] } = await db.query('SELECT role FROM users WHERE id=$1 AND client_id=10 AND active FOR SHARE',[a.operatorId]);
  const actor = { id:a.operatorId, authorizedTenantId:tenantId, role:user?.role };
  const store = new GovernedOutboundStore(db,tenantId);
  await assertGovernedEnvelopeOperator(db,store,actor);
  gate((await authorizeObjectiveAdmission(db,actor,tenantId)).authorized, 'operator');
  const current = await qualify(db,s,true);
  gate(current.binding === a.binding, 'binding');
  return current;
}
async function receipt(db, kind, data) {
  const id = kind === 'claim' ? claimId : hash([tenantId,scope,kind]);
  const r = await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
    VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING`, [id, 'emmett_verification_'+kind, data]);
  gate(r.rowCount === 1, 'already_reserved');
}

async function execute(pool, input, confirm) {
  const s = subject(input), a = authority();
  gate(a.binding === confirm, 'confirmation');
  let reservation, crossed = false, outcome, policy;
  const usage = { budgetScope:scope, cycleId:claimId, targetingHash:a.binding, creditsReserved:1 };
  const spend = {
    ApiSpendError,
    async reserveApiCall(meta) {
      gate(!reservation && meta.provider === 'bouncer' && meta.operation === 'email.verify' &&
        meta.tenantId === tenantId && meta.requireRequestLimits === true, 'provider');
      reservation = await transaction(pool, async db => {
        await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',[claimId]);
        await unused(db);
        await validate(db,a,s);
        const id = await reserveApiCall({ ...meta, agentName:'emmett', usage }, { client:db, existingSchemaOnly:true });
        policy = (await db.query("SELECT to_jsonb(p) AS policy FROM api_spend_policies p WHERE provider='bouncer' FOR SHARE")).rows[0]?.policy;
        gate(policy && policy.paused === false, 'policy');
        await receipt(db,'claim',{ approval:a, reservationId:id });
        await admitted(db,a);
        return id;
      });
      return reservation;
    },
    // The adapter normally settles on HTTP status alone. Defer that write until
    // the response identity and verdict are checked, then commit all evidence together.
    async settleApiCall(id, value) {
      gate(id === reservation && !outcome, 'settlement');
      outcome = value;
    },
  };

  controls();
  let raw, response, dispatchAt;
  try {
    ({ raw, response } = await meteredBouncerEmailVerify({
      email:s.email, tenantId, apiKey:process.env.BOUNCER_API_KEY, spend,
      fetchImpl:async (url, options) => {
        const expected = new URL(BOUNCER_VERIFY_URL);
        expected.searchParams.set('email',s.email);
        gate(!crossed && reservation && url === expected.href && options.method === 'GET', 'transport');
        dispatchAt = await transaction(pool, async db => {
          await validate(db,a,s);
          const r = await db.query(`SELECT u.id FROM api_usage_events u JOIN api_spend_policies p USING(provider)
            WHERE u.id=$1 AND u.tenant_id=10 AND u.provider='bouncer' AND u.status='reserved'
            AND u.usage=$2::jsonb AND NOT p.paused AND to_jsonb(p)=$3::jsonb FOR SHARE OF p,u`,[reservation,usage,policy]);
          gate(r.rowCount === 1, 'reservation');
          await admitted(db,a);
          return (await db.query('SELECT clock_timestamp() AS at')).rows[0].at;
        });
        controls();
        gate(process.env.BOUNCER_ENABLED === 'true' && options.headers['x-api-key'] === process.env.BOUNCER_API_KEY &&
          hash(authority()) === hash(a) && +dispatchAt < Date.parse(a.expiresAt) &&
          Date.now() < Date.parse(a.expiresAt), 'expired');
        crossed = true;
        return fetch(url, { ...options, redirect:'error', signal:AbortSignal.timeout(5000) });
      },
    }));
  } catch (error) {
    if (!reservation) throw error;
  }
  const bound = crossed && response?.status === 200 && response.ok && outcome?.status === 'ok' &&
    typeof raw?.status === 'string' &&
    typeof raw?.email === 'string' && raw.email.trim().toLowerCase() === s.email;
  const verdict = bound ? mapBouncerResponse(raw) : null;
  const known = verdict && verdict.status !== 'unknown';
  const status = !crossed ? 'error' : known ? 'ok' : 'uncertain';
  return transaction(pool, async db => {
    gate(await settleApiCall(reservation,{status, httpStatus:outcome?.httpStatus, usage},{db}), 'settlement');
    let result = !crossed ? 'stopped' : !known ? 'uncertain' : 'rejected';
    if (known) {
      const {prospectId, companyId} = await validate(db,a,s);
      await db.query(`INSERT INTO verifier_call_log(vendor,email,status,response_payload,prospect_id,called_at)
        VALUES('bouncer',$1,$2,$3,$4,$5)`,[s.email,verdict.status,raw,prospectId,dispatchAt]);
      if (verdict.valid) {
        const updated = await db.query(`UPDATE prospects SET email_verified=true,email_status='valid',
          email_verification_method='bouncer',verified_at=$4,verifier_checked_at=$4,verifier_response=$5,
          acquisition_metadata=COALESCE(acquisition_metadata,'{}'::jsonb) || $6::jsonb
          WHERE client_id=10 AND id=$1 AND company_id=$2 AND lower(trim(email))=$3 RETURNING *`,
        [prospectId,companyId,s.email,dispatchAt,raw,{email_verification_provider:'bouncer',bouncer_verified_at:dispatchAt}]);
        gate(updated.rowCount === 1 && evaluateEmailVerificationFreshness(updated.rows[0],{now:+dispatchAt}).eligible,'write');
        result = 'verified';
      }
    }
    const data = { reservationId:reservation, status:result, retryAllowed:false };
    await receipt(db,'outcome',data);
    return data;
  });
}

module.exports = { plan, execute };
