'use strict';

// Max exposes a prospect as the inventory candidate. Scout records the
// qualification under the original queue UUID. The committed handoff is the
// only bridge between them. This module reads receipts, never issues them.
const D = require('./acquisitionCandidateDecision');
const { hash } = require('./scoutBoundedAcquisitionBudget');
const admission = require('./scoutQueueAdmission');
const { loadPaigeEvidenceAuthority } = require('./paigeEvidenceAuthority');
const { checkScopedEvidence } = require('./paigeGovernancePolicy');
const { governedContactReason } = require('../utils/governedContactEligibility');
const { GovernedOutboundStore } = require('./governedOutboundStore');
const { loadOperatorReviews, recordKeys } = require('./scoutHistoricalEligibility');
const { parseCompletionState } = require('./scoutFacilityBuyerEvidenceCompletion');
const { appendQueueTerminalNote, buildTerminalPayload, parseNotesPayload } = require('../utils/scoutUnenrichedQueueHygiene');

const AUTO = 'scout_autonomous_';
const FIXED = 'scout_queue_';
const mismatch = 'qualification_identity_mismatch';
class Hold extends Error {}
function requireProof(ok, reason = mismatch) {
  if (!ok) throw new Hold(reason);
}
function single(rows) {
  requireProof(rows.length === 1);
  return rows[0];
}
function scoutRecord(d) {
  const policy = d?.record?.policyVersions;
  return policy?.scoutAutonomousAdmission || policy?.scoutQueueAdmission ||
    d?.record?.evidence?.some?.(e => e?.id?.startsWith?.('scout_source_'));
}

function verifyDecision(d, h, promoted) {
  const r = d.record;
  const company = promoted ? h.companyId : null;
  const prospect = promoted ? h.prospectId : null;
  requireProof(r && d.tenant_id === '10' && r.tenantId === d.tenant_id &&
    d.candidate_id === h.queueId && r.candidateId === h.queueId &&
    d.program_id === h.programId && r.programId === h.programId &&
    d.mission_id === h.missionId && r.missionId === h.missionId &&
    d.company_id === company && r.companyId === company &&
    d.prospect_id === prospect && r.prospectId === prospect &&
    d.disposition === 'pursue' && r.disposition === d.disposition &&
    d.evaluator_version === D.EVALUATOR_VERSION && +d.decided_at === Date.parse(r.decidedAt) &&
    D.recordHash(r) === d.record_hash && d.id === D.decisionId(r, d.record_hash));
}

async function readDecisions(db, h, admissionId) {
  // Include both keys and decisions attached to this CRM identity. Do not
  // break ties by timestamp or ignore a later hold filed under another key.
  const { rows } = await db.query(`SELECT * FROM acquisition_candidate_decisions WHERE tenant_id='10'
    AND (candidate_id=ANY($1::text[]) OR prospect_id=$2 OR (company_id=$3 AND prospect_id IS NULL)
      OR id=ANY($4::text[]))`, [[h.queueId,h.prospectId],h.prospectId,h.companyId,[admissionId,h.decisionId]]);
  const veto = rows.find(d => d.disposition !== 'pursue');
  if (veto) throw new Hold('disposition_' + veto.disposition);
  requireProof(rows.length === 2);
  const initial = single(rows.filter(d => d.id === admissionId));
  const decision = single(rows.filter(d => d.id === h.decisionId));
  verifyDecision(initial,h,false);
  verifyDecision(decision,h,true);
  // Autonomous admission records page order, while promotion reads by
  // source ID. Require a one-to-one match of complete evidence rows.
  const admitted = initial.record.evidence;
  const promoted = decision.record.evidence;
  requireProof(+decision.decided_at > +initial.decided_at && Array.isArray(admitted) &&
    Array.isArray(promoted) && admitted.length === promoted.length &&
    new Set(promoted.map(e => e?.id)).size === promoted.length &&
    admitted.every(e => e?.id && promoted.some(p => p?.id === e.id && hash(p) === hash(e))));
  return { initial, decision };
}

async function readSubject(db, h) {
  const { rows } = await db.query('SELECT * FROM scout_unenriched WHERE client_id=10 AND id::text=$1',[h.queueId]);
  const row = single(rows);
  requireProof(row.source === 'max_buffer_replenishment' && row.last_attempt_at &&
    typeof row.notes === 'string' && !parseCompletionState(row.notes).autonomousExhausted);
  // Only two writer outputs are valid. Restore the preimage in memory
  // and verify its admission hash and sources in verify() below.
  const parts = row.notes.split(' | queue_terminal: ');
  requireProof(parts.length === 2);
  const [notes, raw] = parts;
  const subject = {...row, notes, enrichment_attempts:0, last_attempt_at:null};
  let expected;
  if (row.enrichment_attempts === 1) {
    expected = {version:'queue-terminal-v1', reason:'promoted', prospectId:h.prospectId};
  } else {
    requireProof(row.enrichment_attempts === 3);
    let marker;
    try { marker = JSON.parse(raw); } catch { throw new Hold(mismatch); }
    const at = marker?.at;
    requireProof(typeof at === 'string' && Number.isFinite(Date.parse(at)) &&
      new Date(at).toISOString() === at);
    // The writer stamps the wall clock independently of the database's
    // transaction timestamp. Rebuild every other field from the bound row.
    expected = buildTerminalPayload(subject,'canonical_promotion',{at,prospectId:h.prospectId});
  }
  // Byte comparison rejects extra fields, repeated keys and trailing data.
  requireProof(row.notes === appendQueueTerminalNote(notes,expected));
  return subject;
}

async function readChain(db, handoff) {
  const h = handoff.payload;
  const autonomous = handoff.event_type === AUTO+'handoff';
  const prefix = autonomous ? AUTO : FIXED;
  const types = ['claim','promotion','handoff','outcome'];
  if (autonomous) types.push('admission');
  const { rows } = await db.query(`SELECT id,event_type,program_id,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type=ANY($1::text[]) AND
      (payload->>'fence'=$2 OR payload->>'queueId'=$3 OR payload->>'prospectId'=$4)`,
    [types.map(type => prefix+type),h.fence,h.queueId,h.prospectId]);
  requireProof(rows.length === types.length);
  const chain = {};
  for (const type of types) {
    const event = single(rows.filter(e => e.event_type === prefix+type));
    const id = autonomous ? hash([AUTO,type,h.authority,h.day,null])
      : hash([require('./scoutQueueWindow').lock,type,h.day]);
    requireProof(event.id === id && event.program_id === h.programId &&
      ['missionId','programId','day','release','authority','fence'].every(k => h[k] && h[k] === event.payload[k]));
    if (type !== 'claim' || !autonomous) requireProof(event.payload.queueId === h.queueId);
    if (!autonomous) requireProof(h.slot && event.payload.slot === h.slot && event.payload.index === h.index);
    if (['promotion','handoff','outcome'].includes(type))
      requireProof(['decisionId','admissionId','prospectId','companyId'].every(k => h[k] && h[k] === event.payload[k]));
    chain[type] = event.payload;
    if (type === 'admission') requireProof(event.id === h.admissionId);
  }
  const out = chain.outcome;
  requireProof(handoff.program_id === h.programId && h.approvalRef && h.destination === 'clean_inventory' &&
    out.reason === 'verified_internal_handoff' && out.halted === false && out.newPromotions === 1 &&
    out.netCleanInventoryDelta === 1 && out.replenishment?.status === 'replenished');
  return chain;
}

async function autonomousGrant(db, h, receipt, initial) {
  await require('./scoutAutonomousAuthority').verifyHistoricalScope(db,h);
  const grant = initial.record.policyVersions?.scoutAutonomousAdmission;
  requireProof(grant && hash(grant) === hash({
    authority:h.authority, fence:h.fence, queueHash:receipt.queueHash, evidenceHash:receipt.evidenceHash,
  }));
  // Verify the original attempt before relying on its Place and ticket
  // references for newer operator holds. Other candidates can share a fence.
  const identity = receipt.identity;
  requireProof(identity?.place && identity.candidateKey);
  const { rows } = await db.query(`SELECT payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND program_id=$1 AND event_type='scout_autonomous_candidate' AND id=$2`,
    [h.programId,hash([AUTO,'candidate',h.authority,h.day,identity.place])]);
  const attempt = single(rows).payload;
  requireProof(attempt?.missionId === h.missionId && attempt.programId === h.programId &&
    attempt.fence === h.fence && attempt.authority === h.authority &&
    attempt.identity && hash(attempt.identity) === hash(identity));
  return grant;
}

async function fixedGrant(db, h, subject, initial) {
  const grant = initial.record.policyVersions?.scoutQueueAdmission;
  requireProof(grant?.review && hash([grant.queueHash,initial.record_hash]) === h.slot);
  const { rows } = await db.query(`SELECT e.id,e.payload FROM acquisition_outbound_events e
    JOIN acquisition_outbound_programs p ON p.tenant_id=e.tenant_id AND p.id=e.program_id
    JOIN acquisition_missions m ON m.tenant_id=p.tenant_id AND m.id=p.source_mission_id
    WHERE e.tenant_id='10' AND e.program_id=$1 AND e.event_type='scout_admission_approved'
      AND e.payload->>'candidateId'=$2 AND p.mode='shadow' AND m.id=$3 AND m.client_id=10
      AND m.status !~* 'cancel|revok|paused|expired'
      AND NOT (m.payload ? 'revokedAt')`, [h.programId,h.queueId,h.missionId]);
  const audit = single(rows);
  requireProof(audit.id === grant.approvalRef);
  admission.verifyConsumedGrant(grant,subject,h,audit.payload,initial.id);
  return grant;
}

async function checkCurrentHolds(db, h, subject, identity) {
  const { rows } = await db.query(`SELECT p.*,c.name AS company_name,
      c.domain AS company_domain,c.website AS company_website
    FROM prospects p JOIN companies c ON c.client_id=p.client_id AND c.id=p.company_id
    WHERE p.client_id=10 AND p.id::text=$1 AND c.id::text=$2`, [h.prospectId,h.companyId]);
  const crm = single(rows);
  requireProof(!governedContactReason(crm, {tenantId:'10'}),'qualification_contact_hold');
  const store = new GovernedOutboundStore(db,'10');
  const suppression = await store.suppression({
    candidateId:h.prospectId, prospectId:h.prospectId, companyId:h.companyId,
    email:crm.email, company:crm.company_name, domain:crm.company_domain, website:crm.company_website,
  });
  requireProof(!suppression,'qualification_contact_hold');
  // Match the fixed-queue writer on schemas that predate agent_actions.
  if (!identity && !(await db.query("SELECT to_regclass('agent_actions') AS actions")).rows[0].actions) return;
  const reviews = await loadOperatorReviews(db);
  const keys = [identity?.place,identity?.candidateKey,h.queueId,h.slot,h.prospectId,h.companyId,
    ...recordKeys(parseNotesPayload(subject.notes,'discovery'))].filter(Boolean);
  requireProof(!reviews.matches(subject,keys),'qualification_review_hold');
}

async function verify(db, ids, handoff) {
  const h = handoff.payload;
  requireProof(h.queueId && h.queueId !== h.prospectId && [h.queueId,h.prospectId].includes(ids.candidateId) &&
    h.prospectId === ids.prospectId && h.companyId === ids.companyId &&
    ['missionId','programId','queueId','admissionId','decisionId'].every(key => ids[key] == null || ids[key] === h[key]));
  const chain = await readChain(db,handoff);
  const { initial, decision } = await readDecisions(db,h,chain.admission ? chain.admission.decisionId : h.admissionId);
  const subject = await readSubject(db,h);
  const grant = chain.admission ? await autonomousGrant(db,h,chain.admission,initial)
    : await fixedGrant(db,h,subject,initial);
  requireProof(grant.queueHash === hash(subject));
  await admission.verifyStoredSources(db,subject,initial.record,grant);
  const { evidence } = decision.record;
  admission.substantiveEvidence(evidence,subject);
  const scope = {tenantId:'10',candidateId:h.queueId};
  const authority = await loadPaigeEvidenceAuthority(db,{...scope,row:{evidence}});
  requireProof(checkScopedEvidence({evidence},{...scope,...authority}).ok,'insufficient_qualification_evidence');
  await checkCurrentHolds(db,h,subject,chain.admission?.identity);
  return {ok:true, decision, subject};
}

// null means genuinely outside this receipt model. A partial Scout chain
// returns a hold, even if the CRM record could pass an unrelated evaluator.
async function resolve(db, ids, latest) {
  const { candidateId, prospectId } = ids;
  const [schema] = (await db.query(`SELECT to_regclass('public.acquisition_outbound_events') AS events,
    to_regclass('public.acquisition_candidate_decisions') AS decisions`)).rows;
  if (!schema?.events && !schema?.decisions) return scoutRecord(latest) ? {ok:false,code:mismatch} : null;
  const keys = [candidateId,prospectId].filter(Boolean);
  const rows = schema.events ? (await db.query(`SELECT id,event_type,program_id,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type=ANY($1::text[]) AND
      (payload->>'queueId'=ANY($2::text[]) OR payload->>'prospectId'=ANY($2::text[])
       OR payload->>'candidateId'=ANY($2::text[]))`,
    [['scout_admission_approved',AUTO+'admission',...[AUTO,FIXED].flatMap(p =>
      ['promotion','handoff','outcome'].map(t => p+t))], keys])).rows : [];
  if (!rows.length) {
    if (ids.queueId != null || ids.admissionId != null || scoutRecord(latest)) return {ok:false,code:mismatch};
    if (schema.decisions) {
      const related = await db.query(`SELECT record FROM acquisition_candidate_decisions WHERE tenant_id='10'
        AND (prospect_id=ANY($1::text[]) OR candidate_id=ANY($1::text[]))`,[keys]);
      if (related.rows.some(scoutRecord)) return {ok:false,code:mismatch};
    }
    return null;
  }
  try {
    requireProof(schema.decisions);
    return await verify(db,ids,single(rows.filter(e => e.event_type.endsWith('_handoff'))));
  } catch (error) {
    if (error instanceof Hold) return {ok:false,code:error.message};
    if (error.code?.startsWith('scout_queue_')) return {ok:false,code:error.code};
    throw error;
  }
}

module.exports = {resolve};
