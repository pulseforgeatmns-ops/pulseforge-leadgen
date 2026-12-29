'use strict';

const { isDeepStrictEqual } = require('node:util');
const { latestDecision, recordHash } = require('./acquisitionCandidateDecision');
const { need, reviewFor } = require('./anchorV3');
const { verifiedRecord } = require('./paigeEvidenceAuthority');

// The shared qualifier projects away both CRM keys. Only the original verified
// statement can supply them. Never edit a saved decision or infer a missing key
// from a rank, even when the candidate happens to be the prospect.
async function bindEvidence(pool, review, evidence) {
  const { candidateId, prospectId, companyId } = review;
  const code = 'anchor_v3_crm_evidence';
  need(Array.isArray(evidence) && evidence.length && prospectId && companyId && candidateId, code);
  const ids = evidence.map(e => e?.id);
  need(ids.every(id => typeof id === 'string' && id.trim() && id === id.trim())
    && new Set(ids).size === ids.length, code);
  const { rows } = await pool.query(
    'SELECT id, tenant_id, body, metadata FROM knowledge_evidence WHERE tenant_id=$1 AND id=ANY($2::text[])',
    ['10', ids]);
  const sources = new Map(rows.map(row => [row.id, row]));
  need(rows.length === ids.length && sources.size === ids.length, code);
  const claims = { tenantId: '10', tenant_id: '10', candidateId, candidate_id: candidateId,
    prospectId, prospect_id: prospectId, companyId, company_id: companyId };
  function consistent(obj) {
    return Object.entries(claims).every(([key, value]) => !Object.hasOwn(obj, key) || obj[key] === value);
  }
  return evidence.map(e => {
    const source = sources.get(e.id);
    const body = source && verifiedRecord(source, '10', candidateId)?.body;
    need(body && body.prospectId === prospectId && body.companyId === companyId
      && e.candidateId === candidateId && typeof e.statement === 'string' && e.statement.trim()
      && e.statement === body.statement && Object.hasOwn(e, 'prospectId') === Object.hasOwn(e, 'companyId')
      && [e, body, source.metadata, e.provenance, body.provenance].filter(Boolean).every(consistent), code);
    return { ...e, prospectId: body.prospectId, companyId: body.companyId };
  });
}

function reviewedContact(mission, companyId) {
  const prep = mission.crmPreparation;
  const admissions = prep?.admissions;
  const reviews = mission.structuredMission?.anchorV3Reviews;
  need(String(mission.tenantId) === '10' && String(mission.clientId ?? '10') === '10'
    && prep?.preparationOnly === true && prep.providerCalls === 0
    && Array.isArray(admissions) && Array.isArray(reviews) && companyId, 'anchor_v3_crm_scope');
  const matching = admissions.filter(a => a.companyId === companyId);
  const choices = reviews.filter(r => r.companyId === companyId);
  need(matching.length === 1 && choices.length === 1, 'anchor_v3_crm_ambiguous');
  const contact = matching[0];
  const review = reviewFor(mission, choices[0].candidateId, contact.prospectId, companyId);
  need(review && [companyId, contact.prospectId].includes(review.candidateId)
    && review.email && review.email === contact.recipientEmail
    && admissions.filter(a => a.prospectId === contact.prospectId || a.recipientEmail === review.email).length === 1,
    'anchor_v3_crm_identity');
  return review;
}

// Ranking projects a company, not a person. Recover the exact reviewed decision,
// never a domain match, another employee or free text from the ranking payload.
// The caller still runs normal qualification, including authoritative source checks.
async function bindPriorities(pool, mission, payload) {
  const priorities = [];
  const seen = new Set();
  for (const row of payload.priorities) {
    const review = reviewedContact(mission, row.companyId);
    const { candidateId, companyId, prospectId } = review;
    need(!seen.has(companyId) && row.id === companyId
      && [companyId, candidateId].includes(row.candidateId)
      && (row.prospectId == null || row.prospectId === prospectId), 'anchor_v3_crm_rank');
    seen.add(companyId);
    need(Date.parse(review.validUntil) > Date.now(), 'anchor_v3_crm_review_expired');
    const decision = await latestDecision(pool, { tenantId: '10', candidateId });
    const record = decision?.record;
    need(record && decision.tenant_id === '10' && record.tenantId === '10'
      && decision.candidate_id === candidateId && record.candidateId === candidateId
      && decision.company_id === companyId && record.companyId === companyId
      && decision.prospect_id === prospectId && record.prospectId === prospectId
      && decision.mission_id === record.missionId && record.missionId
      && [mission.id, mission.orchestrationMissionId].includes(record.missionId)
      && decision.disposition === 'pursue' && record.disposition === 'pursue'
      && !record.disqualifiers?.length && decision.record_hash === recordHash(record)
      && isDeepStrictEqual(record.facilityContext?.anchorV3, review),
      'anchor_v3_crm_decision');
    const evidence = await bindEvidence(pool, review, record.evidence);
    priorities.push({ ...row, candidateId, prospectId, companyId,
      evidence, vertical: record.facilityContext.vertical,
      facilityBuyer: record.facilityContext.facilityBuyer === true,
      rationale: record.targetingRationale, targetingRationale: record.targetingRationale });
  }
  need(priorities.length > 0 && priorities.length === mission.crmPreparation.admissions.length,
    'anchor_v3_crm_incomplete');
  return { ...payload, priorities };
}

// Lookups can run before CRM data has loaded. Never project a discovery
// address or fall back to another employee of the same company.
function reviewedEmail(review, crmByProspectId) {
  if (!crmByProspectId) return null;
  const row = crmByProspectId instanceof Map
    ? crmByProspectId.get(review.prospectId) : crmByProspectId[review.prospectId];
  const { projectableEmailFromCrmRecord } = require('../packages/max/workspace/MissionBoundCrmResolver');
  need(row && String(row.client_id) === '10' && String(row.prospect_id || row.id) === review.prospectId
    && String(row.company_id) === review.companyId && row.ao_outreach_review_required === false
    && projectableEmailFromCrmRecord(row) === review.email, 'anchor_v3_crm_recipient');
  return review.email;
}

module.exports = { bindEvidence, bindPriorities, reviewedContact, reviewedEmail };
