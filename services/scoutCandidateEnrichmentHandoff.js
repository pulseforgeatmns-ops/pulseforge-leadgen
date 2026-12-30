'use strict';

// SCOUT-P0-037: isolated governed adapters. Ports are supplied by the caller;
// importing this module cannot open a database, call a provider or activate CRM.
const { routeCandidate, POLICY_VERSION } = require('./scoutCandidateRouting');
const { premisesKey, VERSION: MATURITY_VERSION, sha256, canonical } = require('./scoutCandidateMaturity');
const { OWNERSHIP_KINDS } = require('./outboundInventory');
const { buildEnrichmentEligibilitySql } = require('../utils/scoutEnrichmentEligibility');
const { previewReconciliation, applyReconciliation } = require('./scoutResearchMission');

const TENANT = '10';
const RESTRICTIONS = Object.freeze(['no_crm_creation', 'no_preparation', 'no_outbound',
  'no_definitive_qualification_write']);
const OBJECTIVES = Object.freeze(['professional_role', 'business_contact_route', 'organization_affiliation',
  'premises_applicability', 'contact_verification', 'purchasing_responsibility']);
const PROFESSIONAL_ROLE = /\b(?:facilit(?:y|ies)|operations?|administrat(?:ion|or|ive)|procurement|purchasing|business|office|executive|director|manager|principal|superintendent|owner)\b/i;
const PRIVATE_PERSON_CONTEXT = /\b(?:patient|student|pupil|child|children|parent|guardian|family|families|medical record|school record)\b/i;
function deny(code) { throw Object.assign(new Error(`candidate_handoff:${code}`), { code }); }
function hash(value) { return sha256(JSON.stringify(canonical(value))); }
function same(a, b) { return String(a) === String(b); }
function routeRef(candidate, route) { return hash({ tenantId: TENANT, candidateId: Number(candidate.id),
  premisesKey: route.premisesKey, maturityRef: route.maturityAssessmentRef,
  policy: POLICY_VERSION, pathway: route.pathway, evidence: [...route.targetFitEvidenceRefs,
    ...route.triggerEvidenceRefs].sort() }); }
function assessEnrichmentEligibility({ candidate, records, ownership, reconciliation, queue, prospect,
  suppression, contactRestriction, policy, authority, currentRoutingRef }) {
  if (!candidate || !Array.isArray(records) || !same(candidate.tenant_id, TENANT)) deny('candidate_scope');
  const route = routeCandidate(candidate, records);
  const key = premisesKey(candidate);
  const ref = routeRef(candidate, route);
  const prerequisites = [];
  const conflicts = [];
  const supported = ['relationship_only', 'trigger_only', 'both'].includes(route.pathway)
    && route.maturityAssessmentCurrent && !route.conflictingEvidence.length;
  if (!supported) prerequisites.push('current_supported_maturity_and_routing');
  if (currentRoutingRef && currentRoutingRef !== ref) prerequisites.push('current_routing_assessment');
  if (route.conflictingEvidence.length) conflicts.push(...route.conflictingEvidence);
  if (!ownership || ownership.kind !== OWNERSHIP_KINDS.CLEAR) {
    prerequisites.push('verified_clear_ownership');
    if (ownership?.kind) conflicts.push(`ownership:${ownership.kind}`);
  }
  if (suppression !== false || contactRestriction !== false) prerequisites.push('suppression_and_contact_review');
  if (policy?.tenantId !== TENANT || policy?.routingPolicyVersion !== POLICY_VERSION || policy?.status !== 'allowed')
    prerequisites.push('current_enrichment_policy');
  if (reconciliation?.reconciledAt && !same(reconciliation.queueId, queue?.id))
    conflicts.push('reconciliation_queue_identity');
  if (queue && !reconciliation?.reconciledAt) conflicts.push('unlinked_enrichment_queue');
  if (prospect?.id) conflicts.push('existing_crm_prospect');
  if (queue?.eligibility !== 'eligible_now') prerequisites.push('existing_queue_enrichment_policy');
  if (!reconciliation?.reconciledAt) prerequisites.push('authorized_one_time_reconciliation');
  const authorization = validateAuthority(authority, 'enrichment', candidate, key, false);
  if (!authorization.valid) prerequisites.push('separate_enrichment_execution_authority');
  return { tenantId: TENANT, candidateId: Number(candidate.id), premisesKey: key,
    maturityAssessmentRef: route.maturityAssessmentRef, routingAssessmentRef: ref,
    maturityVersion: MATURITY_VERSION, routingPolicyVersion: POLICY_VERSION,
    targetFitEvidenceRefs: route.targetFitEvidenceRefs, triggerEvidenceRefs: route.triggerEvidenceRefs,
    triggerSourceRefs: route.triggerSourceRefs,
    pathway: route.pathway, enrichmentReviewEligible: supported && (!currentRoutingRef || currentRoutingRef === ref),
    outstandingPrerequisites: [...new Set(prerequisites)], reconciliationCompatibility:
      reconciliation?.reconciledAt ? conflicts.includes('reconciliation_queue_identity') ? 'identity_conflict' : 'already_reconciled'
        : 'requires_authorized_reconciliation', conflicts: [...new Set(conflicts)],
    executionAuthority: authorization.valid ? 'valid_separate_authority' : authorization.reason,
    executionPermitted: supported && prerequisites.length === 0 && conflicts.length === 0 && authorization.valid,
    existingQueuePolicyContract: buildEnrichmentEligibilitySql({ alias: 'u.' }),
    restrictions: RESTRICTIONS, purchasingAuthority: 'unresolved', cleaningScope: 'unresolved',
    buyingIntent: 'unverified', definitiveQualification: 'unchanged' };
}
function validateAuthority(authority, kind, candidate, key, throwOnFailure = true, now = new Date()) {
  let reason = null;
  if (!authority || authority.kind !== kind) reason = 'authority_missing_or_wrong_kind';
  else if (!same(authority.tenantId, TENANT) || !same(authority.candidateId, candidate.id)
    || authority.premisesKey !== key) reason = 'authority_scope';
  else if (authority.routingPolicyVersion !== POLICY_VERSION || authority.maturityVersion !== MATURITY_VERSION)
    reason = 'authority_policy';
  else if (!authority.executionRef || !authority.id || authority.consumed) reason = 'authority_identity_or_consumed';
  else if (!Number.isFinite(Date.parse(authority.expiresAt)) || Date.parse(authority.expiresAt) <= +now)
    reason = 'authority_expired';
  else if (kind === 'enrichment' && (!Array.isArray(authority.objectives) || !authority.objectives.length
    || authority.objectives.some(x => !OBJECTIVES.includes(x)) || !Array.isArray(authority.providers)
    || !authority.providers.length || !Array.isArray(authority.sourceTypes) || !authority.sourceTypes.length
    || !Number.isSafeInteger(authority.maxRequests) || authority.maxRequests < 1
    || !Number.isFinite(authority.maxSpendUsd) || authority.maxSpendUsd < 0
    || authority.providers.some(p => typeof authority.providerCostUsd?.[p] !== 'number'
      || !Number.isFinite(authority.providerCostUsd[p]) || authority.providerCostUsd[p] < 0
      || authority.providerCostUsd[p] > authority.maxSpendUsd))) reason = 'authority_bounds';
  if (reason && throwOnFailure) deny(reason);
  return { valid: !reason, reason: reason || 'valid' };
}
function validateAssessment(candidate, records, assessment, authority) {
  if (!Array.isArray(records)) deny('current_records_required');
  const current = routeCandidate(candidate, records);
  if (!assessment?.enrichmentReviewEligible || assessment.conflicts?.length
    || assessment.routingAssessmentRef !== authority.routingAssessmentRef
    || assessment.maturityAssessmentRef !== authority.maturityAssessmentRef
    || assessment.routingAssessmentRef !== routeRef(candidate, current)
    || !current.maturityAssessmentCurrent || current.conflictingEvidence.length)
    deny('stale_or_conflicted_assessment');
}
// The existing reconciliation plan is mission-wide. A candidate-scoped authority
// cannot be stretched to cover other candidates; refuse it before claiming.
async function executeReconciliation({ candidate, records, assessment, authority, missionId, pool,
  receiptStore, reconciliation = { previewReconciliation, applyReconciliation }, isolated = false }) {
  if (!isolated) deny('isolated_execution_only');
  const key = premisesKey(candidate);
  validateAuthority(authority, 'reconciliation', candidate, key);
  validateAssessment(candidate, records, assessment, authority);
  if (!pool || !receiptStore?.claim || !receiptStore?.append) deny('durable_ports_required');
  const plan = await reconciliation.previewReconciliation(pool, { researchMissionId: missionId });
  if (plan.blockers?.length) deny(`existing_reconciliation:${plan.blockers[0]}`);
  if (!same(authority.missionId, missionId) || authority.planHash !== plan.planHash
    || JSON.stringify(plan.candidateIds.map(String)) !== JSON.stringify([String(candidate.id)]))
    deny('mission_wide_reconciliation_scope');
  const receipt = { authorityId: authority.id, kind: 'reconciliation', tenantId: TENANT,
    candidateId: Number(candidate.id), premisesKey: key, planHash: plan.planHash,
    routingAssessmentRef: assessment.routingAssessmentRef, status: 'claimed' };
  if (!await receiptStore.claim(receipt)) deny('authority_consumed');
  try {
    const result = await reconciliation.applyReconciliation(pool, { researchMissionId: missionId,
      approvalRef: authority.executionRef, confirm: plan.planHash });
    await receiptStore.append(authority.id, { status: 'completed', result });
    return { ...receipt, status: 'completed', result };
  } catch (error) {
    await receiptStore.append(authority.id, { status: 'failed', code: error.code || 'reconciliation_failed' });
    throw error;
  }
}
function normalizeContactEvidence(candidate, key, finding) {
  if (!finding || !same(finding.tenantId, TENANT) || !same(finding.candidateId, candidate.id)
    || finding.premisesKey !== key || !finding.sourceRef || !Number.isFinite(Date.parse(finding.observedAt))
    || !finding.statement || !finding.sourceType) deny('contact_source_provenance');
  // Contact discovery is restricted to professional functions and business
  // routes. Facility fit never authorizes patient, student or family research.
  if (!finding.professionalRole || !PROFESSIONAL_ROLE.test(finding.professionalRole)
    || [finding.professionalRole, finding.statement, finding.contactIdentity, finding.contactRoute]
      .some(value => PRIVATE_PERSON_CONTEXT.test(String(value || '')))) deny('professional_contact_scope');
  if (finding.contactRoute) {
    const email = String(finding.contactRoute).trim().toLowerCase();
    const domain = String(candidate.domain || '').toLowerCase();
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) || email.split('@')[1] !== domain)
      deny('business_contact_route_required');
  }
  if (finding.confirmedPurchasingAuthority && finding.confirmedPurchasingAuthority !== 'unknown')
    deny('unsupported_purchasing_authority');
  if (['procurementRelationship','cleaningServiceScope','buyingIntent'].some(k =>
    finding[k] && finding[k] !== 'unknown')) deny('commercial_finding_requires_separate_evidence_review');
  return { tenantId: TENANT, candidateId: Number(candidate.id), premisesKey: key,
    contactIdentity: finding.contactIdentity || null, professionalRole: finding.professionalRole || null,
    organizationAffiliation: finding.organizationAffiliation || null,
    contactRoute: finding.postContactSuppression === 'clear' ? finding.contactRoute || null : null,
    postContactSuppression: finding.postContactSuppression || 'unverified',
    contactVerification: finding.contactVerification || 'unverified',
    potentialPurchasingResponsibility: finding.potentialPurchasingResponsibility || 'unknown',
    confirmedPurchasingAuthority: 'unknown', purchasingAuthorityEvidenceRef: null,
    procurementRelationship: 'unknown', cleaningServiceScope: 'unknown', buyingIntent: 'unknown',
    sourceRef: finding.sourceRef, sourceType: finding.sourceType, observedAt: finding.observedAt,
    statement: finding.statement };
}
async function executeEnrichment({ candidate, records, assessment, authority, queue, provider, receiptStore,
  suppressContact, now = new Date(), isolated = false }) {
  if (!isolated && provider?.boundToExisting !== true) deny('existing_provider_boundary_required');
  const key = premisesKey(candidate);
  validateAuthority(authority, 'enrichment', candidate, key, true, now);
  if (isolated && authority.maxSpendUsd !== 0) deny('isolated_zero_spend_required');
  if (String(authority.queueId || '') !== String(queue?.id || '')
    || authority.missionId !== candidate.research_mission_id) deny('authority_queue_or_mission_scope');
  validateAssessment(candidate, records, assessment, authority);
  if (!assessment.executionPermitted || !queue?.id || queue.eligibility !== 'eligible_now') deny('existing_enrichment_prerequisites');
  if (!provider?.request || !receiptStore?.claim || !receiptStore?.append || !receiptStore?.reserve)
    deny('durable_ports_required');
  if (!isolated && typeof suppressContact !== 'function') deny('post_contact_suppression_required');
  const receipt = { authorityId: authority.id, kind: 'enrichment', tenantId: TENANT,
    candidateId: Number(candidate.id), queueId: String(queue.id), premisesKey: key,
    requests: 0, spendUsd: 0, status: 'claimed' };
  if (!await receiptStore.claim(receipt)) deny('authority_consumed');
  try {
    const findings = [];
    for (const objective of authority.objectives) {
      if (receipt.requests >= authority.maxRequests) break;
      const request = { objective, provider: authority.providers[0], sourceType: authority.sourceTypes[0],
        requestNumber: receipt.requests + 1 };
      if (!await receiptStore.reserve(authority.id, request, authority.maxRequests, authority.maxSpendUsd))
        deny('request_or_spend_ceiling');
      await receiptStore.append(authority.id, { status: 'request_checkpoint', request });
      receipt.requests += 1; // ambiguous transport attempts remain consumed
      const response = await provider.request({ candidate, queue, request });
      if (!authority.providers.includes(response.provider) || !authority.sourceTypes.includes(response.sourceType)
        || !Number.isFinite(response.spendUsd) || response.spendUsd < 0
        || response.spendUsd > Number(authority.providerCostUsd?.[request.provider])
        || receipt.spendUsd + response.spendUsd > authority.maxSpendUsd) deny('provider_or_spend_bound');
      receipt.spendUsd += response.spendUsd;
      const normalized = [];
      for (const raw of response.findings || []) {
        if (String(raw.organizationAffiliation || '').trim().toLowerCase()
          !== String(candidate.company || '').trim().toLowerCase()) deny('organization_affiliation_required');
        const base = normalizeContactEvidence(candidate, key, { ...raw, postContactSuppression:'clear' });
        let suppression = 'unverified';
        if (base.contactRoute && suppressContact) {
          try { suppression = await suppressContact(base) || 'clear'; }
          catch (error) { suppression = error.code || 'suppression_unavailable'; }
        }
        normalized.push(normalizeContactEvidence(candidate, key, {
          ...raw, contactRoute: suppression === 'clear' ? base.contactRoute : null,
          postContactSuppression:suppression,
        }));
      }
      findings.push(...normalized);
      await receiptStore.append(authority.id, { status: 'response', request,
        spendUsd: receipt.spendUsd, findings: normalized });
      if (request.provider === 'monid' && response.stop === true) break;
    }
    await receiptStore.append(authority.id, { status: 'completed', requests: receipt.requests,
      spendUsd: receipt.spendUsd });
    return { ...receipt, status: 'completed', findings, restrictions: RESTRICTIONS };
  } catch (error) {
    await receiptStore.append(authority.id, { status: 'failed', code: error.code || 'enrichment_failed',
      requests: receipt.requests, spendUsd: receipt.spendUsd });
    throw error;
  }
}
function buildHandoff({ candidate, assessment, contactEvidence = [], reconciliation, suppression,
  contactRestriction, triggerEvidence = [] }) {
  if (!candidate || !assessment || !same(candidate.tenant_id, TENANT)
    || assessment.candidateId !== Number(candidate.id) || assessment.premisesKey !== premisesKey(candidate))
    deny('handoff_scope');
  if (!assessment.enrichmentReviewEligible || assessment.conflicts?.length) deny('handoff_assessment');
  const contacts = contactEvidence.map(x => normalizeContactEvidence(candidate, assessment.premisesKey, x));
  return { tenantId: TENANT, researchCandidateId: Number(candidate.id), researchMissionId: candidate.research_mission_id,
    reconciledQueueId: reconciliation?.queueId || null, crmProspectId: null, premisesKey: assessment.premisesKey,
    maturityAssessmentRef: assessment.maturityAssessmentRef, routingAssessmentRef: assessment.routingAssessmentRef,
    maturityVersion: MATURITY_VERSION, routingPolicyVersion: POLICY_VERSION,
    pathway: assessment.pathway, targetFitEvidenceRefs: assessment.targetFitEvidenceRefs,
    triggerEvidenceRefs: assessment.triggerEvidenceRefs, contactEvidence: contacts, triggerEvidence,
    verifiedFacts: contacts.map(x => ({ statement: x.statement, sourceRef: x.sourceRef, observedAt: x.observedAt })),
    unresolvedPurchasingQuestions: ['confirmed_purchasing_authority', 'procurement_relationship',
      'cleaning_service_scope', 'buying_intent'], suppression, contactRestriction,
    sourceRefs: [...new Set(contacts.map(x => x.sourceRef).concat(triggerEvidence.map(x => x.sourceRef),
      assessment.triggerSourceRefs || []).filter(Boolean))],
    executionRestrictions: [...RESTRICTIONS, 'crm_authority_required', 'preparation_authority_required',
      'outbound_authority_required'], definitiveQualification: 'unchanged', activation: 'none' };
}
module.exports = { assessEnrichmentEligibility, validateAuthority, executeReconciliation,
  executeEnrichment, normalizeContactEvidence, buildHandoff, routeRef, OBJECTIVES, RESTRICTIONS };
