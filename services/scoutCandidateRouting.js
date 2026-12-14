'use strict';

// SCOUT-P0-036: advisory routing only. No provider, queue, CRM or outbound port.
const { evaluateCandidate, normalizedAddress, premisesKey, researchFacilityId, VERSION: MATURITY_VERSION } =
  require('./scoutCandidateMaturity');
const { makeRecord } = require('./scoutCandidateMaturityImport');
const { ANCHOR_FACILITY_TIERS } = require('../config/anchorFacilityTiers');
const TARGETING = require('../config/anchorTriggerEventTargeting');
const { buildTargetingStrategy } = require('./anchorTriggerEventMissionRevision');
const { qualifyTriggerEventCandidate } = require('./anchorTriggerEventQualification');
const { canonicalBuyerKey } = require('./anchorTriggerEventObservation');
const { createAllocator } = require('./anchorTriggerEventAllocation');

const POLICY_VERSION = `anchor-candidate-routing-v1:${TARGETING.TARGETING_VERSION}:${ANCHOR_FACILITY_TIERS.version}`;
const TARGETING_STRATEGY = buildTargetingStrategy();
const CATEGORIES = new Set(Object.keys(ANCHOR_FACILITY_TIERS.tierByCategory));
const EXCLUDED = new Set(TARGETING.EXCLUDED_SEGMENTS);
const FACILITY_TERMS = Object.freeze({
  early_learning: /\b(?:preschool|daycare|child care|early learning)\b/i,
  school: /\bschool\b/i, campus: /\bcampus\b/i,
  property_manager: /\b(?:property|facilities)\b/i,
  manufacturer: /\b(?:factory|manufacturing plant|manufacturer)\b/i,
  warehouse: /\b(?:warehouse|distribution center)\b/i,
  dealership: /\bdealership\b/i, medical: /\b(?:medical center|health center|clinic|primary care)\b/i,
  commercial_office: /\b(?:commercial office|office building)\b/i,
  restaurant: /\b(?:restaurant|dining area|front.of.house)\b/i,
});
const RESTRICTIONS = Object.freeze(['no_reconciliation', 'no_enrichment_execution', 'no_crm_creation',
  'no_preparation', 'no_outbound', 'no_definitive_qualification_write']);
function deny(reason) { throw Object.assign(new Error(`candidate_routing:${reason}`), { code: reason }); }
function cleanId(value) { const n = Number(value); return Number.isSafeInteger(n) && n > 0 ? n : null; }
function timestamp(value) { const n = Date.parse(value); return Number.isFinite(n) ? n : null; }
function sameSourceInstant(a, b) { return timestamp(a) !== null && timestamp(a) === timestamp(b); }
function activeEvidence(records) {
  const superseded = new Set(records.filter(r => r.kind === 'evidence' && r.payload?.resolution === 'supersedes')
    .flatMap(r => r.conflict_record_ids || []));
  return records.filter(r => r.kind !== 'evidence' || !superseded.has(r.id));
}
function street(candidate) { return normalizedAddress(String(candidate.location || '').split(',')[0]); }
function applicableToPremises(candidate, facts) {
  const address = street(candidate);
  return Boolean(address && Array.isArray(facts) && facts.some(f => normalizedAddress(f).includes(address)));
}
function sameCity(candidate, facilityLocation) {
  const matched = String(candidate.location || '').match(/,\s*([^,]+),\s*NH\b/i);
  return Boolean(matched && `${matched[1].trim()}, NH`.toLowerCase() === String(facilityLocation || '').toLowerCase());
}
function verifiedOrganizationLink(records, organizationName, key) {
  return records.find(r => r.kind === 'evidence' && r.dimension === 'organization_relationship'
    && r.finding === 'supported' && (!(r.conflict_record_ids || []).length || r.payload?.resolution === 'supersedes')
    && r.source_ref && timestamp(r.source_observed_at) !== null
    && (r.payload?.applicablePremises || []).includes(key)
    && canonicalBuyerKey(r.payload?.organizationName) === canonicalBuyerKey(organizationName));
}
function triggerType(category, channel) {
  if (category !== TARGETING.TRIGGER_CATEGORIES.active_purchasing_or_renewal) return 'operational_trigger';
  return channel === 'government_procurement' ? 'confirmed_cleaning_procurement' : 'purchasing_clue';
}
function assessTrigger(candidate, maturity, records, record) {
  const trigger = record.payload?.triggerCandidate;
  const key = maturity.premisesKey;
  if (!trigger || record.kind !== 'evidence' || record.dimension !== 'trigger_event'
    || record.finding !== 'supported' || ((record.conflict_record_ids || []).length
      && record.payload?.resolution !== 'supersedes')
    || record.tenant_id !== '10' || cleanId(record.research_candidate_id) !== cleanId(candidate.id)
    || record.premises_key !== key || cleanId(trigger.candidateId) !== cleanId(candidate.id)
    || trigger.premisesKey !== key || !(trigger.applicablePremises || []).includes(key))
    return { supported: false, reason: 'trigger_candidate_or_premises_scope' };
  if (!record.source_ref || !record.source_observed_at || timestamp(record.source_observed_at) === null
    || trigger.evidenceUrl !== record.source_ref || !sameSourceInstant(trigger.observedAt, record.source_observed_at)
    || trigger.sourceInvestigation?.status !== 'retrieved'
    || trigger.sourceInvestigation?.evidenceAuthority !== 'source_page_excerpt'
    || trigger.sourceInvestigation?.finalUrl !== record.source_ref)
    return { supported: false, reason: 'trigger_source_provenance' };
  let url;
  try { url = new URL(record.source_ref); } catch { return { supported: false, reason: 'trigger_source_url' }; }
  if (url.protocol !== 'https:') return { supported: false, reason: 'trigger_source_url' };
  if (!applicableToPremises(candidate, trigger.observedFacts) || !sameCity(candidate, trigger.facilityLocation))
    return { supported: false, reason: 'trigger_exact_premises_not_verified' };
  const categoryEvidence = records.filter(r => r.kind === 'evidence' && r.dimension === 'facility_category'
    && r.finding === 'supported' && (!(r.conflict_record_ids || []).length
      || r.payload?.resolution === 'supersedes') && r.payload?.category === trigger.vertical);
  if (!categoryEvidence.length) return { supported: false, reason: 'trigger_facility_category_unverified' };
  if ([TARGETING.TRIGGER_CATEGORIES.opening_or_expansion,
    TARGETING.TRIGGER_CATEGORIES.construction_turnover_or_occupancy].includes(trigger.primaryTriggerCategory)
    && !trigger.observedFacts.some(fact => FACILITY_TERMS[trigger.vertical]?.test(fact)))
    return { supported: false, reason: 'trigger_facility_category_not_in_source' };
  if (trigger.vertical === 'restaurant' && (!trigger.observedFacts.some(fact =>
    /\b(?:front.of.house|dining area|customer.facing)\b/i.test(fact))
    || trigger.observedFacts.some(fact => /\b(?:kitchen|hood|grease|back.of.house)\b/i.test(fact))))
    return { supported: false, reason: 'restaurant_foh_scope_unverified' };
  if (!CATEGORIES.has(trigger.vertical) || EXCLUDED.has(trigger.vertical)
    || (maturity.targetProfileFit === 'supported' && trigger.vertical !== maturity.facilityCategory))
    return { supported: false, reason: 'trigger_category_or_exclusion' };
  const buyerName = trigger.discoveryChannel === 'government_procurement'
    ? trigger.procurement?.issuingOrganization : trigger.organizationName;
  const organizationLink = canonicalBuyerKey(buyerName) !== canonicalBuyerKey(candidate.company)
    ? verifiedOrganizationLink(records, buyerName, key) : null;
  if (!canonicalBuyerKey(buyerName) || (canonicalBuyerKey(buyerName) !== canonicalBuyerKey(candidate.company)
      && !organizationLink))
    return { supported: false, reason: 'trigger_organization_scope' };
  const qualified = qualifyTriggerEventCandidate({ ...trigger, vertical: trigger.vertical },
    { targeting: TARGETING_STRATEGY });
  if (!qualified.qualified) return { supported: false, reason: qualified.reason };
  return { supported: true, recordId: record.id, category: qualified.primaryTriggerCategory,
    type: triggerType(qualified.primaryTriggerCategory, trigger.discoveryChannel),
    organizationKey: qualified.organizationKey, sourceRef: record.source_ref,
    observedAt: record.source_observed_at, categoryEvidenceIds: categoryEvidence.map(r => r.id),
    organizationRelationshipId: organizationLink?.id || null };
}
function maturityReference(maturity, records) {
  const available = records.filter(r => r.kind === 'assessment' && r.dimension === 'target_profile_fit'
    && r.assessment_version === MATURITY_VERSION
    && r.tenant_id === '10' && cleanId(r.research_candidate_id) === maturity.candidateId
    && r.premises_key === maturity.premisesKey)
    .sort((a, b) => String(a.id).localeCompare(String(b.id)));
  if (!available.length) deny('maturity_assessment_reference_required');
  const matching = available.find(r => r.finding === maturity.targetProfileFit
    && (maturity.targetProfileFit !== 'supported' || JSON.stringify([...(r.evidence_record_ids || [])].sort())
      === JSON.stringify([...maturity.evidenceRecordIds].sort())));
  return { id: (matching || available[0]).id, current: Boolean(matching) };
}
function routeCandidate(candidate, records = []) {
  records = [...records].sort((a, b) => String(a.id).localeCompare(String(b.id)));
  const maturity = evaluateCandidate(candidate, records);
  const assessmentRef = maturityReference(maturity, records);
  const currentEvidence = activeEvidence(records);
  const relationship = assessmentRef.current && maturity.targetProfileFit === 'supported' && !maturity.conflicts.some(x =>
    ['facility_identity','facility_category','geography'].includes(x));
  const triggerRecords = currentEvidence.filter(r => r.dimension === 'trigger_event' && r.kind === 'evidence');
  const triggerConflict = maturity.conflicts.some(x => ['facility_identity','facility_category','geography'].includes(x))
    || triggerRecords.some(r => r.finding === 'conflicted' || r.finding === 'contradicted'
      || ((r.conflict_record_ids || []).length && r.payload?.resolution !== 'supersedes'));
  const evaluated = triggerConflict ? [] : triggerRecords.map(r => assessTrigger(candidate, maturity, currentEvidence, r));
  const supported = evaluated.filter(x => x.supported).sort((a, b) => {
    const policyOrder = Object.keys(TARGETING.TRIGGER_CATEGORY_ALLOCATION);
    return policyOrder.indexOf(a.category) - policyOrder.indexOf(b.category)
      || String(a.recordId).localeCompare(String(b.recordId));
  });
  const selected = assessmentRef.current ? supported[0] || null : null;
  const blocked = !assessmentRef.current || maturity.conflicts.some(x =>
    ['facility_identity','facility_category','geography'].includes(x));
  const relationshipPathway = relationship ? 'supported' : blocked ? 'blocked' : 'identity_or_fit_review';
  const triggerPathway = selected ? 'supported' : !assessmentRef.current ? 'blocked_stale_maturity'
    : triggerConflict ? 'blocked_conflicting_evidence'
    : triggerRecords.length ? 'evidence_review' : 'no_verified_trigger';
  const pathway = relationship && selected ? 'both' : relationship ? 'relationship_only'
    : selected ? 'trigger_only' : blocked || triggerConflict ? 'blocked' : 'evidence_review';
  const category = relationship ? maturity.facilityCategory : selected
    ? triggerRecords.find(r => r.id === selected.recordId)?.payload?.triggerCandidate?.vertical : null;
  const tier = category && ANCHOR_FACILITY_TIERS.tierByCategory[category] || null;
  const next = pathway === 'both' ? 'resolve_purchasing_route_and_cleaning_scope_for_trigger'
    : pathway === 'relationship_only' ? 'resolve_purchasing_authority_and_cleaning_scope'
    : pathway === 'trigger_only' ? 'verify_target_fit_and_purchasing_route'
    : pathway === 'blocked' ? 'resolve_scope_or_evidence_conflict' : 'verify_facility_identity_and_premises';
  const missing = [...new Set([...maturity.unresolved,
    ...evaluated.filter(x => !x.supported).map(x => x.reason),
    ...(!selected && triggerRecords.length ? ['verified_trigger_evidence'] : []),
    ...(!assessmentRef.current ? ['current_maturity_assessment'] : [])])];
  const fitRefs = relationship ? maturity.evidenceRecordIds.filter(id =>
    records.some(r => r.id === id && r.kind === 'evidence')) : [];
  return {
    tenantId: '10', researchCandidateId: maturity.candidateId, premisesKey: maturity.premisesKey,
    maturityAssessmentRef: assessmentRef.id, maturityAssessmentCurrent: assessmentRef.current,
    maturityVersion: MATURITY_VERSION, routingPolicyVersion: POLICY_VERSION,
    pathway, relationshipPathway, triggerPathway,
    triggerCategory: selected?.category || null, triggerType: selected?.type || null,
    triggerEvidenceRefs: selected ? [...new Set(supported.flatMap(x => [x.recordId,
      ...x.categoryEvidenceIds, x.organizationRelationshipId].filter(Boolean)))] : [],
    triggerSourceRefs: selected ? supported.map(x => x.sourceRef) : [], targetFitEvidenceRefs: fitRefs,
    triggerOrganizationKey: selected?.organizationKey || null,
    priority: { facilityTier: tier, triggerAllocationCategory: selected?.category || null,
      triggerFreshness: selected ? 'passed_existing_trigger_gate' : 'unverified',
      evidenceCompleteness: relationship ? 'verified_target_fit' : selected ? 'verified_trigger_only' : 'identity_review',
      purchasingAuthority: maturity.commercial.purchasing_authority,
      confirmedCleaningScope: maturity.commercial.confirmed_cleaning_scope,
      buyingIntent: 'unverified', definitiveQualification: 'unchanged' },
    priorityRationale: [relationship ? `approved_target_fit:${category}:tier_${tier}` : 'target_fit_not_yet_supported',
      selected ? `trigger:${selected.category}:${selected.type}:existing_freshness_gate` : 'no_verified_trigger',
      'purchasing_and_cleaning_scope_assessed_separately'],
    missingEvidence: missing, conflictingEvidence: [...new Set([...maturity.conflicts,
      ...(triggerConflict ? ['trigger_event'] : [])])],
    recommendedNextResearchAction: next,
    enrichmentReviewRecommendation: relationship ? 'separate_governed_review' : 'none',
    executionRestrictions: [...RESTRICTIONS],
  };
}
function routeCohort(rows) {
  const seen = new Set();
  const routed = rows.map(({ candidate, records }) => {
    if (seen.has(String(candidate.id))) deny('duplicate_candidate');
    seen.add(String(candidate.id));
    return routeCandidate(candidate, records);
  }).sort((a, b) => a.researchCandidateId - b.researchCandidateId);
  const allocator = createAllocator(TARGETING_STRATEGY);
  const triggers = routed.filter(r => r.triggerPathway === 'supported').sort((a, b) =>
    Number(a.triggerCategory === TARGETING.TRIGGER_CATEGORIES.hiring_shortage)
    - Number(b.triggerCategory === TARGETING.TRIGGER_CATEGORIES.hiring_shortage)
    || a.researchCandidateId - b.researchCandidateId);
  const admitted = new Map();
  for (const route of triggers) admitted.set(route.researchCandidateId,
    allocator.tryAssign({ organizationKey: route.triggerOrganizationKey,
      primaryTriggerCategory: route.triggerCategory }));
  return { routingPolicyVersion: POLICY_VERSION,
    assessments: routed.map(r => ({ ...r, allocationPreview: admitted.get(r.researchCandidateId) || null })),
    allocationPreview: allocator.snapshot(), candidateCount: routed.length };
}
function routingAssessmentRecord(candidate, route) {
  if (route.researchCandidateId !== cleanId(candidate.id) || route.premisesKey !== premisesKey(candidate)) deny('route_scope');
  const supported = ['relationship_only','trigger_only','both'].includes(route.pathway);
  return makeRecord({ tenant_id: '10', research_candidate_id: String(candidate.id), premises_key: route.premisesKey,
    kind: 'assessment', dimension: 'prospect_routing', finding: supported ? 'supported' : 'unknown',
    source_ref: null, source_observed_at: null, assessment_version: POLICY_VERSION,
    evidence_record_ids: [...new Set([...route.targetFitEvidenceRefs, ...route.triggerEvidenceRefs])],
    conflict_record_ids: [], payload: route });
}
module.exports = { POLICY_VERSION, routeCandidate, routeCohort, routingAssessmentRecord, assessTrigger };
