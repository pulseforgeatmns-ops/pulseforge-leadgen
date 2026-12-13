'use strict';

// SCOUT-P0-030. Pure preview: callers supply durable, tenant-scoped evidence.
// This module has no database client, provider, queue, scheduler or write path.
const { ANCHOR_FACILITY_TIERS } = require('../config/anchorFacilityTiers');

const RUBRIC_VERSION = 'anchor-commercial-qualification-preview-v1';
const TENANT = '10';
const MISSION = 'mission_anchor_facility_research_5f7703a7ab0a32beea61';
const GRANT = 'bbc8697c7f1d858d0299169e590c6b25bbb5084d5cd7932a7d88d7777375a6cd';
const COHORT_IDS = Object.freeze([...Array.from({ length: 18 }, (_, i) => i + 87), ...Array.from({ length: 7 }, (_, i) => i + 110)]);
const EVIDENCE_KINDS = new Set(['facility_classification', 'geography', 'facility_suitability', 'purchasing_authority',
  'procurement_relationship', 'service_scope', 'buying_signal', 'commercial_relevance']);
const FINDINGS = new Set(['affirmed', 'refuted', 'unknown']);
const ALLOWED_SOURCES = new Set(['retained_research', 'company_website', 'tenant_crm', 'public_procurement', 'human_review']);
const REQUIRED = ['facility_classification', 'geography', 'facility_suitability', 'purchasing_authority',
  'procurement_relationship', 'service_scope', 'commercial_relevance'];

function deny(reason) { throw Object.assign(new Error(`commercial_preview_denied:${reason}`), { code: 'commercial_preview_denied', reason }); }
const idList = list => Array.isArray(list) && list.every(id => Number.isSafeInteger(id) && id > 0)
  && new Set(list).size === list.length ? [...list].sort((a, b) => a - b) : null;
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);
const nonempty = value => typeof value === 'string' && value.trim() === value && value.length > 0;

function validateAuthority(authority, candidates, now) {
  if (!authority || authority.tenantId !== TENANT || authority.researchMissionId !== MISSION
    || authority.rubricVersion !== RUBRIC_VERSION || authority.mode !== 'preview') deny('scope_or_mode');
  if (!nonempty(authority.authorizationRef)) deny('authorization_ref');
  const expiry = Date.parse(authority.expiresAt);
  if (!Number.isFinite(expiry) || !Number.isFinite(now) || now >= expiry) deny('expired');
  if (authority.maxRequests !== 0 || authority.maxProviderUsd !== 0) deny('external_activity');
  if (!authority.permissions || authority.permissions.discovery !== false || authority.permissions.enrichment !== false
    || authority.permissions.outbound !== false || authority.permissions.persistence !== false) deny('permissions');
  if (!Array.isArray(authority.permittedEvidenceSources) || !authority.permittedEvidenceSources.length
    || authority.permittedEvidenceSources.some(source => !ALLOWED_SOURCES.has(source))) deny('evidence_sources');
  if (authority.researchGrantId != null || authority.grantId != null) deny('research_grant_not_authority');
  const requested = idList(authority.candidateIds);
  if (!requested || !same(requested, COHORT_IDS)) deny('cohort');
  const actual = idList(candidates.map(row => row.id));
  if (!actual || !same(actual, requested) || candidates.some(row => String(row.tenant_id) !== TENANT
    || row.research_mission_id !== MISSION || row.grant_id !== GRANT)) deny('candidate_identity');
}

function parseMarker(notes, marker) {
  const match = String(notes || '').match(new RegExp(`\\|\\s*${marker}:\\s*(\\{[\\s\\S]*?\\})(?=\\s*(?:\\||$))`));
  if (!match) return null;
  try { return JSON.parse(match[1]); } catch { return null; }
}

function classify(row, facility) {
  const existing = facility?.recognition?.category || row.vertical || null;
  const mapped = { education: 'school', higher_education: 'campus', restaurant_foh: 'restaurant',
    commercial_property_management: 'property_manager', manufacturing: 'manufacturer',
    industrial_logistics: 'warehouse', medical_office: 'medical', commercial_facility: 'commercial_office' };
  const canonical = mapped[existing] || existing;
  const name = String(row.company || '');
  const types = facility?.recognition?.evidence || [];
  const childcare = /\b(?:day\s?care|child\s?care|preschool|pre-school|early learning|nursery school)\b/i.test(name)
    || types.some(item => /day_care|child_care|preschool|early_learning/i.test(String(item.value || '')));
  // A listing named "X at Y University" can be a tenant or affiliated facility.
  // The institution's name is not evidence that X is a campus.
  const affiliation = canonical === 'campus' && /\b(?:at|inside|within|on(?: the)?)\s+.+\b(?:university|college|campus)\b/i.test(name);
  const evaluated = childcare ? 'early_learning' : canonical;
  const conflict = childcare && canonical != null && !['early_learning', 'school'].includes(canonical);
  const ambiguous = conflict || affiliation;
  return { existing, evaluated: ambiguous ? null : evaluated, status: ambiguous ? 'ambiguous' : evaluated ? 'provisional' : 'unknown',
    reason: conflict ? 'childcare_institutional_label_conflict' : affiliation ? 'institutional_affiliation_not_facility_type' : null };
}

function normalizeEvidence(items, allowed) {
  if (!Array.isArray(items)) deny('evidence_shape');
  return items.map(item => {
    if (!item || !EVIDENCE_KINDS.has(item.kind) || !FINDINGS.has(item.finding)
      || !nonempty(item.source) || !allowed.includes(item.source) || !nonempty(item.ref)
      || !nonempty(item.statement)) deny('evidence_shape_or_source');
    if (item.observedAt != null && !Number.isFinite(Date.parse(item.observedAt))) deny('evidence_timestamp');
    if (item.subjectId == null) deny('evidence_subject_missing');
    if (item.finding === 'affirmed' && ['purchasing_authority', 'procurement_relationship', 'service_scope',
      'buying_signal', 'commercial_relevance'].includes(item.kind) && item.source === 'retained_research')
      deny('research_suitability_is_not_commercial_evidence');
    if (item.scope != null && (typeof item.scope !== 'object' || Array.isArray(item.scope))) deny('evidence_scope_shape');
    return { kind: item.kind, finding: item.finding, source: item.source, ref: item.ref,
      statement: item.statement, observedAt: item.observedAt || null, subjectId: item.subjectId || null,
      scope: item.scope || null, procurementAuthorityId: item.procurementAuthorityId || null };
  }).sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)));
}

function assess(kind, evidence) {
  const rows = evidence.filter(item => item.kind === kind);
  const affirmative = rows.filter(item => item.finding === 'affirmed');
  const negative = rows.filter(item => item.finding === 'refuted');
  return { status: affirmative.length && negative.length ? 'conflicting_evidence'
    : affirmative.length ? 'verified' : negative.length ? 'refuted' : 'unknown', evidenceRefs: rows.map(item => item.ref) };
}

const norm = value => String(value || '').trim().toLowerCase();
function facilityIdentity(row, facility) {
  const facilityId = facility?.procurement?.facilityId || null;
  const researchCities = facility?.geography?.evidence?.cities || [];
  const addressCities = ANCHOR_FACILITY_TIERS.scope.cities.filter(city =>
    new RegExp(`(?:^|[,\\s])${city}(?:[,\\s]|$)`, 'i').test(String(row.location || '')));
  const researchCity = researchCities.length === 1 ? norm(researchCities[0]) : null;
  const addressCity = addressCities.length === 1 ? norm(addressCities[0]) : null;
  return { facilityId, city: researchCity || addressCity,
    locationConflict: Boolean(researchCity && addressCity && researchCity !== addressCity) };
}

function authorityId(item) {
  if (item.procurementAuthorityId && item.scope?.procurementAuthorityId
    && item.procurementAuthorityId !== item.scope.procurementAuthorityId) return null;
  return item.procurementAuthorityId || item.scope?.procurementAuthorityId || null;
}
const authorityIdConflict = item => Boolean(item.procurementAuthorityId && item.scope?.procurementAuthorityId
  && item.procurementAuthorityId !== item.scope.procurementAuthorityId);

// Each finding must name the premises it concerns. Central buyers may be based
// elsewhere, but their verified relationship must point back to these premises.
function scopeFinding(item, context) {
  const { kind, finding, scope } = item;
  const { identity, classification, relationship } = context;
  if (!scope || !identity.facilityId) return 'scope_missing';
  if (authorityIdConflict(item)) return 'authority_mismatch';
  const buyer = authorityId(item);
  if (kind === 'purchasing_authority' && finding === 'affirmed') {
    if (scope.facilityId && scope.facilityId !== identity.facilityId) return 'facility_mismatch';
    if (!buyer || !relationship) return 'authority_relationship_missing';
    if (buyer !== relationship.authorityId) return 'authority_mismatch';
    if (relationship.kind === 'centralized')
      return scope.organizationId === relationship.organizationId ? null : scope.organizationId ? 'organization_mismatch' : 'organization_missing';
    if (scope.organizationId) return 'organization_mismatch';
    return scope.facilityId === identity.facilityId ? null : scope.facilityId ? 'facility_mismatch' : 'facility_missing';
  }
  if (scope.facilityId !== identity.facilityId) return scope.facilityId ? 'facility_mismatch' : 'facility_missing';
  if (kind === 'geography') {
    if (!scope.city || !scope.state || !identity.city) return 'geography_scope_missing';
    if (identity.locationConflict || scope.state !== 'NH' || !ANCHOR_FACILITY_TIERS.scope.cities.some(x => norm(x) === norm(scope.city))
      || norm(scope.city) !== identity.city) return 'geography_mismatch';
  }
  if (kind === 'facility_classification') {
    if (!scope.category) return 'category_missing';
    if (!ANCHOR_FACILITY_TIERS.tierByCategory[scope.category]) return 'category_outside_target';
    if (classification.evaluated && scope.category !== classification.evaluated) return 'category_mismatch';
    if (!classification.evaluated && finding === 'affirmed') return 'category_unresolved';
  }
  if (kind === 'facility_suitability' && scope.segment && classification.evaluated
    && scope.segment !== (classification.evaluated === 'restaurant' ? 'restaurant_foh' : 'managed_facilities'))
    return 'service_segment_mismatch';
  if (kind === 'procurement_relationship' && finding === 'affirmed') {
    if (!buyer || !scope.relationship) return 'relationship_scope_missing';
    if (!['independent', 'centralized'].includes(scope.relationship)) return 'relationship_mismatch';
    if (scope.relationship === 'centralized' && !scope.organizationId) return 'organization_missing';
    if (scope.relationship === 'independent' && scope.organizationId) return 'organization_mismatch';
  }
  if (kind === 'service_scope' || kind === 'commercial_relevance' || kind === 'buying_signal') {
    if (finding === 'affirmed' && !classification.evaluated) return 'category_unresolved';
    const segment = classification.evaluated === 'restaurant' ? 'restaurant_foh' : 'managed_facilities';
    if (!scope.segment) return 'service_segment_missing';
    if (classification.evaluated && scope.segment !== segment) return 'service_segment_mismatch';
    if (finding === 'affirmed') {
      if (!buyer || !relationship) return 'authority_relationship_missing';
      if (buyer !== relationship.authorityId) return 'authority_mismatch';
      if (scope.organizationId && scope.organizationId !== relationship.organizationId) return 'organization_mismatch';
    }
  }
  return null;
}

function reconcile(kind, evidence, context) {
  const rows = evidence.filter(item => item.kind === kind);
  const conflicts = [], missingScope = [], applicable = [];
  for (const item of rows) {
    const reason = scopeFinding(item, context);
    if (reason?.endsWith('_missing') || reason === 'scope_missing' || reason === 'category_unresolved')
      missingScope.push({ kind, reason, ref: item.ref });
    else if (reason) conflicts.push({ kind, reason, ref: item.ref });
    else applicable.push(item);
  }
  const assessed = assess(kind, applicable);
  return { ...assessed, status: conflicts.length ? 'conflicting_evidence' : missingScope.length ? 'unknown' : assessed.status,
    evidenceRefs: rows.map(item => item.ref), conflicts, missingScope };
}

function assessCandidate(row, suppliedEvidence, allowed) {
  const facility = parseMarker(row.notes, 'facility_decision');
  const classification = classify(row, facility);
  const evidence = normalizeEvidence(suppliedEvidence || [], allowed);
  if (evidence.some(item => item.subjectId != null && String(item.subjectId) !== String(row.id))) deny('evidence_candidate_mismatch');
  const identity = facilityIdentity(row, facility);
  // Specific, sourced classification can resolve an affiliation ambiguity. A
  // brand name or the retained institutional label alone cannot do so.
  const supported = [...new Set(evidence.filter(item => item.kind === 'facility_classification' && item.finding === 'affirmed'
    && item.source !== 'retained_research' && item.scope?.facilityId === identity.facilityId
    && ANCHOR_FACILITY_TIERS.tierByCategory[item.scope?.category]).map(item => item.scope.category))];
  if (supported.length === 1 && !evidence.some(item => item.kind === 'facility_classification' && item.finding === 'refuted')
    && (classification.status === 'ambiguous' || (supported[0] === 'early_learning'
      && ['school', 'campus'].includes(classification.evaluated)))) {
    classification.evaluated = supported[0]; classification.status = 'provisional';
    classification.reason = 'specific_facility_evidence_resolved_affiliation';
  }
  const relationshipRows = evidence.filter(item => item.kind === 'procurement_relationship' && item.finding === 'affirmed'
    && item.scope?.facilityId === identity.facilityId && authorityId(item)
    && ['independent', 'centralized'].includes(item.scope.relationship)
    && (item.scope.relationship !== 'centralized' || item.scope.organizationId));
  const relationships = [...new Map(relationshipRows.map(item => {
    const value = { kind: item.scope.relationship, authorityId: authorityId(item), organizationId: item.scope.organizationId || null };
    return [JSON.stringify(value), value];
  })).values()];
  const verifiedRelationship = relationships.length === 1 ? relationships[0] : null;
  const context = { identity, classification, relationship: verifiedRelationship };
  const dimensions = Object.fromEntries([...EVIDENCE_KINDS].map(kind => [kind, reconcile(kind, evidence, context)]));
  if (supported.length > 1) {
    dimensions.facility_classification.status = 'conflicting_evidence';
    dimensions.facility_classification.conflicts.push({ kind: 'facility_classification', reason: 'multiple_facility_categories',
      ref: evidence.filter(item => item.kind === 'facility_classification' && item.finding === 'affirmed')
        .map(item => item.ref).join(',') });
  }
  if (relationships.length > 1) {
    dimensions.procurement_relationship.status = 'conflicting_evidence';
    dimensions.procurement_relationship.conflicts.push({ kind: 'procurement_relationship', reason: 'multiple_authorities',
      ref: relationshipRows.map(item => item.ref).join(',') });
  }
  const allowedCities = ANCHOR_FACILITY_TIERS.scope.cities;
  const address = String(row.location || '');
  const city = allowedCities.find(value => new RegExp(`(?:^|[,\\s])${value}(?:[,\\s]|$)`, 'i').test(address));
  // A location string supports review only; sourced evidence must verify geography.
  const geographicHint = { city: city || null, state: /\bNH\b|New Hampshire/i.test(address) ? 'NH' : null };
  const procurement = facility?.procurement || null;
  const relationship = { hint: procurement?.procurementAuthorityId || null,
    independentPurchasingAuthority: procurement?.independentPurchasingAuthority === true && procurement?.status === 'verified',
    status: dimensions.procurement_relationship.status };
  const missing = REQUIRED.filter(kind => dimensions[kind].status === 'unknown');
  if (classification.status !== 'provisional' || classification.evaluated == null) missing.push('facility_classification_review');
  if (relationship.status !== 'verified') missing.push('facility_vs_central_procurement');
  const conflicts = REQUIRED.filter(kind => dimensions[kind].status === 'conflicting_evidence');
  const scopeConflicts = Object.values(dimensions).flatMap(value => value.conflicts);
  const missingScopes = Object.values(dimensions).flatMap(value => value.missingScope);
  const positive = REQUIRED.every(kind => dimensions[kind].status === 'verified') && !missing.length && !conflicts.length;
  const negative = REQUIRED.some(kind => dimensions[kind].status === 'refuted') && !conflicts.length;
  const outcome = negative ? 'not_qualified' : positive ? 'qualified' : 'insufficient_evidence';
  return { candidateId: row.id, company: row.company, facilityIdentity: { domain: row.domain, location: row.location },
    classification, geographicHint,
    researchAssessment: facility ? { evidenceRef: `retained_research:${row.id}:facility_decision`,
      observedAt: row.discovered_at || null, recognition: facility.recognition || null,
      suitability: facility.suitability || null, geography: facility.geography || null,
      procurement: facility.procurement || null } : null,
    facilitySuitability: dimensions.facility_suitability,
    geography: dimensions.geography, purchasingAuthority: dimensions.purchasing_authority,
    procurementRelationship: relationship, serviceScope: dimensions.service_scope,
    buyingSignals: dimensions.buying_signal, commercialRelevance: dimensions.commercial_relevance,
    evidence, missingEvidence: [...new Set(missing)], conflictingEvidence: conflicts, scopeConflicts, missingScopes,
    commercialQualification: outcome,
    decisionRationale: conflicts.length ? 'conflicting_evidence' : negative ? 'affirmative_disqualification'
      : positive ? 'all_required_commercial_evidence_verified' : 'required_commercial_evidence_missing',
    activeBuyingIntent: dimensions.buying_signal.status === 'verified' ? 'verified' : 'unverified',
    outreachReadiness: 'unauthorized' };
}

function previewCommercialQualification({ authority, candidates, evidenceByCandidate = {}, now = Date.now() }) {
  if (!Array.isArray(candidates)) deny('candidate_shape');
  validateAuthority(authority, candidates, now);
  const rows = [...candidates].sort((a, b) => a.id - b.id)
    .map(row => assessCandidate(row, evidenceByCandidate[row.id], authority.permittedEvidenceSources));
  return { rubricVersion: RUBRIC_VERSION, tenantId: TENANT, researchMissionId: MISSION, researchGrantId: GRANT,
    mode: 'preview', candidateIds: [...COHORT_IDS], cohortSize: rows.length, assessments: rows,
    counts: Object.fromEntries(['qualified', 'not_qualified', 'insufficient_evidence']
      .map(state => [state, rows.filter(row => row.commercialQualification === state).length])),
    externalRequests: 0, providerSpendingUsd: 0, databaseMutations: 0, downstreamActivation: false };
}

module.exports = { RUBRIC_VERSION, TENANT, MISSION, GRANT, COHORT_IDS, previewCommercialQualification };
