'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { RUBRIC_VERSION, MISSION, GRANT, COHORT_IDS, previewCommercialQualification } =
  require('../services/scoutCommercialQualificationPreview');

const NOW = Date.parse('2026-12-13T12:00:00Z');
const candidate = id => ({ id, tenant_id: '10', research_mission_id: MISSION, grant_id: GRANT,
  company: `Facility ${id}`, domain: `facility${id}.example`, vertical: 'school', location: 'Manchester, NH', notes: '' });
const cohort = () => COHORT_IDS.map(candidate);
const authority = () => ({ tenantId: '10', researchMissionId: MISSION, candidateIds: [...COHORT_IDS],
  rubricVersion: RUBRIC_VERSION, mode: 'preview', authorizationRef: 'isolated-test-approval',
  expiresAt: '2026-12-14T00:00:00Z', permittedEvidenceSources: ['retained_research', 'tenant_crm', 'company_website'],
  maxRequests: 0, maxProviderUsd: 0,
  permissions: { discovery: false, enrichment: false, outbound: false, persistence: false } });
const run = (overrides = {}) => previewCommercialQualification({ authority: authority(), candidates: cohort(), now: NOW, ...overrides });
const fact = (id, kind, finding = 'affirmed', extra = {}) => ({ subjectId: id, kind, finding, source: 'tenant_crm',
  ref: `crm:${id}:${kind}:${finding}`, statement: `Verified ${kind} for ${id}`, observedAt: '2026-12-12T00:00:00Z', ...extra });
const full = id => [
  fact(id, 'facility_classification', 'affirmed', { scope: { category: 'school' } }),
  fact(id, 'geography', 'affirmed', { scope: { city: 'Manchester', state: 'NH' } }),
  fact(id, 'facility_suitability'), fact(id, 'purchasing_authority', 'affirmed', { procurementAuthorityId: `buyer:${id}` }),
  fact(id, 'procurement_relationship', 'affirmed', { procurementAuthorityId: `buyer:${id}` }),
  fact(id, 'service_scope', 'affirmed', { scope: { segment: 'managed_facilities' } }),
  fact(id, 'commercial_relevance'),
];

test('exact tenant, grant, mission and 25-ID cohort are mandatory', () => {
  assert.equal(run().cohortSize, 25);
  assert.throws(() => run({ candidates: cohort().slice(1) }), /candidate_identity/);
  assert.throws(() => run({ candidates: [...cohort(), candidate(117)] }), /candidate_identity/);
  assert.throws(() => run({ candidates: cohort().map((row, i) => i ? row : { ...row, tenant_id: '11' }) }), /candidate_identity/);
  assert.throws(() => run({ candidates: cohort().map((row, i) => i ? row : { ...row, grant_id: 'other' }) }), /candidate_identity/);
  assert.throws(() => run({ authority: { ...authority(), candidateIds: [87] } }), /cohort/);
});

test('missing, expired, mismatched and research-grant authority fail closed', () => {
  assert.throws(() => run({ authority: null }), /scope_or_mode/);
  assert.throws(() => run({ authority: { ...authority(), expiresAt: '2026-12-13T11:00:00Z' } }), /expired/);
  assert.throws(() => run({ authority: { ...authority(), rubricVersion: 'other' } }), /scope_or_mode/);
  assert.throws(() => run({ authority: { ...authority(), researchGrantId: GRANT } }), /research_grant_not_authority/);
  assert.throws(() => run({ authority: { ...authority(), maxRequests: 1 } }), /external_activity/);
  assert.throws(() => run({ authority: { ...authority(), permissions: { ...authority().permissions, outbound: true } } }), /permissions/);
});

test('empty evidence is insufficient, not a negative decision or outreach authority', () => {
  const result = run();
  assert.deepEqual(result.counts, { qualified: 0, not_qualified: 0, insufficient_evidence: 25 });
  assert.equal(result.externalRequests, 0); assert.equal(result.providerSpendingUsd, 0);
  assert.equal(result.databaseMutations, 0); assert.equal(result.downstreamActivation, false);
  assert.ok(result.assessments.every(row => row.outreachReadiness === 'unauthorized'));
});

test('affirmative commercial evidence qualifies without implying active buying intent', () => {
  const result = run({ evidenceByCandidate: { 87: full(87) } });
  assert.equal(result.assessments[0].commercialQualification, 'qualified');
  assert.equal(result.assessments[0].activeBuyingIntent, 'unverified');
  assert.equal(result.assessments[0].outreachReadiness, 'unauthorized');
  assert.deepEqual(result.counts, { qualified: 1, not_qualified: 0, insufficient_evidence: 24 });
});

test('affirmative disqualification, missing authority and conflicts remain distinct', () => {
  const negative = run({ evidenceByCandidate: { 87: [fact(87, 'service_scope', 'refuted')] } });
  assert.equal(negative.assessments[0].commercialQualification, 'not_qualified');
  const partial = run({ evidenceByCandidate: { 87: full(87).filter(item => item.kind !== 'purchasing_authority') } });
  assert.equal(partial.assessments[0].commercialQualification, 'insufficient_evidence');
  const conflict = run({ evidenceByCandidate: { 87: [fact(87, 'service_scope', 'refuted'),
    fact(87, 'service_scope', 'affirmed', { scope: { segment: 'managed_facilities' } })] } });
  assert.equal(conflict.assessments[0].commercialQualification, 'insufficient_evidence');
  assert.ok(conflict.assessments[0].conflictingEvidence.includes('service_scope'));
});

test('childcare affiliation and school wording do not automatically make a campus or school', () => {
  const rows = cohort();
  rows[0] = { ...rows[0], company: 'University Childcare Center', vertical: 'higher_education' };
  rows[1] = { ...rows[1], company: 'Preschool Academy', vertical: 'education' };
  const result = run({ candidates: rows });
  assert.equal(result.assessments[0].classification.status, 'conflicting_evidence');
  assert.equal(result.assessments[0].classification.evaluated, null);
  assert.equal(result.assessments[1].classification.evaluated, 'early_learning');
});

test('centralized purchasing requires distinct authority evidence and restaurants require FOH scope', () => {
  const centralized = run({ evidenceByCandidate: { 87: full(87).filter(item => item.kind !== 'procurement_relationship') } });
  assert.equal(centralized.assessments[0].commercialQualification, 'insufficient_evidence');
  assert.ok(centralized.assessments[0].missingEvidence.includes('facility_vs_central_procurement'));
  const mismatched = full(87).map(item => item.kind === 'procurement_relationship'
    ? { ...item, procurementAuthorityId: 'buyer:other' } : item);
  const conflict = run({ evidenceByCandidate: { 87: mismatched } });
  assert.equal(conflict.assessments[0].commercialQualification, 'insufficient_evidence');
  assert.ok(conflict.assessments[0].conflictingEvidence.includes('purchasing_authority'));
  const rows = cohort(); rows[0] = { ...rows[0], vertical: 'restaurant' };
  assert.throws(() => run({ candidates: rows, evidenceByCandidate: { 87: full(87) } }), /restaurant_scope_not_foh/);
});

test('source, identity and geography gates prevent unsupported evidence', () => {
  assert.throws(() => run({ evidenceByCandidate: { 87: [fact(87, 'purchasing_authority', 'affirmed',
    { source: 'retained_research' })] } }), /research_suitability_is_not_commercial_evidence/);
  assert.throws(() => run({ evidenceByCandidate: { 87: [fact(88, 'purchasing_authority')] } }), /evidence_candidate_mismatch/);
  assert.throws(() => run({ evidenceByCandidate: { 87: [fact(87, 'geography', 'affirmed',
    { scope: { city: 'Boston', state: 'MA' } })] } }), /approved_geography_missing/);
});

test('input order does not affect repeat previews and no source code imports mutation paths', () => {
  const evidence = full(87);
  const a = run({ evidenceByCandidate: { 87: evidence } });
  const b = run({ candidates: cohort().reverse(), evidenceByCandidate: { 87: evidence.reverse() } });
  assert.deepEqual(a, b);
  const source = require('node:fs').readFileSync(require.resolve('../services/scoutCommercialQualificationPreview'), 'utf8');
  assert.doesNotMatch(source, /require\(['"](?:pg|\.\.\/db|.*Provider|.*scoutUnenriched|.*acquisitionCandidateDecision)/);
  assert.doesNotMatch(source, /\b(?:INSERT|UPDATE|DELETE|fetch|axios|https?\.request)\s*\(/i);
});
