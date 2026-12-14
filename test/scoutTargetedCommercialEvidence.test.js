'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { COHORT_IDS, TENANT, MISSION, GRANT, RUBRIC_VERSION, previewCommercialQualification } =
  require('../services/scoutCommercialQualificationPreview');
const { planResearch, discoverPlannedLinks, resolveFacilityIdentity, extractCommercialFindings,
  dedupeFindings } = require('../services/scoutTargetedCommercialEvidence');

function candidate(id = 87, category = 'early_learning') {
  const facilityDecision = { recognition: { category }, geography: { evidence: { cities: ['nashua'] } },
    procurement: { facilityId: `facility-${id}`, name: 'Anchor Daycare', address: '123 Main St, Nashua, NH 03060' } };
  return { id, tenant_id: TENANT, research_mission_id: MISSION, grant_id: GRANT,
    company: 'Anchor Daycare', domain: 'anchor.example.org', website_url: 'anchor.example.org',
    vertical: category === 'restaurant' ? 'restaurant_foh' : 'early_learning',
    location: '123 Main St, Nashua, NH 03060', notes: `| facility_decision: ${JSON.stringify(facilityDecision)}`,
    retainedEvidence: { facilityDecision } };
}
const page = body => ({ url: 'https://anchor.example.org/procurement',
  retrievedAt: '2026-12-14T01:00:00Z', body });

test('planning prioritizes unresolved authority and scope, discovered links, and bounded fallbacks', () => {
  const plan = planResearch(candidate(), ['geography', 'purchasing_authority', 'procurement_relationship',
    'service_scope', 'facility_suitability']);
  assert.deepEqual(plan.purposes.slice(0, 3), ['purchasing_authority', 'procurement_relationship', 'service_scope']);
  assert.deepEqual(plan.fallbackPaths, ['/procurement', '/bids', '/contact', '/facilities']);
  const links = discoverPlannedLinks('<a href="/about">About</a><a href="/careers">Careers</a>'
    + '<a href="/procurement/open-rfp">Cleaning bids</a><a href="/contact">Contact</a>'
    + '<a href="/rfp/compensation.pdf">Unrelated RFP PDF</a>'
    + '<a href="https://unrelated.test/private">Vendor</a>', 'https://anchor.example.org/',
  'anchor.example.org', plan.purposes);
  assert.deepEqual(links, ['https://anchor.example.org/procurement/open-rfp',
    'https://anchor.example.org/contact', 'https://anchor.example.org/about']);
});

test('facility identity requires a name, sourced alias, or exact street, city and state', () => {
  const row = candidate();
  assert.equal(resolveFacilityIdentity(row, 'Anchor Daycare has 12 classrooms.').status, 'matched');
  assert.equal(resolveFacilityIdentity(row, '123 Main St, Nashua, NH 03060 has 12 classrooms.').basis,
    'street_city_state');
  assert.equal(resolveFacilityIdentity(row, 'Nashua, NH preschool on anchor.example.org').status, 'unresolved');
  assert.equal(resolveFacilityIdentity(row, 'Other Daycare at 999 Main St, Nashua, NH').status, 'unresolved');
  row.retainedEvidence.businessEvidence = { verifiedAliases: [{ verified: true, name: 'Anchor Early Learning',
    sourceUrl: 'https://anchor.example.org/about', observedAt: '2026-12-14T01:00:00Z', facilityId: 'facility-87' }] };
  assert.equal(resolveFacilityIdentity(row, 'Anchor Early Learning has classrooms.').status, 'matched');
  row.retainedEvidence.businessEvidence.verifiedAliases[0].facilityId = 'other-facility';
  assert.equal(resolveFacilityIdentity(row, 'Anchor Early Learning has classrooms.').status, 'unresolved');
});

test('early childhood programs outrank a generic school name; Montessori alone stays ambiguous', () => {
  const chapel = candidate(110, 'school');
  chapel.company = 'Chapel School';
  chapel.retainedEvidence.facilityDecision.procurement.name = chapel.company;
  const early = extractCommercialFindings(chapel, page('<p>Chapel School | Our Facility '
    + 'Programs 2 Year Old 3 Year Old 4 & 5 Year Old.</p>'));
  assert.equal(early.findings.find(fact => fact.kind === 'facility_classification')?.scope.category,
    'early_learning');
  const upstone = candidate(111, 'school');
  upstone.company = 'Upstone Montessori School';
  upstone.retainedEvidence.facilityDecision.procurement.name = upstone.company;
  const ambiguous = extractCommercialFindings(upstone,
    page('<p>Upstone Montessori School About Programs Primary Extended Day.</p>'));
  assert.ok(!ambiguous.findings.some(fact => fact.kind === 'facility_classification'));
  assert.ok(ambiguous.unresolved.includes('facility_classification_ambiguous'));
  const k12 = extractCommercialFindings(upstone,
    page('<p>Upstone Montessori School provides elementary grades 1 through 6.</p>'));
  assert.equal(k12.findings.find(fact => fact.kind === 'facility_classification')?.scope.category,
    'school');
  const affiliation = extractCommercialFindings(upstone,
    page('<p>Upstone Montessori School is affiliated with Rivier University.</p>'));
  assert.ok(!affiliation.findings.some(fact => fact.kind === 'facility_classification'));
});

test('facility street normalization accepts supported address spelling without relaxing city and state', () => {
  const row = candidate(93, 'medical_office');
  row.company = 'Fountains of Health Primary Care';
  row.retainedEvidence.facilityDecision.procurement.name = row.company;
  row.retainedEvidence.facilityDecision.procurement.address = '7E Taggart Dr, Nashua, NH 03060';
  const actual = 'Fountains of Health Primary Care, 7 E Taggart Drive Suite E, Nashua NH 03060';
  assert.equal(resolveFacilityIdentity(row, actual).premisesMatched, true);
  assert.ok(extractCommercialFindings(row, page(`<p>${actual}</p>`)).findings
    .some(fact => fact.kind === 'geography'));
  assert.equal(resolveFacilityIdentity(row, actual.replace('Nashua', 'Manchester')).premisesMatched, false);
  assert.equal(resolveFacilityIdentity(row, actual.replace('Taggart', 'Main')).premisesMatched, false);
  assert.equal(resolveFacilityIdentity(row, actual.replace('7 E', '17 E')).premisesMatched, false);
  assert.equal(resolveFacilityIdentity(row, actual.replace('NH', 'MA')).premisesMatched, false);
});

test('explicit official facts cover every required dimension and accepted centralized scope', () => {
  const row = candidate();
  const html = '<p>Anchor Daycare is a preschool at 123 Main St, Nashua, NH 03060, and has 12 classrooms.</p>'
    + '<p>Janitorial services for Anchor Daycare are purchased centrally by Parent Services Inc.</p>'
    + '<p>Active Request for Proposals: janitorial cleaning services for Anchor Daycare; scope includes nightly cleaning '
    + 'of classrooms at 123 Main St, Nashua, NH; proposals due December 31, 2026.</p>';
  const findings = dedupeFindings([], extractCommercialFindings(row, page(html)).findings);
  assert.deepEqual(new Set(findings.map(fact => fact.kind)), new Set(['facility_classification', 'geography',
    'facility_suitability', 'procurement_relationship', 'purchasing_authority', 'service_scope',
    'commercial_relevance', 'buying_signal']));
  assert.ok(findings.every(fact => fact.subjectId === 87 && fact.ref === page('').url
    && fact.sourceUrl === fact.ref && fact.observedAt === page('').retrievedAt
    && fact.scope.facilityId === 'facility-87' && fact.scope.segment === 'managed_facilities'));
  const relationship = findings.find(fact => fact.kind === 'procurement_relationship');
  assert.equal(relationship.scope.relationship, 'centralized');
  assert.equal(relationship.scope.organizationId, 'org:parent services inc');
  const candidates = COHORT_IDS.map(id => id === 87 ? row : candidate(id));
  const authority = { tenantId: TENANT, researchMissionId: MISSION, candidateIds: [...COHORT_IDS],
    rubricVersion: RUBRIC_VERSION, mode: 'preview', authorizationRef: 'synthetic-targeted',
    expiresAt: '2026-12-15T01:00:00Z', permittedEvidenceSources: ['company_website', 'public_procurement'],
    maxRequests: 0, maxProviderUsd: 0,
    permissions: { discovery: false, enrichment: false, outbound: false, persistence: false } };
  const preview = previewCommercialQualification({ authority, candidates, evidenceByCandidate: { 87: findings },
    now: Date.parse('2026-12-14T01:01:00Z') });
  assert.equal(preview.assessments[0].commercialQualification, 'qualified');
  assert.equal(preview.assessments[0].activeBuyingIntent, 'verified');
  assert.equal(preview.assessments[0].outreachReadiness, 'unauthorized');
  assert.equal(preview.providerSpendingUsd, 0);
  assert.equal(preview.databaseMutations, 0);
});

test('affiliation, generic hiring and facility openings do not establish authority or buying intent', () => {
  const result = extractCommercialFindings(candidate(), page('<p>Anchor Daycare is part of Parent Services Inc.</p>'
    + '<p>Parent Services Inc. is hiring janitors.</p>'
    + '<p>Anchor Daycare announced a new facility opening in Nashua, NH.</p>'));
  assert.ok(!result.findings.some(fact => ['purchasing_authority', 'procurement_relationship',
    'service_scope', 'buying_signal'].includes(fact.kind)));
  assert.ok(result.unresolved.includes('operational_change_without_cleaning_procurement'));
  const undated = extractCommercialFindings(candidate(), page('<p>Active RFP: janitorial cleaning services '
    + 'for Anchor Daycare; scope includes classrooms.</p>'));
  assert.ok(!undated.findings.some(fact => fact.kind === 'buying_signal'));
  assert.ok(undated.unresolved.includes('solicitation_current_status_unverified'));
});

test('independent purchasing is explicit and contradictory buyers remain conflicting', () => {
  const row = candidate();
  const independent = dedupeFindings([], extractCommercialFindings(row,
    page('<p>Anchor Daycare purchases its own janitorial services.</p>')).findings);
  const relationship = independent.find(fact => fact.kind === 'procurement_relationship');
  assert.equal(relationship.scope.relationship, 'independent');
  assert.equal(relationship.procurementAuthorityId, 'facility:facility-87');
  const mixed = dedupeFindings([], extractCommercialFindings(row,
    page('<p>Anchor Daycare purchases its own janitorial services.</p>'
      + '<p>Janitorial services for Anchor Daycare are purchased centrally by Parent Services Inc.</p>')).findings);
  assert.equal(mixed.filter(fact => fact.kind === 'procurement_relationship').length, 2);
  const candidates = COHORT_IDS.map(id => id === 87 ? row : candidate(id));
  const authority = { tenantId: TENANT, researchMissionId: MISSION, candidateIds: [...COHORT_IDS],
    rubricVersion: RUBRIC_VERSION, mode: 'preview', authorizationRef: 'synthetic-conflict',
    expiresAt: '2026-12-15T01:00:00Z', permittedEvidenceSources: ['company_website'],
    maxRequests: 0, maxProviderUsd: 0,
    permissions: { discovery: false, enrichment: false, outbound: false, persistence: false } };
  const preview = previewCommercialQualification({ authority, candidates, evidenceByCandidate: { 87: mixed },
    now: Date.parse('2026-12-14T01:01:00Z') });
  assert.equal(preview.assessments[0].commercialQualification, 'insufficient_evidence');
  assert.equal(preview.assessments[0].procurementRelationship.status, 'conflicting_evidence');
});

test('cross-facility geography and cleaning scope are rejected; redundant facts are not retained', () => {
  const row = candidate();
  const wrong = extractCommercialFindings(row, page('<p>Other Daycare at 999 Main St, Nashua, NH has 12 classrooms.</p>'
    + '<p>Active RFP for janitorial cleaning at Other Daycare.</p>'));
  assert.ok(!wrong.findings.some(fact => ['geography', 'purchasing_authority', 'service_scope',
    'commercial_relevance', 'buying_signal'].includes(fact.kind)));
  const source = page('<p>Anchor Daycare, 123 Main St, Nashua, NH 03060, has 12 classrooms.</p>');
  const first = dedupeFindings([], extractCommercialFindings(row, source).findings);
  assert.deepEqual(dedupeFindings(first, extractCommercialFindings(row, source).findings), []);
});

test('restaurant cleaning scope is limited to front of house and excludes kitchen work', () => {
  const row = candidate(87, 'restaurant');
  const kitchen = extractCommercialFindings(row, page('<p>Anchor Daycare cleaning contract covers the kitchen.</p>'));
  assert.ok(!kitchen.findings.some(fact => fact.kind === 'service_scope'));
  const mixed = extractCommercialFindings(row, page('<p>Anchor Daycare janitorial contract covers the dining area and kitchen.</p>'));
  assert.ok(!mixed.findings.some(fact => fact.kind === 'service_scope'));
  const front = extractCommercialFindings(row, page('<p>Anchor Daycare janitorial contract covers the dining area only.</p>'));
  assert.ok(front.findings.some(fact => fact.kind === 'service_scope' && fact.scope.segment === 'restaurant_foh'));
});
