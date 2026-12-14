'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { resolveRelationships, withinSource, plannedSources, sourcePlanSha256,
  assertBoundSourcePlan, reconcileVerifiedDomains } = require('../services/scoutCommercialSourceProvenance');
const { COHORT_IDS, TENANT, MISSION } = require('../services/scoutCommercialQualificationPreview');

function candidate(id = 87, name = 'Example Clinic') {
  const facilityId = `facility-${id}`;
  return { id, company: name, vertical: 'medical', location: '123 Main St, Nashua, NH 03060',
    retainedEvidence: { facilityDecision: { procurement: { facilityId, name,
      address: '123 Main St, Nashua, NH 03060' } } } };
}
function relationship(row, sourceType, url, organizationIdentity, statement, pathPrefix = '/') {
  const evidence = { ref: url, observedAt: '2026-12-14T00:00:00Z', statement };
  const relation = ['facility_website', 'facility_location'].includes(sourceType) ? 'candidate_facility'
    : ['parent_website', 'district_website'].includes(sourceType)
      ? sourceType === 'parent_website' ? 'facility_to_parent' : 'facility_to_district'
      : 'procurement_for_organization';
  return { candidateId: row.id, sourceUrl: url, sourceType, organizationIdentity,
    applicablePremises: [row.retainedEvidence.facilityDecision.procurement.facilityId],
    relationship: relation, pathPrefix, supportingEvidenceRef: evidence.ref,
    observedAt: evidence.observedAt, supportingEvidence: evidence };
}

test('exact premises proof verifies facility source; shared host stays inside one site path', () => {
  const row = candidate(94, 'Bedford High School');
  row.location = '47 Nashua Rd, Bedford, NH 03110';
  row.retainedEvidence.facilityDecision.procurement.address = row.location;
  const url = 'https://sites.google.com/view/bedford-high/';
  const record = relationship(row, 'facility_website', url, row.company,
    'Bedford High School, 47 Nashua Road, Bedford, NH 03110, is a high school.', '/view/bedford-high/');
  const [verified] = resolveRelationships(row, [record]);
  assert.equal(verified.verificationStatus, 'verified');
  assert.equal(withinSource(url + 'facilities', verified), true);
  for (const target of ['https://sites.google.com/', 'https://sites.google.com/view/another-school/',
    'https://sites.google.com/view/bedford-high-evil/',
    'https://sites.google.com/view/bedford-high/%2e%2e/another-school/',
    'https://sites.google.com/view/bedford-high/?site=other', 'https://127.0.0.1/private'])
    assert.equal(withinSource(target, verified), false);
  const broad = relationship(row, 'facility_website', 'https://sites.google.com/', row.company,
    record.supportingEvidence.statement, '/');
  assert.equal(resolveRelationships(row, [broad])[0].verificationStatus, 'unverified');
  const pdf = relationship(row, 'contract_repository', 'https://district.org/bid.pdf', 'District',
    'District contracts repository lists Bedford High School, 47 Nashua Rd, Bedford, NH 03110.');
  assert.equal(resolveRelationships(row, [pdf])[0].verificationStatus, 'unverified');
});

test('two same-site excerpts can establish name and exact premises together', () => {
  const row = candidate();
  const url = 'https://exampleclinic.org/';
  const record = relationship(row, 'facility_website', url, row.company,
    'Example Clinic is a medical office.');
  record.supportingEvidence = [record.supportingEvidence,
    { ref: 'https://exampleclinic.org/locations', observedAt: '2026-12-14T00:01:00Z',
      statement: '123 Main Street, Nashua, NH 03060' }];
  assert.equal(resolveRelationships(row, [record])[0].verificationStatus, 'verified');
  record.supportingEvidence[1].statement = '123 Main Street, Manchester, NH 03060';
  assert.equal(resolveRelationships(row, [record])[0].verificationStatus, 'unverified');
});

test('verified facility, parent and procurement chain admits only related public sources', () => {
  const row = candidate();
  const facility = relationship(row, 'facility_website', 'https://exampleclinic.org/', row.company,
    'Example Clinic, 123 Main Street, Nashua, NH 03060, is operated by Example Clinic.');
  const parent = relationship(row, 'parent_website', 'https://parenthealth.org/', 'Parent Health Inc',
    'Example Clinic, 123 Main St, Nashua, NH 03060, is operated by Parent Health Inc.');
  parent.relationshipEvidence = { ref: facility.sourceUrl, observedAt: '2026-12-14T00:00:00Z',
    linkedSourceUrl: parent.sourceUrl,
    statement: 'Example Clinic, 123 Main St, Nashua, NH 03060, is operated by Parent Health Inc; '
      + 'official parent website https://parenthealth.org/.' };
  const procurement = relationship(row, 'procurement_portal', 'https://bids.parenthealth.org/', 'Parent Health Inc',
    'Parent Health Inc procurement portal lists Example Clinic, 123 Main St, Nashua, NH 03060.');
  procurement.relationshipEvidence = { ref: parent.sourceUrl, observedAt: '2026-12-14T00:00:00Z',
    linkedSourceUrl: procurement.sourceUrl,
    statement: 'Parent Health Inc procurement portal https://bids.parenthealth.org/ lists contracts.' };
  const resolved = resolveRelationships(row, [procurement, parent, facility]);
  assert.deepEqual(resolved.map(x => x.verificationStatus), ['verified', 'verified', 'verified']);
  assert.deepEqual(plannedSources(row, resolved).map(x => x.sourceType),
    ['parent_website', 'procurement_portal', 'facility_website']);
  const unrelated = relationship(row, 'procurement_portal', 'https://bids.unrelated.org/', 'Unrelated Inc',
    'Unrelated Inc procurement portal lists Example Clinic, 123 Main St, Nashua, NH 03060.');
  assert.equal(resolveRelationships(row, [facility, parent, unrelated])[2].verificationStatus, 'unverified');
  assert.equal(resolveRelationships(row, [procurement])[0].verificationStatus, 'unverified');
  assert.equal(resolveRelationships(row, [facility, parent, { ...procurement,
    applicablePremises: ['another-facility'] }])[2].verificationStatus, 'unverified');
  const duplicate = resolveRelationships(row, [facility, facility]);
  assert.equal(plannedSources(row, duplicate).length, 1);
  const conflicting = relationship(row, 'facility_website', facility.sourceUrl, 'Other Clinic',
    'Example Clinic, 123 Main St, Nashua, NH 03060, is operated by Other Clinic.');
  assert.deepEqual(resolveRelationships(row, [facility, conflicting]).map(x => x.verificationStatus),
    ['conflicting', 'conflicting']);
});

test('district and procurement records require an exact school-premises relationship', () => {
  const row = candidate(95, 'Matthew Thornton Elementary');
  const facility = relationship(row, 'facility_website', 'https://thornton-school.org/', row.company,
    'Matthew Thornton Elementary, 123 Main St, Nashua, NH 03060, is a school.');
  const district = relationship(row, 'district_website', 'https://district.org/', 'Londonderry District',
    'Matthew Thornton Elementary, 123 Main St, Nashua, NH 03060, is operated by Londonderry District.');
  district.relationshipEvidence = { ref: facility.sourceUrl, observedAt: '2026-12-14T00:00:00Z',
    linkedSourceUrl: district.sourceUrl,
    statement: 'Matthew Thornton Elementary, 123 Main St, Nashua, NH 03060, is operated by '
      + 'Londonderry District; see https://district.org/.' };
  const procurement = relationship(row, 'contract_repository', 'https://contracts.district.org/',
    'Londonderry District', 'Londonderry District contracts repository lists Matthew Thornton Elementary, '
      + '123 Main St, Nashua, NH 03060.');
  procurement.relationshipEvidence = { ref: district.sourceUrl, observedAt: '2026-12-14T00:00:00Z',
    linkedSourceUrl: procurement.sourceUrl,
    statement: 'Londonderry District contracts repository https://contracts.district.org/.' };
  assert.deepEqual(resolveRelationships(row, [facility, district, procurement]).map(x => x.verificationStatus),
    ['verified', 'verified', 'verified']);
  assert.equal(resolveRelationships(row, [facility, { ...district, supportingEvidence: { ...district.supportingEvidence,
    statement: 'Matthew Thornton Elementary is affiliated with Londonderry District.' } }])[1]
    .verificationStatus, 'unverified');
});

test('a source plan requires exact cohort, authority digest and permitted source types', () => {
  const rows = COHORT_IDS.map(id => candidate(id));
  const facility = resolveRelationships(rows[0], [relationship(rows[0], 'facility_website',
    'https://exampleclinic.org/', 'Example Clinic',
    'Example Clinic, 123 Main St, Nashua, NH 03060, is operated by Example Clinic.')]);
  const plan = { tenantId: TENANT, researchMissionId: MISSION, snapshotSha256: 'synthetic-sha',
    candidates: rows.map((row, index) => ({ candidateId: row.id, relationships: index ? [] : facility })) };
  const authority = { snapshotSha256: plan.snapshotSha256, sourcePlanSha256: sourcePlanSha256(plan),
    permittedSources: ['company_website'] };
  const snapshot = { candidates: rows };
  assert.doesNotThrow(() => assertBoundSourcePlan(authority, snapshot, plan));
  assert.throws(() => assertBoundSourcePlan({ ...authority, sourcePlanSha256: 'bad' }, snapshot, plan));
  assert.throws(() => assertBoundSourcePlan(authority, snapshot,
    { ...plan, candidates: plan.candidates.slice(1) }));
  const changed = structuredClone(plan);
  changed.candidates[0].relationships[0].supportingEvidence.statement = 'Just a similar company name.';
  assert.throws(() => assertBoundSourcePlan({ ...authority,
    sourcePlanSha256: sourcePlanSha256(changed) }, snapshot, changed));
});

test('segment planning favors verified operational sources over repeated generic pages', () => {
  const medical = candidate();
  const records = [
    { verificationStatus: 'verified', sourceType: 'facility_website', sourceUrl: 'https://clinic.org/' },
    { verificationStatus: 'verified', sourceType: 'facility_location', sourceUrl: 'https://clinic.org/locations' },
    { verificationStatus: 'verified', sourceType: 'procurement_portal', sourceUrl: 'https://bids.clinic.org/' },
  ];
  assert.deepEqual(plannedSources(medical, records, ['geography', 'purchasing_authority'])
    .map(x => x.sourceType), ['facility_location', 'facility_website', 'procurement_portal']);
  const restaurant = { ...medical, vertical: 'restaurant_foh' };
  assert.equal(plannedSources(restaurant, records, ['service_scope'])[0].sourceType, 'facility_location');
  const school = { ...medical, vertical: 'school' };
  const district = { verificationStatus: 'verified', sourceType: 'district_website',
    sourceUrl: 'https://district.org/' };
  assert.equal(plannedSources(school, [...records, district], ['purchasing_authority'])[0].sourceType,
    'district_website');
});

test('retained apex redirect and exact-premises proof reconcile www without losing history', () => {
  const rows = COHORT_IDS.map(id => candidate(id));
  const row = rows[0];
  const apex = relationship(row, 'facility_website', 'https://exampleclinic.org/', row.company,
    'Example Clinic, 123 Main St, Nashua, NH 03060 is a clinic.');
  apex.supportingEvidence = [{ ...apex.supportingEvidence,
    ref: 'https://www.exampleclinic.org/' }];
  apex.supportingEvidenceRef = 'https://www.exampleclinic.org/';
  const www = relationship(row, 'facility_website', 'https://www.exampleclinic.org/', row.company,
    'Example Clinic welcomes visitors.');
  const prior = resolveRelationships(row, [apex, www]);
  assert.deepEqual(prior.map(x => x.verificationStatus), ['verified', 'unverified']);
  const plan = { tenantId: TENANT, researchMissionId: MISSION,
    snapshotSha256: '89a202cf56cb87af3fcdf3acb8759dcb7dc611f0fe4bd78b7258eed8e3df6d3d',
    candidates: rows.map((candidateRow, index) => ({ candidateId: candidateRow.id,
      relationships: index ? [] : prior, verifiedFacilitySource: index === 0,
      unresolvedSourceIdentity: index ? [] : ['facility_identity_unverified',
        'parent_or_district_relationship_unverified'] })) };
  const snapshot = { candidates: rows };
  const receipt = { status: 'completed', snapshotSha256: plan.snapshotSha256,
    sourcePlanSha256: sourcePlanSha256(plan), authorizationRef: 'SCOUT-P0-033B',
    requests: [{ candidateId: 87, url: apex.sourceUrl, responseStatus: 301 },
      { candidateId: 87, url: www.sourceUrl, responseStatus: 200 }] };
  const reconciled = reconcileVerifiedDomains(snapshot, plan, receipt);
  assert.deepEqual(reconciled.candidates[0].relationships.map(x => x.verificationStatus),
    ['verified', 'verified']);
  assert.equal(reconciled.candidates[0].relationships[1].supportingEvidence[0].statement,
    www.supportingEvidence.statement);
  assert.ok(!reconciled.candidates[0].unresolvedSourceIdentity.includes('facility_identity_unverified'));
  assert.deepEqual(plannedSources(row, reconciled.candidates[0].relationships).map(x => x.sourceUrl),
    [www.sourceUrl]);
  assert.deepEqual(reconcileVerifiedDomains(snapshot, plan, receipt), reconciled);
  assert.equal(plan.candidates[0].relationships[1].verificationStatus, 'unverified');
  const unsupported = structuredClone(receipt);
  unsupported.requests[0].responseStatus = 200;
  assert.deepEqual(reconcileVerifiedDomains(snapshot, plan, unsupported).candidates[0].relationships, prior);
  const other = structuredClone(plan);
  other.candidates[0].relationships[1].sourceUrl = 'https://other.exampleclinic.org/';
  other.candidates[0].relationships[1].supportingEvidenceRef = 'https://other.exampleclinic.org/';
  other.candidates[0].relationships[1].supportingEvidence.ref = 'https://other.exampleclinic.org/';
  unsupported.sourcePlanSha256 = sourcePlanSha256(other);
  assert.equal(reconcileVerifiedDomains(snapshot, other, unsupported).candidates[0]
    .relationships[1].verificationStatus, 'unverified');
  const shared = structuredClone(plan);
  shared.candidates[0].relationships[0].sourceUrl = 'https://sites.google.com/view/one/';
  shared.candidates[0].relationships[1].sourceUrl = 'https://www.sites.google.com/view/one/';
  shared.candidates[0].relationships[0].pathPrefix = '/view/one/';
  shared.candidates[0].relationships[1].pathPrefix = '/view/one/';
  receipt.sourcePlanSha256 = sourcePlanSha256(shared);
  assert.ok(!reconcileVerifiedDomains(snapshot, shared, receipt).candidates[0].domainReconciliation);
});
