'use strict';
const test = require('node:test'), assert = require('node:assert/strict');
const facility = require('../utils/anchorFacilityResearch');
const { evaluateReplenishmentAdmission } = require('../utils/replenishmentVertical');
const { resolveCandidateUniverse } = require('../packages/max/scoutAcquisition/EntityResolution');
const { mergeIdentities } = require('../packages/scout/coverage/HypothesisDrivenDiscoveryEngine');
const context = { tenantId: '10', facilityResearchRecovery: true,
  missionSegments: ['managed_facilities', 'restaurant_foh'], missionCities: ['Manchester', 'Bedford'] };
const candidate = extra => ({ tenantId: '10', name: 'Observed Business', website: 'https://example.test',
  address: '101 Fixture Way, Manchester, NH 03101, USA', ...extra });
const decision = extra => facility.evaluateFacilityResearch(candidate(extra), context);

test('historical listings are rejected even with a complete identity and factory wording', () => {
  for (const extra of [
    { name: 'Synthetic Ketchup Factory Historical Marker' },
    { name: 'Old Textile Factory', placeTypes: ['historical_landmark'] },
    { name: 'Historic Landmark', types: ['factory'] },
    { name: 'Synthetic Factory', classificationObservations: [{ name: 'Synthetic Factory Historical Marker' }] },
    { name: 'Synthetic Factory', place_types: ['historical_marker'] },
  ]) {
    const result = decision(extra);
    assert.equal(result.facilityDecision.recognition.category, 'historical_site');
    assert.equal(result.vertical, null);
    assert.equal(result.facilityDecision.suitability.reason, 'historical_site_not_service_premises');
    assert.equal(result.facilityDecision.admission.status, 'rejected');
    assert.equal(result.admitted, false);
    assert.equal(result.deferred, false, 'a website is not the gate excluding a historical marker');
  }
});

test('historic operating facilities and nearby landmark mentions keep their observed category', () => {
  const result = decision({ name: 'Historic Mill Manufacturing', placeTypes: ['factory'],
    description: 'Located near a historical marker.', discoveryQuery: 'factory historical landmark Manchester NH' });
  assert.equal(result.vertical, 'manufacturer');
  assert.equal(result.admitted, true);
  assert.equal(decision({ name: 'Historic University', placeTypes: ['university', 'tourist_attraction'] }).admitted, true);
});

test('structured categories recognize suitable facilities without website investigation', () => {
  for (const [type, vertical] of [['school', 'school'], ['primary_school', 'school'], ['secondary_school', 'school'],
    ['university', 'campus'], ['college', 'campus'], ['car_dealer', 'dealership'], ['restaurant', 'restaurant'], ['cafe', 'restaurant']]) {
    const result = decision({ placeTypes: ['point_of_interest', type] });
    assert.equal(result.vertical, vertical); assert.equal(result.admitted, true, type);
    assert.equal(result.facilityDecision.procurement.independentPurchasingAuthority, false);
    assert.equal(result.facilityDecision.admission.downstreamAuthorized, false);
  }
  assert.equal(decision({ name: 'Granite Manufacturing' }).vertical, 'manufacturer');
  assert.equal(decision({ name: 'Granite Logistics Facility' }).vertical, 'warehouse');
  assert.equal(decision({ name: 'Granite Cafe' }).admitted, true);
});

test('cycle-4 dental listing shapes receive medical-office research classification only', () => {
  const observed = [
    ['Merrimack Smiles', ['dentist', 'health'], '75 Daniel Webster Hwy, Merrimack, NH 03054, USA'],
    ['Dental Designs of New England', ['dentist', 'doctor', 'health'], '7 Continental Blvd, Merrimack, NH 03054, USA'],
    ['My Merrimack Dentist - Yelena Popkova DDS', ['dentist', 'health'], '32 Daniel Webster Hwy #13, Merrimack, NH 03054, USA'],
    ['Brar Family Dentistry', ['dentist', 'doctor', 'health'], '25 Loop Rd, Merrimack, NH 03054, USA'],
    ['Shewemi Family Dental', ['dentist', 'health'], '704 Milford Rd #7, Merrimack, NH 03054, USA'],
    ['Something To Smile About', ['dentist', 'health'], '301 Daniel Webster Hwy, Merrimack, NH 03054, USA'],
    ['Merrimack Dental Associates', ['health'], '170 S River Rd Bldg 2, Bedford, NH 03110, USA'],
    ['Pleasant Smiles Dental', ['dentist', 'health'], '583 Daniel Webster Hwy, Merrimack, NH 03054, USA'],
  ];
  for (const [name, placeTypes, address] of observed) {
    const row = candidate({ name, placeTypes, address, source: 'google_places',
      discoveryQuery: 'dental office merrimack NH' });
    const result = evaluateReplenishmentAdmission(row, { ...context, missionCities: ['Merrimack', 'Bedford'] });
    assert.equal(result.vertical, 'medical', name);
    assert.equal(result.facilityDecision.recognition.category, 'medical_office', name);
    assert.equal(result.facilityDecision.version, 'anchor-facility-research-v3');
    assert.equal(result.admitted, true, name);
    assert.equal(result.facilityDecision.procurement.status, 'unverified', name);
    assert.deepEqual(result.facilityDecision.procurement.missingEvidence, ['purchasing_authority_and_service_scope']);
    assert.equal(result.facilityDecision.admission.independentSalesOpportunity, false);
    assert.equal(result.facilityDecision.admission.downstreamAuthorized, false);
  }
});

test('specific medical-office evidence is required and its provenance is explicit', () => {
  assert.deepEqual(decision({ name: 'Granite Smiles', placeTypes: ['dentist', 'health'] }).facilityDecision.recognition.evidence,
    [{ field: 'google_place_type', value: 'dentist' }]);
  assert.equal(decision({ name: 'Granite Physician Group', placeTypes: ['doctor', 'health'] }).vertical, 'medical');
  for (const name of ['Granite Dental Associates', 'Granite Family Dental', 'Granite Dentistry',
    'Granite Medical Office', 'Granite Physicians Clinic']) {
    const recognition = decision({ name, placeTypes: ['health'] }).facilityDecision.recognition;
    assert.equal(recognition.category, 'medical_office', name);
    assert.equal(recognition.evidence[0].field, 'observed_business_identity', name);
  }
  for (const extra of [
    { name: 'Granite Wellness', placeTypes: ['health'] },
    { name: 'Granite Services', placeTypes: ['health'], discoveryQuery: 'dental office Manchester NH' },
    { name: 'Granite Services', description: 'Across the street from a dental office.' },
    { name: 'Granite Dental Supplies', placeTypes: ['health'] },
    { name: 'Granite Dental Care Software', placeTypes: ['health'] },
    { name: 'Granite Dental Supplies', placeTypes: ['dentist', 'health'] },
    { name: 'Granite Animal Care', placeTypes: ['doctor', 'veterinary_care', 'health'] },
    { name: 'Granite Hospital', placeTypes: ['doctor', 'hospital', 'health'] },
  ]) {
    const result = decision(extra);
    assert.equal(result.facilityDecision.recognition.status, 'ambiguous', extra.name);
    assert.equal(result.admitted, false, extra.name);
  }
  const conflict = decision({ name: 'Granite Family Dental Cafe', placeTypes: ['dentist', 'cafe'] });
  assert.equal(conflict.facilityDecision.recognition.reason, 'conflicting_facility_categories');
  assert.equal(conflict.admitted, false);
});

test('medical recognition preserves geography, suitability, identity and mission gates', () => {
  for (const extra of [
    { name: 'Granite Dental Associates', address: '101 Main St, Nashua, NH 03060, USA' },
    { name: 'Granite Dental Associates', address: 'Manchester, NH 03101, USA' },
    { name: 'Granite Dental Associates', businessStatus: 'CLOSED_PERMANENTLY' },
    { name: 'Granite Dental Associates', description: 'Virtual-only care' },
    { name: 'Granite Dental Associates', website: '' },
  ]) assert.equal(decision(extra).admitted, false, JSON.stringify(extra));
  assert.equal(facility.evaluateFacilityResearch(candidate({ placeTypes: ['dentist'] }),
    { ...context, missionSegments: ['restaurant_foh'] }).reason, 'segment_mismatch');
  assert.equal(evaluateReplenishmentAdmission(candidate({ placeTypes: ['dentist'] }),
    { ...context, facilityResearchRecovery: false }).reason, 'unclassifiable_vertical');
  const rows = [candidate({ name: 'Granite Dental Associates', placeId: 'office-1', placeTypes: ['dentist'] }),
    candidate({ name: 'Granite Dental Associates', placeId: 'office-2', placeTypes: ['dentist'],
      address: '102 Fixture Way, Manchester, NH 03101, USA' })];
  assert.equal(resolveCandidateUniverse([], rows).companies.length, 1,
    'the existing business-domain resolution still deduplicates shared-domain observations');
  assert.equal(mergeIdentities(rows).length, 2,
    'facility-level place identities remain separate observations');
});

test('category recognition never overrides suitability exclusions', () => {
  for (const name of ['Granite Driving School', 'Academy of Health and Beauty', 'Granite BJJ and MMA Academy',
    'Synthetic Music School', "Synthetic Gymnastics Academy", 'Karate Academy']) {
    const result = decision({ name, placeTypes: ['school'] });
    assert.equal(result.facilityDecision.recognition.status, 'recognized');
    assert.equal(result.admitted, false, name); assert.equal(result.facilityDecision.suitability.status, 'unsuitable');
  }
  for (const extra of [{ name: 'Granite Self Storage', placeTypes: ['self_storage_facility'] },
    { name: 'Manufacturing Supplies Retail Store' }, { name: 'Manchester Food Truck', placeTypes: ['restaurant'] }])
    assert.equal(decision(extra).admitted, false);
  assert.equal(decision({ name: 'Central High School', placeTypes: ['school'], description: 'A high school with a music program.' }).admitted, true);
});

test('ordinal street names establish premises without weakening geography or other decisions', () => {
  for (const ordinal of ['1st', '2nd', '3rd', '4th', '22ND']) {
    const result = decision({ name: 'Synthetic Numbered Street School', placeTypes: ['primary_school'],
      address: `101 ${ordinal} Fixture St, Manchester, NH 03101, USA` });
    assert.equal(result.admitted, true, ordinal);
    assert.equal(result.facilityDecision.procurement.independentPurchasingAuthority, false);
    assert.equal(result.facilityDecision.admission.downstreamAuthorized, false);
  }
  for (const address of ['Manchester, NH 03101, USA', '101 234, Manchester, NH 03101, USA', 'PO Box 101, Manchester, NH 03101, USA']) {
    const result = decision({ placeTypes: ['primary_school'], address });
    assert.equal(result.admitted, false, address);
    assert.ok(result.facilityDecision.suitability.missingEvidence.includes('physical_service_premises'));
  }
  assert.equal(decision({ placeTypes: ['primary_school'], address: '101 3rd Fixture St, Manchester, England, UK' }).admitted, false);
  assert.equal(decision({ name: 'Synthetic Beauty School', placeTypes: ['school'],
    address: '101 3rd Fixture St, Manchester, NH 03101, USA' }).admitted, false);
});

test('ambiguous categories, operation and premises evidence remain explicit', () => {
  for (const extra of [{ name: 'Granite Works' }, { name: 'Granite Academy' },
    { name: 'University Administration', placeTypes: ['university'] },
    { name: 'Synthetic University Graduate School', placeTypes: ['university'] },
    { name: 'Online Autos', placeTypes: ['car_dealer'], address: 'Manchester, NH' }]) {
    const result = decision(extra); assert.equal(result.admitted, false); assert.equal(result.deferred, true);
  }
  const verified = { verified: true, source: 'synthetic-observed-lease', distinctServicePremises: true };
  assert.equal(decision({ name: 'University Administration', placeTypes: ['university'], verifiedBusinessAttributes: verified }).admitted, true);
  assert.equal(decision({ name: 'ABC', placeTypes: ['school'], businessStatus: 'CLOSED_PERMANENTLY' }).admitted, false);
  assert.equal(decision({ name: 'ABC', discoveryQuery: 'manufacturing facility Manchester NH', industry: 'manufacturer' }).vertical, null);
});

test('Manchester England and other states cannot match NH; ambiguous/conflicting geography defers', () => {
  const foreign = decision({ name: 'Synthetic Academy', placeTypes: ['school'],
    address: '1 Synthetic Road, Manchester, England, UK', city: 'Manchester' });
  assert.equal(foreign.reason, 'outside_geography');
  assert.equal(foreign.facilityDecision.geography.status, 'ineligible');
  for (const address of ['101 Fixture Way, Manchester, CT 06040, USA', '101 Fixture Way, Nashua, NH 03060, USA'])
    assert.equal(decision({ placeTypes: ['school'], address }).reason, 'outside_geography');
  for (const address of ['Manchester', 'Manchester, NH', '101 Fixture Way, Manchester'])
    assert.equal(decision({ placeTypes: ['school'], address }).facilityDecision.geography.status, 'deferred');
  const conflict = decision({ placeTypes: ['school'], addressComponents: [
    { short_name: 'GB', types: ['country'] }, { short_name: 'England', types: ['administrative_area_level_1'] }] });
  assert.equal(conflict.admitted, false);
  const structured = decision({ placeTypes: ['school'], address: '101 Fixture Way', addressComponents: [
    { short_name: 'US', types: ['country'] }, { short_name: 'NH', types: ['administrative_area_level_1'] },
    { short_name: 'Manchester', types: ['locality'] }] });
  assert.equal(structured.admitted, true);
});

test('mission membership and identity are independently required', () => {
  assert.equal(facility.evaluateFacilityResearch(candidate({ placeTypes: ['school'] }), { ...context, missionSegments: ['restaurant_foh'] }).reason, 'segment_mismatch');
  assert.equal(decision({ placeTypes: ['school'], website: '' }).admitted, false);
  assert.equal(facility.evaluateFacilityResearch(candidate({ placeTypes: ['school'] }), { ...context, missionCities: [] }).admitted, false);
});

test('default-off and non-Anchor/ordinary admission behavior are preserved', () => {
  assert.equal(facility.enabled('10', true, {}), false);
  assert.equal(facility.enabled('10', false, { [facility.FLAG]: 'true' }), false);
  assert.equal(facility.enabled('13', true, { [facility.FLAG]: 'true' }), false);
  const publicSchool = candidate({ name: 'Synthetic Public Elementary School', placeTypes: ['primary_school', 'school'], location: 'Manchester, NH' });
  assert.equal(evaluateReplenishmentAdmission(publicSchool, { ...context, facilityResearchRecovery: false }).reason, 'unclassifiable_vertical');
  assert.equal(evaluateReplenishmentAdmission(publicSchool, context).admitted, true);
  assert.equal(evaluateReplenishmentAdmission(publicSchool, { ...context, tenantId: '13' }).reason, 'unclassifiable_vertical');
});

test('district/campus relationships stay unverified and co-located organizations remain distinct', () => {
  const rows = [candidate({ name: 'Synthetic Manchester School District', placeId: 'district', website: 'syntheticdistrict.example' }),
    candidate({ name: 'Public Elementary School', placeId: 'elementary', website: 'syntheticdistrict.example', address: '102 Fixture Way, Manchester, NH 03101, USA' }),
    candidate({ name: 'Synthetic University Campus', placeId: 'unh1', website: 'campus.syntheticuniversity.example', address: '200 Fixture Way, Manchester, NH 03101, USA' }),
    candidate({ name: 'Synthetic University Graduate School', placeId: 'unh2', website: 'graduate.syntheticuniversity.example', address: '200 Fixture Way, Manchester, NH 03101, USA' }),
    candidate({ name: 'Synthetic Community College', placeId: 'mcc', website: 'syntheticcollege.example', address: '300 Fixture Way, Manchester, NH 03102, USA' }),
    candidate({ name: 'Synthetic Technology Academy', placeId: 'spark', website: 'syntheticacademy.example', address: '300 Fixture Way, Manchester, NH 03102, USA' })]
    .map(row => ({ ...row, facilityResearchRecovery: true }));
  assert.equal(resolveCandidateUniverse([], rows).companies.length, rows.length);
  assert.equal(mergeIdentities(rows).length, rows.length);
  for (const group of facility.potentialProcurementGroups(rows)) {
    assert.equal(group.verified, false); assert.equal(group.mergeFacilities, false);
    assert.equal(group.salesOpportunityGroupingAuthorized, false);
  }
  assert.equal(facility.procurementDecision(rows[1]).independentPurchasingAuthority, false);
});

test('previously deferred research tickets need separate review even when now recognizable', () => {
  const { claimedCompanies } = require('../services/scoutCandidateTicketDispatch');
  const claim = { reason: 'business_evidence_not_authorized', members: [candidate({
    name: 'Synthetic Primary School', placeId: 'synthetic-held', source: 'google_places', placeTypes: ['primary_school'] })] };
  const held = claimedCompanies([claim], '10', [], { holdExistingResearchDeferrals: true });
  assert.equal(held[0].researchDeferredReviewRequired, true);
  assert.equal(claimedCompanies([claim], '10')[0].researchDeferredReviewRequired, undefined);
  assert.equal(claimedCompanies([claim], '13', [], { holdExistingResearchDeferrals: true })[0].researchDeferredReviewRequired, undefined);
});
