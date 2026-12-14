'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { premisesKey, VERSION: MATURITY_VERSION } = require('../services/scoutCandidateMaturity');
const { makeRecord, buildRetainedImport } = require('../services/scoutCandidateMaturityImport');
const { POLICY_VERSION, routeCandidate, routeCohort, routingAssessmentRecord } =
  require('../services/scoutCandidateRouting');
const T = require('../config/anchorTriggerEventTargeting');

const paths = { snapshotPath: '/workspace/work/scout-p0-032a-private/snapshot.txt',
  sourcePlanPath: '/workspace/work/scout-p0-033c-private/reconciled-source-plan.json',
  receiptPath: '/workspace/work/scout-p0-033d-private/state.json' };
const haveRetained = Object.values(paths).every(p => fs.existsSync(p));
const TODAY = new Date().toISOString().slice(0, 10);
const OBSERVED = `${TODAY}T12:00:00.000Z`;
function candidate(id = 500, company = 'Granite Distribution', location = '100 Commerce Dr, Nashua, NH') {
  return { id, tenant_id: '10', company, location,
    notes: `| facility_decision: ${JSON.stringify({ procurement: { facilityId: `site:${id}` } })}` };
}
function record(c, dimension, finding, payload, extras = {}) {
  return makeRecord({ tenant_id: '10', research_candidate_id: String(c.id), premises_key: premisesKey(c),
    kind: 'evidence', dimension, finding, source_ref: 'https://granite.example/news',
    source_observed_at: OBSERVED, assessment_version: null, evidence_record_ids: [], conflict_record_ids: [],
    payload, ...extras });
}
function maturity(c, finding = 'unknown', refs = []) {
  return makeRecord({ tenant_id: '10', research_candidate_id: String(c.id), premises_key: premisesKey(c),
    kind: 'assessment', dimension: 'target_profile_fit', finding, source_ref: null,
    source_observed_at: null, assessment_version: MATURITY_VERSION, evidence_record_ids: refs,
    conflict_record_ids: [], payload: { fixture: true } });
}
function statement(company, category, address = '100 Commerce Dr', city = 'Nashua') {
  const at = `${address} in ${city}, NH`;
  const s = {
    active_purchasing_or_renewal: `${company} invites bids for janitorial services at ${at} through ${TODAY}.`,
    opening_or_expansion: `${company} opened a new warehouse at ${at} on ${TODAY}.`,
    regulatory_or_compliance: `${company} was cited for facility sanitation violations at ${at} on ${TODAY}.`,
    construction_turnover_or_occupancy: `${company} completed a new warehouse at ${at} on ${TODAY}.`,
    hiring_shortage: `${company} reported unfilled custodial positions at ${at} as of ${TODAY}.`,
  };
  return s[category];
}
function trigger(c, category = 'opening_or_expansion', overrides = {}) {
  const url = 'https://granite.example/news';
  const event = { candidateId: c.id, premisesKey: premisesKey(c), applicablePremises: [premisesKey(c)],
    organizationName: c.company, facilityLocation: 'Nashua, NH', vertical: 'warehouse',
    primaryTriggerCategory: category, discoveryChannel: 'public_business_data', evidenceUrl: url,
    eventDate: TODAY, observedAt: OBSERVED, observedFacts: [statement(c.company, category)],
    sourceInvestigation: { status: 'retrieved', evidenceAuthority: 'source_page_excerpt',
      finalUrl: url, freshness: 'fresh' }, ...overrides };
  return record(c, 'trigger_event', 'supported', { triggerCandidate: event });
}
function categoryRecord(c, category = 'warehouse') { return record(c, 'facility_category', 'supported', { category }); }
function triggerOnly(c, category = 'opening_or_expansion', overrides = {}) {
  return [categoryRecord(c), maturity(c), trigger(c, category, overrides)];
}
function combined(c) {
  const category = categoryRecord(c);
  const identity = record(c, 'facility_identity', 'supported', { applicablePremises: [`site:${c.id}`] });
  const geography = record(c, 'geography', 'supported', { city: 'Nashua', state: 'NH' });
  return [category, identity, geography, maturity(c, 'supported', [category.id, identity.id, geography.id]), trigger(c)];
}

test('relationship routing requires neither outsourced cleaning nor buying intent', () => {
  const c = candidate();
  const rows = combined(c).slice(0, 4);
  const routed = routeCandidate(c, rows);
  assert.equal(routed.pathway, 'relationship_only');
  assert.equal(routed.triggerPathway, 'no_verified_trigger');
  assert.equal(routed.priority.purchasingAuthority, 'unknown');
  assert.equal(routed.priority.confirmedCleaningScope, 'unknown');
  assert.equal(routed.priority.buyingIntent, 'unverified');
  assert.equal(routed.enrichmentReviewRecommendation, 'separate_governed_review');
  assert.ok(routed.executionRestrictions.includes('no_outbound'));
  assert.equal(routed.priority.definitiveQualification, 'unchanged');
  assert.equal(JSON.stringify(routeCandidate(c, [...rows].reverse())), JSON.stringify(routed));
});

test('valid operational trigger works independently and combines with relationship fit', () => {
  const c = candidate();
  const only = routeCandidate(c, triggerOnly(c));
  assert.equal(only.pathway, 'trigger_only');
  assert.equal(only.triggerCategory, 'opening_or_expansion');
  assert.equal(only.triggerType, 'operational_trigger');
  assert.equal(only.enrichmentReviewRecommendation, 'none');
  assert.equal(only.priority.buyingIntent, 'unverified');
  const both = routeCandidate(c, combined(c));
  assert.equal(both.pathway, 'both');
  assert.equal(both.targetFitEvidenceRefs.length, 3);
  const assessment = routingAssessmentRecord(c, both);
  assert.equal(assessment.assessment_version, POLICY_VERSION);
  assert.equal(assessment.evidence_record_ids.length, 4);
  assert.deepEqual(routingAssessmentRecord(c, both), assessment);
});

test('purchasing clue and verified procurement differ from operational signals', () => {
  const c = candidate();
  const clue = routeCandidate(c, triggerOnly(c, 'active_purchasing_or_renewal'));
  assert.equal(clue.triggerType, 'purchasing_clue');
  assert.equal(clue.priority.buyingIntent, 'unverified');
  const url = 'https://granite.example/news';
  const gov = trigger(c, 'active_purchasing_or_renewal', {
    discoveryChannel: 'government_procurement', opportunityStatus: 'open',
    procurement: { status: 'open', statusAuthority: 'verified', solicitationId: 'NH-1',
      officialUrl: url, issuingOrganization: c.company, title: 'Janitorial services',
      submissionDeadline: `${TODAY}T23:59:00Z`, placeOfPerformance: 'Nashua, NH' },
  });
  const confirmed = routeCandidate(c, [categoryRecord(c), maturity(c), gov]);
  assert.equal(confirmed.triggerType, 'confirmed_cleaning_procurement');
  assert.equal(confirmed.priority.definitiveQualification, 'unchanged');
});

test('source freshness, exact premises, geography, category, exclusions and organization scope fail closed', () => {
  const c = candidate();
  const base = triggerOnly(c);
  const mutate = (update) => routeCandidate(c, [base[0], base[1],
    record(c, 'trigger_event', 'supported', { triggerCandidate: { ...base[2].payload.triggerCandidate, ...update } })]);
  assert.equal(mutate({ sourceInvestigation: { ...base[2].payload.triggerCandidate.sourceInvestigation,
    freshness: 'stale' } }).triggerPathway, 'evidence_review');
  assert.equal(mutate({ observedFacts: [statement(c.company, 'opening_or_expansion', '999 Other Rd')] })
    .triggerPathway, 'evidence_review');
  assert.equal(mutate({ facilityLocation: 'Bedford, NH' }).triggerPathway, 'evidence_review');
  assert.equal(mutate({ vertical: 'restaurant_boh' }).triggerPathway, 'evidence_review');
  const restaurant = record(c, 'trigger_event', 'supported', { triggerCandidate: {
    ...base[2].payload.triggerCandidate, vertical: 'restaurant' } });
  assert.equal(routeCandidate(c, [categoryRecord(c, 'restaurant'), maturity(c), restaurant]).triggerPathway,
    'evidence_review');
  assert.equal(mutate({ organizationName: 'Parent District' }).triggerPathway, 'evidence_review');
  const parent = record(c, 'organization_relationship', 'supported',
    { organizationName: 'Parent District', applicablePremises: [premisesKey(c)] });
  const parentEvent = record(c, 'trigger_event', 'supported', { triggerCandidate: {
    ...base[2].payload.triggerCandidate, organizationName: 'Parent District',
    observedFacts: [statement('Parent District', 'opening_or_expansion')] } });
  const parentRoute = routeCandidate(c, [...base.slice(0, 2), parent, parentEvent]);
  assert.equal(parentRoute.triggerPathway, 'supported');
  assert.ok(parentRoute.triggerEvidenceRefs.includes(parent.id));
  assert.throws(() => routeCandidate(c, [base[0], base[1], { ...base[2], tenant_id: '11' }]), /record_scope/);
});

test('ambiguous identity and conflicts block unsupported routing', () => {
  const c = candidate();
  const rows = combined(c);
  const other = record(c, 'facility_category', 'supported', { category: 'school' });
  assert.equal(routeCandidate(c, [...rows, other]).pathway, 'blocked');
  const wrong = { ...rows[4], finding: 'conflicted', conflict_record_ids: [rows[4].id] };
  assert.equal(routeCandidate(c, [...rows.slice(0, 4), wrong]).triggerPathway, 'blocked_conflicting_evidence');
  const unclear = { ...c, notes: '' };
  assert.equal(routeCandidate(unclear, [maturity(unclear)]).pathway, 'evidence_review');
  assert.throws(() => routeCohort([{ candidate: c, records: rows }, { candidate: c, records: rows }]), /duplicate_candidate/);
});

test('explicit trigger correction retains history without hiding unresolved conflicts', () => {
  const c = candidate();
  const [category, assessment, original] = triggerOnly(c);
  const correction = record(c, 'trigger_event', 'supported',
    { ...original.payload, resolution: 'supersedes' }, { conflict_record_ids: [original.id] });
  assert.equal(routeCandidate(c, [category, assessment, original, correction]).triggerPathway, 'supported');
  const conflict = record(c, 'trigger_event', 'contradicted', { reason: 'source_disputed' });
  assert.equal(routeCandidate(c, [category, assessment, original, conflict]).triggerPathway,
    'blocked_conflicting_evidence');
});

test('existing 30-slot allocation and hiring cap are advisory and preserved', () => {
  const categories = Object.entries(T.TRIGGER_CATEGORY_ALLOCATION).flatMap(([category, n]) =>
    Array.from({ length: n }, () => category));
  const rows = categories.map((category, i) => {
    const c = candidate(600 + i, `Granite Distribution ${600 + i}`);
    return { candidate: c, records: triggerOnly(c, category) };
  });
  const result = routeCohort(rows);
  assert.equal(result.candidateCount, 30);
  assert.deepEqual(result.allocationPreview.qualifiedByCategory, T.TRIGGER_CATEGORY_ALLOCATION);
  assert.equal(result.allocationPreview.qualifiedTotal, 30);
  assert.ok(result.allocationPreview.hiringShortageShare <= T.HIRING_SHORTAGE_MAX_SHARE);
  assert.equal(result.allocationPreview.complete, true);
  assert.equal(result.assessments.filter(x => x.allocationPreview?.accepted).length, 30);
});

test('retained cohort yields four relationship routes and no verified trigger', { skip: !haveRetained }, () => {
  const imported = buildRetainedImport(paths);
  const input = imported.results.map(x => ({ candidate: x.candidate, records: [...x.evidence, x.assessment] }));
  const routed = routeCohort(input);
  assert.equal(routed.candidateCount, 25);
  assert.deepEqual(routed.assessments.filter(x => x.relationshipPathway === 'supported')
    .map(x => x.researchCandidateId), [90, 93, 103, 110]);
  assert.equal(routed.assessments.filter(x => x.triggerPathway === 'supported').length, 0);
  assert.equal(routed.assessments.filter(x => x.pathway === 'evidence_review').length, 21);
  assert.ok(routed.assessments.every(x => x.priority.definitiveQualification === 'unchanged'
    && x.executionRestrictions.includes('no_outbound')));
  assert.deepEqual(routeCohort([...input].reverse()).assessments, routed.assessments);
});
