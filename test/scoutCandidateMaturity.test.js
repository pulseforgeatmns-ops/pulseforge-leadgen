'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const m = require('../services/scoutCandidateMaturity');
const imp = require('../services/scoutCandidateMaturityImport');

const paths = { snapshotPath: '/workspace/work/scout-p0-032a-private/snapshot.txt',
  sourcePlanPath: '/workspace/work/scout-p0-033c-private/reconciled-source-plan.json',
  receiptPath: '/workspace/work/scout-p0-033d-private/state.json' };
const available = Object.values(paths).every(p => fs.existsSync(p));
const fixture = () => ({ id: 1, tenant_id: '10', location: '7 E Taggart Drive Suite E, Nashua NH', notes: '' });
const evidence = (candidate, dimension, payload, finding = 'supported', extra = {}) => imp.makeRecord({
  tenant_id: '10', research_candidate_id: String(candidate.id), premises_key: m.premisesKey(candidate),
  kind: 'evidence', dimension, finding, source_ref: `fixture:${dimension}:${JSON.stringify(payload)}`,
  source_observed_at: '2026-12-14T00:00:00Z', assessment_version: null,
  evidence_record_ids: [], conflict_record_ids: [], payload, ...extra });
const ready = candidate => [
  evidence(candidate, 'facility_identity', { applicablePremises: [m.researchFacilityId(candidate)] }),
  evidence(candidate, 'facility_category', { category: 'medical' }),
  evidence(candidate, 'geography', { city: 'Nashua', state: 'NH' }),
];

test('canonical hashing, address normalization, and suite distinction', () => {
  assert.equal(m.recordHash({ a: 1, b: 2 }), m.recordHash({ b: 2, a: 1 }));
  assert.equal(m.normalizedAddress('7 E Taggart Street Suite E'), m.normalizedAddress('7 E Taggart St. Ste. E'));
  assert.notEqual(m.premisesKey(fixture()), m.premisesKey({ ...fixture(), location: '7 E Taggart Dr Suite F, Nashua NH' }));
  const anchored = { ...fixture(), notes: '| facility_decision: {"procurement":{"facilityId":"site:1"}}' };
  assert.notEqual(m.premisesKey(anchored), m.premisesKey({ ...anchored, location: '7 E Taggart Dr Suite F, Nashua NH' }));
  assert.equal(m.premisesKey(anchored), m.premisesKey({ ...anchored, location: '7 E Taggart Dr Ste. E, Nashua NH' }));
  assert.notEqual(m.premisesKey(fixture()), m.premisesKey({ ...fixture(), id: 2 }));
  assert.match(m.premisesKey({ ...fixture(), location: '' }), /^unresolved:/);
});

test('no unsourced identity, cross-premises record, parent claim or conflicting category can mature', () => {
  const c = fixture();
  assert.equal(m.evaluateCandidate(c, []).maturity, 'source_identity_review');
  const rows = ready(c);
  assert.equal(m.evaluateCandidate(c, rows).maturity, 'source_identity_review'); // no verified premises relationship
  assert.throws(() => m.evaluateCandidate(c, [{ ...rows[0], tenant_id: '11' }]), /record_scope/);
  assert.throws(() => m.evaluateCandidate(c, [{ ...rows[0], premises_key: 'other' }]), /record_scope/);
  const scoped = { ...rows[0], payload: { applicablePremises: [null] } };
  assert.equal(m.evaluateCandidate(c, [scoped, ...rows.slice(1)]).maturity, 'source_identity_review');
  const conflict = [...rows, evidence(c, 'facility_category', { category: 'school' })];
  assert.equal(m.evaluateCandidate(c, conflict).targetProfileFit, 'unknown');
});

test('approved fit is independent of outsourced demand and outbound authority', () => {
  const c = { ...fixture(), notes: '| facility_decision: {"procurement":{"facilityId":"site:1"}}' };
  const rows = ready(c);
  const a = m.evaluateCandidate(c, rows);
  assert.equal(a.maturity, 'relationship_prospect');
  assert.equal(a.potentialServiceApplicability, 'supported');
  assert.equal(a.commercial.outsourced_cleaning, 'unknown');
  assert.equal(a.commercial.purchasing_authority, 'unknown');
  assert.equal(a.definitiveCommercialQualification, 'unchanged');
  assert.equal(a.outreachAuthorization, 'unauthorized');
  assert.equal(m.currentProjection(c, rows).assessmentHistory.length, 0);
  const parent = evidence(c, 'purchasing_authority', { subjectScope: 'organization', applicablePremises: ['other'] });
  assert.equal(m.evaluateCandidate(c, [...rows, parent]).commercial.purchasing_authority, 'unknown');
  assert.equal(m.evaluateCandidate(c, [...rows, { ...parent, payload: { ...parent.payload, applicablePremises: [m.premisesKey(c)] } }])
    .commercial.purchasing_authority, 'supported');
});

test('explicit correction preserves history while resolving a superseded fact', () => {
  const c = { ...fixture(), notes: '| facility_decision: {"procurement":{"facilityId":"site:1"}}' };
  const rows = ready(c);
  const wrong = evidence(c, 'facility_category', { category: 'school' });
  assert.equal(m.evaluateCandidate(c, [...rows, wrong]).targetProfileFit, 'unknown');
  const correction = evidence(c, 'facility_category', { category: 'medical', resolution: 'supersedes' },
    'supported', { conflict_record_ids: [wrong.id, rows[1].id] });
  const projection = m.currentProjection(c, [...rows, wrong, correction]);
  assert.equal(projection.targetProfileFit, 'supported');
  assert.equal(projection.evidenceConflicts.length, 1);
});

test('restaurant fit means front-of-house potential, never confirmed scope', () => {
  const c = { ...fixture(), notes: '| facility_decision: {"procurement":{"facilityId":"site:1"}}' };
  const rows = ready(c); rows[1] = evidence(c, 'facility_category', { category: 'restaurant' });
  const a = m.evaluateCandidate(c, rows);
  assert.equal(a.serviceSegment, 'restaurant_foh');
  assert.equal(a.commercial.confirmed_cleaning_scope, 'unknown');
  rows[1] = evidence(c, 'facility_category', { category: 'restaurant_boh' });
  assert.equal(m.evaluateCandidate(c, rows).targetProfileFit, 'unknown');
  rows[1] = evidence(c, 'facility_category', { category: 'early_learning' });
  assert.equal(m.evaluateCandidate(c, rows).maturity, 'relationship_prospect');
});

test('retained cohort import verifies every artifact and produces four sourced relationships', { skip: !available }, () => {
  const bundle = imp.buildRetainedImport(paths);
  assert.equal(bundle.results.length, 25);
  assert.deepEqual(bundle.results.filter(x => x.result.maturity === 'relationship_prospect').map(x => x.candidate.id),
    [90, 93, 103, 110]);
  assert.ok(bundle.results.every(x => x.result.commercial.purchasing_authority === 'unknown'
    && x.result.commercial.confirmed_cleaning_scope === 'unknown'
    && x.result.outreachAuthorization === 'unauthorized'));
  const again = imp.buildRetainedImport(paths);
  assert.deepEqual(bundle, again);
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'scout-maturity-'));
  try {
    const altered = { ...paths, sourcePlanPath: path.join(dir, 'plan.json') };
    fs.writeFileSync(altered.sourcePlanPath, fs.readFileSync(paths.sourcePlanPath, 'utf8').replace('Lamprey', 'Other'));
    assert.throws(() => imp.buildRetainedImport(altered), /source_plan_checksum/);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});
