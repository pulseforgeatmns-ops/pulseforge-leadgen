'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const crypto = require('node:crypto');
const Module = require('node:module');
const path = require('node:path');
const { COHORT_IDS, TENANT, MISSION, GRANT } = require('../services/scoutCommercialQualificationPreview');
const provenance = require('../services/scoutCommercialSourceProvenance');

function fixture() {
  const candidates = COHORT_IDS.map(id => {
    const name = id === 87 ? 'Example Clinic' : `Other Clinic ${id}`;
    return { id, tenant_id: TENANT, research_mission_id: MISSION, grant_id: GRANT,
      company: name, website_url: id === 87 ? 'exampleclinic.org' : `other-${id}.org`,
      domain: id === 87 ? 'exampleclinic.org' : `other-${id}.org`,
      location: '123 Main St, Nashua, NH 03060', vertical: 'medical',
      retainedEvidence: { facilityDecision: { procurement: { facilityId: `facility-${id}`,
        name, address: '123 Main St, Nashua, NH 03060' } } } };
  });
  const snapshot = { database: 'pulseforge_production', transactionReadOnly: 'on', tenantId: TENANT,
    researchMissionId: MISSION, researchGrantId: GRANT, candidates };
  const snapshotSha = crypto.createHash('sha256').update(JSON.stringify(snapshot)).digest('hex');
  const filename = path.resolve(__dirname, '../services/scoutCommercialSourceVerification.js');
  const source = fs.readFileSync(filename, 'utf8').replace(
    "const { SNAPSHOT_SHA, LIMITS, resolvePublicHost, httpsTransport } = require('./scoutCommercialEvidenceCollection');",
    `const { LIMITS, resolvePublicHost, httpsTransport } = require('./scoutCommercialEvidenceCollection'); const SNAPSHOT_SHA = '${snapshotSha}';`);
  const compiled = new Module(filename, module);
  compiled.filename = filename; compiled.paths = module.paths; compiled._compile(source, filename);
  const baselinePlan = { tenantId: TENANT, researchMissionId: MISSION, snapshotSha256: snapshotSha,
    candidates: COHORT_IDS.map(candidateId => ({ candidateId, relationships: [], observedPages: [],
      unresolvedSourceIdentity: [], verificationSeed: candidateId === 87
        ? { candidateId: 87, sourceType: 'facility_website', sourceUrl: 'https://exampleclinic.org/',
          pathPrefix: '/' } : null })) };
  const issued = Date.parse('2026-12-14T01:00:00Z');
  const authority = { tenantId: TENANT, researchMissionId: MISSION, candidateIds: [...COHORT_IDS],
    snapshotSha256: snapshotSha, baselinePlanSha256: provenance.sourcePlanSha256(baselinePlan),
    mode: 'isolated_source_verification', authorizationRef: 'SCOUT-P0-033A:fixture',
    issuedAt: new Date(issued).toISOString(), expiresAt: new Date(issued + 86400000).toISOString(),
    maxRequestsPerCandidate: 8, maxPagesPerCandidate: 4, maxTotalRequests: 200,
    maxProviderUsd: 0, permittedSeedSources: [{ candidateId: 87,
      sourceType: 'facility_website', sourceUrl: 'https://exampleclinic.org/', pathPrefix: '/' }],
    permittedLinkTypes: ['parent_website', 'district_website', 'procurement_portal'],
    permissions: { discovery: false, enrichment: false, persistence: false, preparation: false,
      outbound: false, commercialCollection: false, qualification: false } };
  return { implementation: compiled.exports, snapshot, baselinePlan, authority, issued };
}

test('source-verification authority is distinct, exact, short-lived and seed-bound', () => {
  const { implementation, snapshot, baselinePlan, authority, issued } = fixture();
  const check = (value, reason) => assert.throws(() => implementation.assertVerificationAuthority(
    value, snapshot, baselinePlan, issued + 1000), reason);
  assert.doesNotThrow(() => implementation.assertVerificationAuthority(authority, snapshot,
    baselinePlan, issued + 1000));
  check({ ...authority, mode: 'isolated_collection_preview' }, /scope_or_mode/);
  check({ ...authority, tenantId: '11' }, /scope_or_mode/);
  check({ ...authority, candidateIds: COHORT_IDS.slice(1) }, /scope_or_mode/);
  check({ ...authority, expiresAt: new Date(issued + 86400001).toISOString() }, /expiry/);
  check({ ...authority, maxTotalRequests: 201 }, /ceilings/);
  check({ ...authority, maxProviderUsd: 0.01 }, /ceilings/);
  check({ ...authority, permissions: { ...authority.permissions, qualification: true } }, /permissions/);
  check({ ...authority, researchGrantId: 'research-grant' }, /permissions/);
  check({ ...authority, permittedSeedSources: [{ candidateId: 87,
    sourceType: 'facility_website', sourceUrl: 'https://unrelated.org/', pathPrefix: '/' }] }, /seed_scope/);
  assert.throws(() => implementation.assertVerificationAuthority(authority, snapshot,
    baselinePlan, issued + 86400000), /expiry/);
});

test('progressive verification reaches facility, parent and procurement without commercial decisions', async () => {
  const { implementation, snapshot, baselinePlan, authority, issued } = fixture();
  const calls = [], states = [];
  const bodies = {
    'exampleclinic.org': '<p>Example Clinic, 123 Main St, Nashua, NH 03060, is a clinic.</p>'
      + '<p>Example Clinic, 123 Main St, Nashua, NH 03060, is operated by '
      + '<a href="https://parenthealth.org/">Parent Health Inc</a>.</p>',
    'parenthealth.org': '<p>Example Clinic, 123 Main St, Nashua, NH 03060, is operated by Parent Health Inc.</p>'
      + '<p>Parent Health Inc procurement portal <a href="https://bids.parenthealth.org/">Procurement portal</a>.</p>',
    'bids.parenthealth.org': '<p>Parent Health Inc procurement portal lists Example Clinic, '
      + '123 Main St, Nashua, NH 03060.</p>',
  };
  const make = () => implementation.createSourceVerifier({ now: () => issued + 1000,
    implementationRevision: 'fixture-revision',
    checkpoint: state => states.push(structuredClone(state)),
    resolver: async () => [{ address: '8.8.8.8', family: 4 }],
    transport: async url => { calls.push(url.toString()); return { status: 200,
      headers: { 'content-type': 'text/html' }, body: bodies[url.hostname] || '' }; } });
  const result = await make().run({ authority, snapshot, baselinePlan });
  assert.deepEqual(calls, ['https://exampleclinic.org/', 'https://parenthealth.org/',
    'https://bids.parenthealth.org/']);
  assert.equal(states[0].receipt.requestCount, 0);
  assert.equal(result.receipt.requestCount, calls.length);
  assert.equal(result.receipt.pageCount, 3);
  assert.equal(result.receipt.candidates.length, 25);
  assert.deepEqual(result.sourcePlan.candidates[0].relationships.map(x => x.verificationStatus),
    ['verified', 'verified', 'verified']);
  assert.ok(result.sourcePlan.candidates[0].relationships.every(x => x.supportingEvidenceRef
    && x.applicablePremises[0] === 'facility-87'));
  assert.deepEqual(result.sourcePlan.candidates[0].unresolvedSourceIdentity, []);
  assert.equal(result.receipt.sourcePlanSha256, provenance.sourcePlanSha256(result.sourcePlan));
  assert.equal(result.receipt.paidProviderUsd, 0);
  assert.equal(result.sourcePlan.commercialDecisions, undefined);
  assert.ok(!('evidenceByCandidate' in states.at(-1)));
  assert.deepEqual((await make().run({ authority, snapshot, baselinePlan })).sourcePlan,
    result.sourcePlan);
});

test('offline verification plan is deterministic and leaves unknown shared-host paths blocked', () => {
  const { implementation, snapshot, baselinePlan } = fixture();
  const first = implementation.prepareVerificationPlan(snapshot, baselinePlan);
  const second = implementation.prepareVerificationPlan(snapshot, baselinePlan);
  assert.deepEqual(first, second);
  assert.equal(first.candidates.length, 25);
  assert.ok(first.candidates.every(x => x.verificationSeed?.candidateId === x.candidateId));
  assert.equal(provenance.sourcePlanSha256(first), provenance.sourcePlanSha256(second));
});

test('shared-host paths stay isolated and unrelated redirects are not followed', async () => {
  const { implementation, snapshot, baselinePlan, authority, issued } = fixture();
  const candidate = snapshot.candidates.find(x => x.id === 94);
  candidate.company = 'Bedford High School'; candidate.location = '47 Nashua Rd, Bedford, NH 03110';
  candidate.website_url = 'sites.google.com/view/bedford-high/'; candidate.domain = 'sites.google.com';
  candidate.retainedEvidence.facilityDecision.procurement.name = candidate.company;
  candidate.retainedEvidence.facilityDecision.procurement.address = candidate.location;
  baselinePlan.candidates.find(x => x.candidateId === 94).observedPages =
    ['https://sites.google.com/view/bedford-high/'];
  baselinePlan.candidates.find(x => x.candidateId === 94).verificationSeed =
    { candidateId: 94, sourceType: 'facility_website',
      sourceUrl: 'https://sites.google.com/view/bedford-high/', pathPrefix: '/view/bedford-high/' };
  authority.snapshotSha256 = crypto.createHash('sha256').update(JSON.stringify(snapshot)).digest('hex');
  authority.baselinePlanSha256 = provenance.sourcePlanSha256(baselinePlan);
  // This fixture recompiles the pinned SHA after changing its synthetic snapshot.
  const source = fs.readFileSync(path.resolve(__dirname, '../services/scoutCommercialSourceVerification.js'), 'utf8')
    .replace("const { SNAPSHOT_SHA, LIMITS, resolvePublicHost, httpsTransport } = require('./scoutCommercialEvidenceCollection');",
      `const { LIMITS, resolvePublicHost, httpsTransport } = require('./scoutCommercialEvidenceCollection'); const SNAPSHOT_SHA = '${authority.snapshotSha256}';`);
  const filename = path.resolve(__dirname, '../services/scoutCommercialSourceVerification.js');
  const compiled = new Module(filename, module); compiled.filename = filename;
  compiled.paths = module.paths; compiled._compile(source, filename);
  baselinePlan.snapshotSha256 = authority.snapshotSha256;
  authority.baselinePlanSha256 = provenance.sourcePlanSha256(baselinePlan);
  authority.permittedSeedSources = [{ candidateId: 94, sourceType: 'facility_website',
    sourceUrl: 'https://sites.google.com/view/bedford-high/', pathPrefix: '/view/bedford-high/' }];
  const calls = [];
  const result = await compiled.exports.createSourceVerifier({ now: () => issued + 1000,
    implementationRevision: 'fixture-revision',
    checkpoint: () => {}, resolver: async () => [{ address: '8.8.8.8', family: 4 }],
    transport: async url => { calls.push(url.toString()); return { status: 302,
      headers: { location: '/view/another-school/' }, body: '' }; } })
    .run({ authority, snapshot, baselinePlan });
  assert.deepEqual(calls, ['https://sites.google.com/view/bedford-high/']);
  assert.ok(result.receipt.candidates.find(x => x.candidateId === 94).failures
    .includes('redirect_outside_source_boundary'));
  assert.equal(result.sourcePlan.candidates.find(x => x.candidateId === 94).verifiedFacilitySource, false);
  const matched = await compiled.exports.createSourceVerifier({ now: () => issued + 1000,
    implementationRevision: 'fixture-revision', checkpoint: () => {},
    resolver: async () => [{ address: '8.8.8.8', family: 4 }],
    transport: async () => ({ status: 200, headers: { 'content-type': 'text/html' },
      body: '<p>Bedford High School, 47 Nashua Rd, Bedford, NH 03110, is a high school.</p>' }) })
    .run({ authority, snapshot, baselinePlan });
  assert.equal(matched.sourcePlan.candidates.find(x => x.candidateId === 94).verifiedFacilitySource, true);
});

test('HTTP success and script-injected links do not verify or traverse a source', async () => {
  const { implementation, snapshot, baselinePlan, authority, issued } = fixture();
  const calls = [];
  const result = await implementation.createSourceVerifier({ now: () => issued + 1000,
    implementationRevision: 'fixture-revision', checkpoint: () => {},
    resolver: async () => [{ address: '8.8.8.8', family: 4 }],
    transport: async url => { calls.push(url.toString()); return { status: 200,
      headers: { 'content-type': 'text/html' }, body: '<p>Welcome to our website.</p>'
        + '<script><p>Example Clinic, 123 Main St, Nashua, NH 03060, is operated by '
        + '<a href="https://unrelated.org/">Unrelated Inc</a>.</p></script>' }; } })
    .run({ authority, snapshot, baselinePlan });
  assert.deepEqual(calls, ['https://exampleclinic.org/']);
  assert.equal(result.sourcePlan.candidates[0].relationships[0].verificationStatus, 'unverified');
  assert.equal(result.receipt.pageCount, 1);
});

test('independent facility procurement links can verify without inventing a parent', async () => {
  const { implementation, snapshot, baselinePlan, authority, issued } = fixture();
  authority.permittedLinkTypes = ['vendor_registration'];
  const calls = [];
  const result = await implementation.createSourceVerifier({ now: () => issued + 1000,
    implementationRevision: 'fixture-revision', checkpoint: () => {},
    resolver: async () => [{ address: '8.8.8.8', family: 4 }],
    transport: async url => { calls.push(url.toString()); return { status: 200,
      headers: { 'content-type': 'text/html' }, body: url.hostname === 'exampleclinic.org'
        ? '<p>Example Clinic, 123 Main St, Nashua, NH 03060, is a clinic.</p>'
          + '<p>Example Clinic vendor registration <a href="https://vendors.exampleclinic.org/">'
          + 'Vendor registration</a> applies to Example Clinic, 123 Main St, Nashua, NH 03060.</p>'
        : '<p>Example Clinic vendor registration lists Example Clinic, '
          + '123 Main St, Nashua, NH 03060.</p>' }; } })
    .run({ authority, snapshot, baselinePlan });
  assert.deepEqual(calls, ['https://exampleclinic.org/', 'https://vendors.exampleclinic.org/']);
  assert.deepEqual(result.sourcePlan.candidates[0].relationships.map(x => x.verificationStatus),
    ['verified', 'verified']);
  assert.equal(result.sourcePlan.candidates[0].relationships[1].sourceType, 'vendor_registration');
});

test('private DNS answers stop before transport and retry attempts remain accounted', async () => {
  const { implementation, snapshot, baselinePlan, authority, issued } = fixture();
  let calls = 0;
  const blocked = await implementation.createSourceVerifier({ now: () => issued + 1000,
    implementationRevision: 'fixture-revision', checkpoint: () => {},
    resolver: async () => [{ address: '169.254.169.254', family: 4 }],
    transport: async () => { calls++; throw Error('transport_must_not_run'); } })
    .run({ authority, snapshot, baselinePlan });
  assert.equal(calls, 0);
  assert.equal(blocked.receipt.requestCount, 0);
  assert.ok(blocked.receipt.candidates[0].failures.some(x => x.startsWith('destination_rejected:')));
  const retried = await implementation.createSourceVerifier({ now: () => issued + 1000,
    implementationRevision: 'fixture-revision', checkpoint: () => {},
    resolver: async () => [{ address: '8.8.8.8', family: 4 }],
    transport: async () => (++calls === 1 ? { status: 503, headers: {}, body: '' }
      : { status: 200, headers: { 'content-type': 'text/html' }, body: '<p>No facility proof.</p>' }) })
    .run({ authority, snapshot, baselinePlan });
  assert.equal(retried.receipt.requestCount, 2);
  assert.equal(retried.receipt.retries, 1);
  assert.equal(retried.receipt.pageCount, 1);
  assert.equal(retried.sourcePlan.candidates[0].verifiedFacilitySource, false);
});

test('a fatal checkpoint failure keeps a durable failed receipt and forbids restart', async () => {
  const { implementation, snapshot, baselinePlan, authority, issued } = fixture();
  let state, throwOnce = true, calls = 0;
  const verifier = implementation.createSourceVerifier({ now: () => issued + 1000,
    implementationRevision: 'fixture-revision',
    checkpoint: value => { state = structuredClone(value);
      if (value.receipt.stage === 'request_initiated' && throwOnce) {
        throwOnce = false; throw Error('synthetic_storage_failure');
      } }, resolver: async () => [{ address: '8.8.8.8', family: 4 }],
    transport: async () => { calls++; return { status: 200, headers: { 'content-type': 'text/html' }, body: '' }; } });
  await assert.rejects(verifier.run({ authority, snapshot, baselinePlan }), /synthetic_storage_failure/);
  assert.equal(calls, 0);
  assert.equal(state.receipt.status, 'failed');
  assert.equal(state.receipt.requestCount, 1);
  await assert.rejects(verifier.run({ authority, snapshot, baselinePlan }), /one_pass_consumed/);
});
