'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { createRequire } = require('node:module');
// Execute the production pure projection without importing leadgen, DB or providers.
const file = path.join(__dirname, '../scripts/promoteUnenriched.js');
const source = fs.readFileSync(file, 'utf8');
const body = source.slice(source.indexOf('function babrunPromotionContactResolution('), source.indexOf('\nasync function promoteRecord('));
const localRequire = createRequire(file);
// Modules promoteRecordScoped may require while still using injected verify/enrich (real policy path).
const PROMOTE_RECORD_SANDBOX_MODULES = Object.freeze([
  '../utils/canonicalEmailEligibility',
  '../utils/governedContactEligibility',
  '../utils/scoutUnenrichedQueueHygiene',
  '../utils/scoutEnrichmentEligibility',
  '../utils/replenishmentPaidVerification',
  '../services/scoutFacilityBuyerEvidenceCompletion',
]);
const resolve = new Function('require', body + '; return babrunPromotionContactResolution;')(module => {
  assert.ok(['../utils/babrunContactClassification', '../utils/canonicalEmailEligibility', '../utils/babrunScoutContactEvidence'].includes(module));
  return localRequire(module);
});
const verification = { emailVerified: true, emailStatus: 'valid', emailVerificationMethod: 'fixture', verifiedAt: '2026-10-17T00:00:00.000Z' };
const owner = { email: 'maya@sampleco.example', contact: 'Maya Chen', title: 'Owner', source: ['hunter'] };
function state(enriched, receipt = verification) { return resolve({ enriched, verification: receipt, officialDomain: 'sampleco.example' }).contactResolution.finalState; }

test('first-party employee is not a founder', () => {
  assert.equal(state({ ...owner, title: 'Receptionist', source: ['scraped'], sourceUrl: 'https://sampleco.example/team' }), 'REVIEW_REQUIRED');
});
for (const title of ['Assistant to Founder', 'Vice President', 'Owner Relations Manager']) test(`${title} is not ownership evidence`, () => {
  assert.equal(state({ ...owner, title }), 'REVIEW_REQUIRED');
});
for (const status of ['risky', 'catchall', 'unknown', 'invalid']) test(`inconsistent verified flag cannot override ${status}`, () => {
  assert.notEqual(state(owner, { ...verification, emailStatus: status }), 'VERIFIED_FOUNDER_EMAIL');
});
test('explicit reject cannot become verified founder', () => assert.notEqual(state(owner, { ...verification, reject: true }), 'VERIFIED_FOUNDER_EMAIL'));
test('supported named owner remains eligible', () => {
  for (const source of ['hunter', 'prospeo', 'scraped', 'website_email']) {
    assert.equal(state({ ...owner, source: [source], sourceUrl: 'https://sampleco.example/about' }), 'VERIFIED_FOUNDER_EMAIL');
  }
});
test('role inbox remains role, even for a named owner', () => assert.equal(state({ ...owner, email: 'info@sampleco.example' }), 'VERIFIED_ROLE_EMAIL'));
test('third-party or ambiguous provenance never gains first-party ownership', () => {
  assert.equal(state({ ...owner, source: ['third_party'], sourceUrl: 'https://sampleco.example/about' }), 'REVIEW_REQUIRED');
  assert.equal(state({ ...owner, source: ['hunter', 'third_party'] }), 'REVIEW_REQUIRED');
});
test('generic placeholder names cannot gain founder evidence', () => assert.equal(state({ ...owner, email: 'owner@sampleco.example', contact: 'Owner' }), 'REVIEW_REQUIRED'));
test('receipt retains exact email binding, source and verification timestamps', () => {
  const result = resolve({ enriched: owner, verification, officialDomain: 'sampleco.example' });
  assert.equal(result.contactResolution.bestEmail, owner.email);
  assert.equal(result.contactResolution.contactName, owner.contact);
  assert.equal(result.contactResolution.verification.verifiedAt, verification.verifiedAt);
  assert.equal(result.sendableFounder, true);
});

test('stale selected evidence cannot supply missing current name/title', () => {
  assert.equal(state({ ...owner, contact: '', title: '', scoutContactEvidence: {
    email: owner.email, contactName: 'Maya Chen', contactTitle: 'Founder', source: 'hunter', companyDomain: 'sampleco.example',
  } }), 'REVIEW_REQUIRED');
});
test('changed selected email cannot borrow owner attribution from a previous address', () => {
  assert.equal(state({ ...owner, email: 'someoneelse@sampleco.example', scoutContactEvidence: {
    email: owner.email, contactName: 'Maya Chen', contactTitle: 'Founder', source: 'hunter', companyDomain: 'sampleco.example',
  } }), 'REVIEW_REQUIRED');
});
test('first-party source for another company is not attribution for the selected company', () => {
  assert.equal(state({ ...owner, source: ['scraped'], sourceUrl: 'https://another.example/team' }), 'REVIEW_REQUIRED');
});

for (const tenantId of [10, 13, 17]) test(`actual promotion persists classification only for Babrun (tenant ${tenantId})`, async () => {
  const vm = require('node:vm');
  const missionGeography = localRequire('../utils/missionGeography');
  const queueHygieneForPromotion = localRequire('../utils/scoutUnenrichedQueueHygiene');
  const mergeBuyerEvidenceTelemetrySource = source.slice(
    source.indexOf('function mergeBuyerEvidenceTelemetry('),
    source.indexOf('\nfunction promotionServiceAreaMatch('),
  );
  const promoteBody = source.slice(source.indexOf('const refused ='), source.indexOf('\nasync function run()'));
  const context = {
    ...require('../utils/anchorResearchProviderPause'),
    ...localRequire('../utils/scoutContactResolutionIntent'),
    babrunPromotionContactResolution: resolve,
    configuredServiceAreas: () => [],
    promotionServiceAreaMatch: () => null,
    promotionAdmissionContext(clientConfig, missionPayload) {
      return queueHygieneForPromotion.admissionContextFromConfig(clientConfig, missionPayload || {});
    },
    resolveMissionAllowedCities: missionGeography.resolveMissionAllowedCities,
    normalizeVertical: value => value,
    pool: null,
    ensureBusinessNameShortColumns: async () => {},
    writeCompany: async () => 'company-fixture',
    console: { log() {} },
    require(module) {
      if (module === '../services/governedOutboundStore') return { GovernedOutboundStore: class {
        async candidateOwnership() { return null; } async suppression() { return null; }
      } };
      assert.ok(PROMOTE_RECORD_SANDBOX_MODULES.includes(module), `unexpected promote sandbox require: ${module}`);
      return localRequire(module);
    },
  };
  vm.runInNewContext(`${mergeBuyerEvidenceTelemetrySource}${promoteBody}; this.promote = promoteRecord;`, context);
  let metadata, provenance;
  const record = {
    id: 1,
    client_id: tenantId,
    domain: 'sampleco.example',
    website_url: 'https://sampleco.example',
    company: 'Sample',
    vertical: 'cleaning',
  };
  if (tenantId === 10) {
    record.notes = ' | facility_decision: {"admission":{"status":"admitted","downstreamAuthorized":true}}'
      + ' | business_evidence: {"evidence":['
      + '{"kind":"facility_buyer","source":"website","statement":"manages multiple commercial facilities"},'
      + '{"kind":"contract_renewal","source":"website","statement":"outsources facility cleaning contracts"}'
      + ']} | buyer_evidence_completion: {"attempts":1} | pending_contact_resolution: {"source":"old"}';
  }
  const result = await context.promote(record, {
    db: require('./helpers/promotionPool005x')(record,{ query: async (sql, params) => {
      if (/FROM acquisition_outbound_programs/.test(sql)) return { rows: [] };
      if (/INSERT INTO prospects/.test(sql)) { provenance = JSON.parse(params[15]); metadata = JSON.parse(params[16]); return { rows: [{ id: 'prospect-fixture' }] }; }
      assert.match(sql, /UPDATE scout_unenriched/); return { rows: [],rowCount:1 };
    } }), enrich: async () => owner, verify: async () => verification, loadClientConfig: async () => ({}),
  });
  assert.equal(result.promoted, true);
  if (tenantId === 10) {
    assert.deepEqual(provenance.business, queueHygieneForPromotion.parseNotesPayload(record.notes, 'business_evidence'));
    assert.equal(provenance.business.evidence.length, 2);
    const {POLICY_INTAKE_PREFIX} = localRequire('../utils/scoutEnrichmentEligibility');
    const denied = await context.promote({...record,notes:POLICY_INTAKE_PREFIX}, {
      db:{query:()=>assert.fail('unscoped policy row touched the database')},
      loadClientConfig:()=>assert.fail('unscoped policy row loaded client config'),
      enrich:()=>assert.fail('unscoped policy row spent a lookup'),
      verify:()=>assert.fail('unscoped policy row spent a verification'),
    });
    assert.equal(denied.reason,'autonomous_authority_required');
    assert.equal(denied.promoted,false);
  }
  if (tenantId === 13) assert.equal(metadata.contactResolution.finalState, 'VERIFIED_FOUNDER_EMAIL');
  else assert.deepEqual(metadata, {});
});
