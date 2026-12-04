'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { buildEnrichmentEligibilitySql } = require('../utils/scoutEnrichmentEligibility');
const {
  hasGeographyReconsiderationPending,
  appendGeographyReconsiderationConsumed,
} = require('../utils/scoutUnenrichedQueueHygiene');
const { replenishmentPaidVerificationGate } = require('../utils/replenishmentPaidVerification');
const { _test: { admissionSaturatedRediscovery } } = require('../services/maxOutboundControlLoop');

test('admissionSaturatedRediscovery detects all-rediscovery cycles', () => {
  assert.equal(admissionSaturatedRediscovery({
    evaluated: 8,
    alreadyQueued: 8,
    admittedToEnrichment: 0,
    netNewQualified: 0,
  }), true);
  assert.equal(admissionSaturatedRediscovery({
    evaluated: 8,
    alreadyQueued: 3,
    admittedToEnrichment: 1,
    netNewQualified: 1,
  }), false);
});

test('geography repair rows get one eligibility bypass until consumed', () => {
  assert.match(buildEnrichmentEligibilitySql({ alias: 'u.' }), /geography_terminal_repair/);
  assert.match(buildEnrichmentEligibilitySql({ alias: 'u.' }), /geography_reconsideration_consumed/);
  const notes = 'x | geography_terminal_repair: {"version":"v1"}';
  assert.equal(hasGeographyReconsiderationPending({ notes }), true);
  const consumed = appendGeographyReconsiderationConsumed(notes);
  assert.equal(hasGeographyReconsiderationPending({ notes: consumed }), false);
});

test('shared paid verification gate blocks operator but not personal Gmail', () => {
  const record = {
    client_id: 10,
    company: 'Example',
    vertical: 'managed_facilities',
    notes: ' | facility_decision: {"admission":{"status":"deferred"}}',
  };
  assert.equal(replenishmentPaidVerificationGate('jacob@gopulseforge.com', { record }).allowed, false);
  assert.equal(
    replenishmentPaidVerificationGate('owner.decisionmaker@gmail.com', { record, clientId: 10 }).allowed,
    false,
  );
  const admitted = {
    ...record,
    notes: ' | facility_decision: {"admission":{"status":"admitted","downstreamAuthorized":true}}'
      + ' | business_evidence: {"evidence":['
      + '{"kind":"facility_buyer","source":"website","statement":"manages multiple commercial facilities"},'
      + '{"kind":"contract_renewal","source":"website","statement":"outsources facility cleaning contracts"}'
      + ']}',
  };
  assert.equal(replenishmentPaidVerificationGate('owner.decisionmaker@gmail.com', { record: admitted }).allowed, true);
});

test('verifyEmail blocks Bouncer for deferred qualification without provider call', async () => {
  const verifier = require('../utils/emailVerifier');
  if (verifier.setTestHooks) verifier.setTestHooks({ logImpl: async () => {} });
  let bouncerCalled = false;
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async () => { bouncerCalled = true; throw new Error('bouncer should not run'); };
  process.env.BOUNCER_API_KEY = 'test-key';
  try {
    const result = await verifier.verifyEmail('owner@gmail.com', {
      clientId: 10,
      scoutUnenrichedRecord: {
        client_id: 10,
        company: 'Deferred Co',
        vertical: 'managed_facilities',
        notes: ' | facility_decision: {"admission":{"status":"deferred"}}',
      },
    });
    assert.equal(bouncerCalled, false);
    assert.equal(result.verificationBlocked, true);
    assert.equal(result.method, 'verification_blocked');
    assert.equal(result.reason, 'qualification_evidence_deferred');
  } finally {
    globalThis.fetch = originalFetch;
    delete process.env.BOUNCER_API_KEY;
    if (verifier._test?.resetCache) verifier._test.resetCache();
  }
});