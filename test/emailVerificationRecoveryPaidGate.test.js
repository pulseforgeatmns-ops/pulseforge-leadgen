'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { retryUnverifiedEmails } = require('../services/emailVerificationRecovery');
const { replenishmentPaidVerificationGate } = require('../utils/replenishmentPaidVerification');

const DEFERRED_QUEUE_ROW = {
  client_id: 10,
  company: 'Deferred Restaurant',
  vertical: 'restaurant',
  domain: 'deferred.example',
  notes: ' | facility_decision: {"admission":{"status":"deferred"}}',
};

const ADMITTED_QUEUE_ROW = {
  client_id: 10,
  company: 'Admitted Buyer',
  vertical: 'managed_facilities',
  domain: 'admitted.example',
  notes: ' | facility_decision: {"admission":{"status":"admitted","downstreamAuthorized":true}}'
    + ' | business_evidence: {"evidence":['
    + '{"kind":"facility_buyer","source":"website","statement":"manages multiple commercial facilities"},'
    + '{"kind":"contract_renewal","source":"website","statement":"outsources facility cleaning contracts"}'
    + ']}',
};

function prospectPoolRow(overrides = {}) {
  return {
    id: 901,
    client_id: 10,
    email: 'owner@gmail.com',
    email_verified: false,
    email_status: 'unknown',
    company_id: 501,
    do_not_contact: false,
    ...overrides,
  };
}

function makePool(queueRow) {
  return {
    query: async (sql, _params) => {
      if (/FROM prospects/i.test(sql) && /email_verified/i.test(sql)) {
        return { rows: [prospectPoolRow()] };
      }
      if (/scout_unenriched/i.test(sql) && /JOIN companies/i.test(sql)) {
        return { rows: queueRow ? [queueRow] : [] };
      }
      if (/FROM scout_unenriched/i.test(sql)) {
        return { rows: queueRow ? [queueRow] : [] };
      }
      if (/UPDATE prospects/i.test(sql)) {
        return { rowCount: 1, rows: [] };
      }
      return { rows: [], rowCount: 0 };
    },
  };
}

test('verification_retry policy scope requires queue context for tenant 10', () => {
  const blocked = replenishmentPaidVerificationGate('owner@gmail.com', {
    clientId: 10,
    source: ['verification_retry'],
  });
  assert.equal(blocked.allowed, false);
  assert.equal(blocked.reason, 'replenishment_record_context_required');
});

test('tenant-10 retry without qualifying evidence does not invoke Bouncer', async () => {
  const verifier = require('../utils/emailVerifier');
  const { resolveEmailVerification } = require('../leadgen');
  const logLines = [];
  const originalLog = console.log;
  console.log = (...args) => {
    logLines.push(args.join(' '));
    originalLog(...args);
  };
  let bouncerCalled = false;
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async () => {
    bouncerCalled = true;
    throw new Error('bouncer should not run');
  };
  process.env.BOUNCER_API_KEY = 'test-key';
  try {
    const result = await retryUnverifiedEmails(makePool(DEFERRED_QUEUE_ROW), {
      clientId: 10,
      verify: resolveEmailVerification,
    });
    assert.equal(bouncerCalled, false);
    assert.equal(result.verificationRetryAttempted, 1);
    assert.equal(result.verificationRetryPolicyBlocked, 1);
    assert.equal(result.verificationRetryFailed, 0);
    assert.ok(logLines.some((line) => line.includes('method=verification_blocked')));
    assert.ok(!logLines.some((line) => line.includes('method=bouncer')));
  } finally {
    console.log = originalLog;
    globalThis.fetch = originalFetch;
    delete process.env.BOUNCER_API_KEY;
    if (verifier._test?.resetCache) verifier._test.resetCache();
  }
});

test('eligible tenant-10 retry passes replenishment context into verification', async () => {
  let verifyContext = null;
  const result = await retryUnverifiedEmails(makePool(ADMITTED_QUEUE_ROW), {
    clientId: 10,
    verify: async (email, lead) => {
      verifyContext = lead;
      return {
        emailVerified: true,
        emailStatus: 'valid',
        emailVerificationMethod: 'bouncer',
        verifiedAt: new Date(),
        verifierCheckedAt: new Date(),
        doNotContact: false,
        reject: false,
      };
    },
  });
  assert.equal(result.verificationRetryAttempted, 1);
  assert.equal(result.verificationRetryValid, 1);
  assert.equal(verifyContext?.clientId, 10);
  assert.equal(verifyContext?.prospectId, 901);
  assert.equal(verifyContext?.replenishmentPolicyScope, true);
  assert.deepEqual(verifyContext?.source, ['verification_retry']);
  assert.match(String(verifyContext?.scoutUnenrichedRecord?.notes || ''), /downstreamAuthorized/);
  assert.equal(verifyContext?.email, 'owner@gmail.com');
});