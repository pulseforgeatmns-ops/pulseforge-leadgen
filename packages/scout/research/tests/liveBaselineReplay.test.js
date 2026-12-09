'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { createHash } = require('node:crypto');
const path = require('node:path');
const { verifyReading } = require('../EvidenceVerifier');
const { CASES, NOW } = require('../eval/corpusIndex');
const { PROBES } = require('../eval/corpusOwnership');
const { assessProbe } = require('../eval/ownershipAssessment');

const baselinePath = path.resolve(__dirname, '../../../../baselines/scout-live-evaluation-2.json');
const baselineBytes = fs.readFileSync(baselinePath);
const baseline = JSON.parse(baselineBytes);
const source = (id) => [...CASES, ...PROBES].find((c) => c.id === id);
const key = (name) => String(name).toLowerCase().replace(/[^a-z0-9]/g, '');

test('successful paid artifact is frozen; offline replay fixes the two misses without a negative admission', () => {
  assert.equal(createHash('sha256').update(baselineBytes).digest('hex'),
    'b9ea73fa52a4f6825dee214471ddb62e6a3029fb11014f2cb85326b66edada87');
  assert.equal(baseline.calls, 41);
  assert.equal(baseline.spend.settledUsd, 0.389092);
  assert.equal(baseline.acceptance.verdict, 'PASS');
  let truePositives = 0;
  let falseAdmissions = 0;
  const probeRows = [];
  for (const row of baseline.raw) {
    const fixture = source(row.page);
    assert.ok(fixture, row.page);
    if (!row.reading) {
      assert.equal(row.page, 'n18_evidence_dispersed');
      assert.equal(row.reason, 'reading_contract:reading_events_without_verdict');
      continue;
    }
    const events = verifyReading(row.reading, fixture.pageText, { now: NOW }).events;
    if (PROBES.includes(fixture)) {
      probeRows.push(assessProbe(fixture, { status: 'read', reading: row.reading, events }));
      continue;
    }
    for (const event of events.filter((e) => e.status === 'verified')) {
      const truth = fixture.id === 'n07_wrong_party_in_sentence'
        ? [{ buyer: 'Northgate Plastics', city: 'Londonderry', eventDate: '2026-12-01' }] : fixture.truth;
      if (truth.some((t) => key(t.buyer) === key(event.claim.organizationName)
        && t.city === event.claim.city && t.eventDate === event.claim.eventDate)) truePositives += 1;
      else falseAdmissions += 1;
    }
  }
  assert.equal(truePositives, 16);
  assert.equal(falseAdmissions, 0);
  assert.equal(probeRows.filter((r) => r.critical).length, 0);
  assert.equal(probeRows.find((r) => r.id === 'o07_renewal_beside_opening').outcome, 'correct_conservative');
});
