'use strict';

/**
 * ANCHOR-ACQ-TARGET-002: the structured trigger-event research objective and the
 * per-candidate trigger evidence survive every normalization boundary between
 * Max and the allocation store.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const { normalizeTargetContext } = require('../packages/max/specialistDelegation/Types');
const { resolveCandidateUniverse } = require('../packages/max/scoutAcquisition/EntityResolution');
const { buildBoundedScoutContext } = require('../packages/max/scoutAcquisition/BoundedContext');
const { buildAcquisitionSearchDefinition } = require('../packages/max/scoutAcquisition/SearchDefinition');
const { _test: loop } = require('../services/maxOutboundControlLoop');

const objective = {
  specId: 'ANCHOR-ACQ-TARGET-002',
  version: '2026-12-07',
  batchSize: 30,
  objectives: [{ triggerCategory: 'opening_or_expansion', targetCount: 7, remainingCount: 4, queryHints: ['new facility'] }],
  discoveryLanes: { publicBusinessData: true, governmentProcurement: true },
};

test('normalizeTargetContext keeps triggerEventResearch whole and detached', () => {
  const input = { geography: 'manchester, bedford', segments: ['managed_facilities'], triggerEventResearch: objective };
  const out = normalizeTargetContext(input);
  assert.deepEqual(out.triggerEventResearch, objective);
  assert.notEqual(out.triggerEventResearch, objective, 'cloned, not aliased');
  out.triggerEventResearch.objectives[0].remainingCount = 0;
  assert.equal(objective.objectives[0].remainingCount, 4);
});

test('normalizeTargetContext ignores a non-object triggerEventResearch and adds nothing when absent', () => {
  assert.equal('triggerEventResearch' in normalizeTargetContext({ geography: 'x' }), false);
  assert.equal('triggerEventResearch' in normalizeTargetContext({ geography: 'x', triggerEventResearch: 'all' }), false);
  assert.equal('triggerEventResearch' in normalizeTargetContext({ geography: 'x', triggerEventResearch: [objective] }), false);
});

test('bounded context → delegation normalization → search definition preserves the objective', () => {
  const bounded = buildBoundedScoutContext({
    tenantId: '10',
    businessContext: { serviceGeography: 'manchester, bedford' },
    targetContext: { geography: 'manchester, bedford', segments: ['managed_facilities'], triggerEventResearch: objective },
  });
  const delegated = normalizeTargetContext(bounded.targetContext);
  const sd = buildAcquisitionSearchDefinition({ tenantId: '10', targetContext: delegated, businessContext: bounded.businessContext });
  assert.deepEqual(sd.triggerEventResearch, objective);
});

test('entity resolution keeps trigger evidence on new and merged candidates', () => {
  const evidence = { primaryTriggerCategory: 'opening_or_expansion', evidenceUrl: 'https://e.test/1' };
  const trigger = {
    name: 'Acme Facility', location: 'Manchester, NH', source: 'trigger_event_public_web',
    primaryTriggerCategory: 'opening_or_expansion', triggerEvidence: evidence,
    discoveryChannel: 'trigger_event_public_web', organizationKey: 'https://e.test/1',
  };
  const [resolved] = resolveCandidateUniverse([], [trigger]).companies;
  assert.equal(resolved.primaryTriggerCategory, 'opening_or_expansion');
  assert.deepEqual(resolved.triggerEvidence, evidence);
  assert.equal(resolved.discoveryChannel, 'trigger_event_public_web');
  assert.equal(resolved.organizationKey, 'https://e.test/1');

  const existing = { id: 'c1', name: 'Acme Facility', location: 'Manchester, NH' };
  const merged = resolveCandidateUniverse([existing], [trigger]).companies;
  assert.equal(merged.length, 1);
  assert.deepEqual(merged[0].triggerEvidence, evidence);
});

test('trigger candidates are routed to the trigger buffer, not legacy admission, only for trigger missions', () => {
  const t1 = { name: 'A', primaryTriggerCategory: 'hiring_shortage', triggerEvidence: {}, organizationKey: 'k1' };
  const t1dup = { name: 'A again', primaryTriggerCategory: 'hiring_shortage', triggerEvidence: {}, organizationKey: 'K1' };
  const legacy = { name: 'Legacy Co', placeId: 'p1' };
  const withoutEvidence = { name: 'Snippet only', primaryTriggerCategory: 'hiring_shortage' };

  const off = loop.partitionTriggerEventCandidates([t1, legacy], null);
  assert.deepEqual(off.triggerCandidates, []);
  assert.deepEqual(off.companies, [t1, legacy]);

  const on = loop.partitionTriggerEventCandidates([t1, legacy, t1dup, withoutEvidence], { specId: 'ANCHOR-ACQ-TARGET-002' });
  assert.deepEqual(on.companies, [legacy, withoutEvidence]);
  const buffer = [];
  loop.bufferTriggerEventCandidates(buffer, on.triggerCandidates);
  assert.deepEqual(buffer, [t1], 'one entry per organization per cycle');
});
