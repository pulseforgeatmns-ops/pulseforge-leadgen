'use strict';

/**
 * ANCHOR-ACQ-TARGET-002 — delivered-batch semantics of the allocation ledger:
 * the hiring-shortage share is strictly below 20% of every delivered (partial
 * or final) batch, pending inventory never counts as delivered, and batch order
 * is delivery order with real timestamps.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const L = require('../services/anchorTriggerEventAllocationLedger');
const { resolveTriggerEventTargeting } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');

const targeting = resolveTriggerEventTargeting({ payload: triggerEventSuccessorMission({ id: 'm', client_id: 10, payload: {} }) });
const at = (day, hour = 12) => new Date(Date.UTC(2026, 11, day, hour));
const row = (key, category, created) => ({ organization_key: key, primary_trigger_category: category, created_at: created });
const nonHiring = (n, day, prefix = 'n') => Array.from({ length: n }, (_, i) => row(`${prefix}${i}`, 'opening_or_expansion', at(day, 10 + i)));

test('a hiring share equal to 20% is refused; strictly below is admitted', () => {
  assert.equal(targeting.hiringShortageMaxShare, 0.2);
  const four = L.rebuildDeliveredBatch([...nonHiring(4, 7), row('h', 'hiring_shortage', at(8))], targeting).snapshot;
  assert.equal(four.qualifiedByCategory.hiring_shortage, 0, '1 of 5 = 20% is not strictly below the cap');
  const five = L.rebuildDeliveredBatch([...nonHiring(5, 7), row('h', 'hiring_shortage', at(8))], targeting).snapshot;
  assert.equal(five.qualifiedByCategory.hiring_shortage, 1, '1 of 6 is admitted');
  assert.ok(five.hiringShortageShare < 0.2);
});

test('every delivered partial batch keeps the hiring share strictly below 20%', () => {
  // Admit candidates one cycle at a time, hiring-heavy, and check each prefix
  // of the resulting delivered batch in delivery order.
  let delivered = [];
  let inventory = [];
  let id = 0;
  for (let cycle = 0; cycle < 6; cycle++) {
    const candidates = [];
    for (let i = 0; i < 3; i++) candidates.push({ organizationKey: `h${id++}`, primaryTriggerCategory: 'hiring_shortage' });
    for (let i = 0; i < 3; i++) candidates.push({ organizationKey: `o${id++}`, primaryTriggerCategory: i % 2 ? 'opening_or_expansion' : 'active_purchasing_or_renewal' });
    const plan = L.planCycleAdmissions({ deliveredRows: delivered, inventoryRows: inventory, newQualifiedRows: candidates, targeting });
    const stamp = at(7 + cycle);
    delivered = plan.delivered.map((r) => ({ ...r, created_at: r.created_at || stamp }));
    inventory = plan.inventoryPending.map((r) => ({ ...r, created_at: r.created_at || stamp }));
    const ordered = L.rebuildDeliveredBatch(delivered, targeting);
    let hiring = 0;
    ordered.accepted.forEach((r, i) => {
      if (r.primary_trigger_category === 'hiring_shortage') hiring += 1;
      assert.ok(hiring / (i + 1) < 0.2 || hiring === 0, `cycle ${cycle + 1} prefix ${i + 1}: ${hiring}/${i + 1}`);
    });
    assert.equal(ordered.accepted.length, delivered.length, 'every delivered row is counted on rebuild');
  }
});

test('pending inventory promotes across cycles with real timestamps and stays counted after promotion', () => {
  const delivered = nonHiring(5, 8);
  const pending = [row('h', 'hiring_shortage', at(7))]; // recorded a day before the deliveries
  const projected = L.promoteInventoryPending(delivered, pending, targeting);
  assert.equal(projected.promoted.length, 1, 'promotable once the delivered batch can absorb it');
  // Durable promotion stamps provenance.promotedAt; created_at is unchanged.
  const promoted = { ...pending[0], provenance: { promotedAt: at(9).toISOString() } };
  const rebuilt = L.rebuildDeliveredBatch([...delivered, promoted], targeting).snapshot;
  assert.equal(rebuilt.qualifiedByCategory.hiring_shortage, 1);
  assert.equal(rebuilt.qualifiedTotal, 6);
});

test('pending inventory never reduces the delivered-only deficits', () => {
  const delivered = nonHiring(5, 8);
  const pending = [row('h', 'hiring_shortage', at(7))];
  const deliveredOnly = L.rebuildDeliveredBatch(delivered, targeting).snapshot;
  const projected = L.promoteInventoryPending(delivered, pending, targeting).snapshot;
  assert.equal(deliveredOnly.deficits.hiring_shortage, 5);
  assert.equal(projected.deficits.hiring_shortage, 4, 'the projection counts the promotable row');
  assert.equal(deliveredOnly.qualifiedTotal, 5);
});

test('batch order compares real times, not weekday names', () => {
  assert.ok(L.deliveryTime(row('a', 'x', at(11))) < L.deliveryTime(row('b', 'x', at(14))), 'Fri Dec 11 before Mon Dec 14');
  // Five deliveries on Friday, one hiring delivery the following Monday.
  const batch = [row('hm', 'hiring_shortage', at(14)), ...nonHiring(5, 11, 'f')];
  const snap = L.rebuildDeliveredBatch(batch, targeting).snapshot;
  assert.equal(snap.qualifiedByCategory.hiring_shortage, 1, 'Monday hiring delivery follows Friday deliveries');
  assert.equal(L.deliveryTime({}), Number.POSITIVE_INFINITY, 'untimed rows sort last');
});
