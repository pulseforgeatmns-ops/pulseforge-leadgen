'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const memory = require('../packages/scout/memory');
const { createMemoryIntelligenceStore, MEMORY_TYPES } = memory;

const DAY = 24 * 60 * 60 * 1000;
const T0 = new Date('2026-12-01T00:00:00Z');
const at = (days) => new Date(T0.getTime() + days * DAY);
const note = (kind, text, extra = {}) => memory.buildResearchNote({ tenantId: '10', missionId: 'm1', kind, text, citedFacts: ['f1'], now: T0, ...extra });

test('retention is policy by kind: 30 / 90 / 180 days, with revalidation for validated hypotheses', () => {
  assert.deepEqual(memory.RETENTION_DAYS, { strategy_ineffective: 30, source_type_productive: 90, confusable_actor_pattern: 90, vocabulary: 90, validated_hypothesis: 180 });
  const fail = note('strategy_ineffective', 'directory pages for phrase X');
  assert.deepEqual([memory.noteLifecycle(fail, at(29)), memory.noteLifecycle(fail, at(31))], ['active', 'expired']);
  const src = note('source_type_productive', 'chamber newsletters');
  assert.deepEqual([memory.noteLifecycle(src, at(89)), memory.noteLifecycle(src, at(91))], ['active', 'expired']);
  const hyp = note('validated_hypothesis', 'medical office openings are under-searched');
  assert.deepEqual([memory.noteLifecycle(hyp, at(89)), memory.noteLifecycle(hyp, at(91)), memory.noteLifecycle(hyp, at(179)), memory.noteLifecycle(hyp, at(181))], ['active', 'needs_revalidation', 'needs_revalidation', 'expired']);
  assert.throws(() => note('made_up_kind', 'x'), /unknown research note kind/);
});

test('notes are advisory rows in the canonical store: tenant-scoped, mission-aware, expired and stale excluded, evidence rows untouched', async () => {
  const store = createMemoryIntelligenceStore();
  const claim = memory.buildClaimMemory({ tenantId: '10', entityKey: 'c1', claim: 'x', entityId: 'e1', entityType: 'company' });
  await store.persistKnowledge('10', { claims: [claim] });
  const fresh = note('source_type_productive', 'chamber newsletters');
  const old = note('strategy_ineffective', 'old strategy', { now: at(-40) });
  const other = note('vocabulary', 'other mission term', { missionId: 'm2' });
  const tenantWide = note('vocabulary', 'tenant wide term', { missionId: null });
  const hyp = note('validated_hypothesis', 'needs a second look', { now: at(-100) });
  assert.deepEqual(await memory.persistResearchNotes(store, '10', [fresh, old, other, tenantWide, hyp]), { persisted: 5 });
  await memory.persistResearchNotes(store, '11', [note('vocabulary', 'other tenant', { tenantId: '11' })]);

  const got = await memory.retrieveAdvisoryNotes(store, '10', { missionId: 'm1', now: T0 });
  assert.deepEqual(got.map((n) => n.text).sort(), ['chamber newsletters', 'needs a second look', 'tenant wide term']);
  assert.ok(got.every((n) => n.advisory === true && n.authority === 'none'));
  assert.equal(got.find((n) => n.text === 'needs a second look').weight, memory.NEEDS_REVALIDATION_WEIGHT);
  assert.equal(got.find((n) => n.text === 'chamber newsletters').weight, 1);

  const claims = await store.query('10', { type: MEMORY_TYPES.CLAIM });
  assert.equal(claims.length, 1, 'existing evidence rows are untouched');
  assert.equal((await store.query('10', { type: MEMORY_TYPES.RESEARCH_NOTE })).length, 5, 'expired notes are hidden from the planner, not deleted');
});

test('revalidation refreshes the clock; a failed revalidation or contradiction stops influence without deleting the row', async () => {
  const store = createMemoryIntelligenceStore();
  const hyp = note('validated_hypothesis', 'hyp', { now: at(-100) });
  await memory.persistResearchNotes(store, '10', [hyp]);
  assert.equal((await memory.retrieveAdvisoryNotes(store, '10', { missionId: 'm1', now: T0 }))[0].lifecycle, 'needs_revalidation');
  await memory.persistResearchNotes(store, '10', [memory.applyRevalidation(hyp, { holds: true, now: T0 })]);
  assert.equal((await memory.retrieveAdvisoryNotes(store, '10', { missionId: 'm1', now: T0 }))[0].lifecycle, 'active');
  const stale = memory.applyRevalidation(hyp, { holds: false, now: T0 });
  await memory.persistResearchNotes(store, '10', [stale]);
  assert.deepEqual(await memory.retrieveAdvisoryNotes(store, '10', { missionId: 'm1', now: T0 }), []);
  assert.equal((await store.query('10', { type: MEMORY_TYPES.RESEARCH_NOTE })).length, 1);
});

test('an identical lesson is one row (deterministic key), and the canonical memory exports are unchanged', async () => {
  assert.equal(memory.noteEntityKey('vocabulary', 'Same  Text'), memory.noteEntityKey('vocabulary', 'same text'));
  for (const name of ['createMemoryIntelligenceStore', 'createPostgresIntelligenceStore', 'buildMarketMemory', 'buildClaimMemory', 'MEMORY_TYPES']) assert.ok(memory[name], name);
  assert.equal(MEMORY_TYPES.RESEARCH_NOTE, 'research_note');
});

test('durable backend: notes ride the existing generic table as memory_type research_note (no new table, no new DDL)', async () => {
  const statements = [];
  const rows = [];
  const pool = {
    async query(sql, params = []) {
      statements.push(sql.replace(/\s+/g, ' ').trim());
      if (/INSERT INTO scout_intelligence_memory \(/.test(sql)) { rows.push(params); return { rows: [{ id: params[0], tenant_id: params[1], memory_type: params[2], entity_key: params[3], payload: JSON.parse(params[5]), confidence: params[6], verified_at: params[7], source_count: 1, verification_sources: [], status: params[10], mission_id: params[11], updated_at: new Date() }] }; }
      return { rows: [] };
    },
  };
  const pg = memory.createPostgresIntelligenceStore(pool);
  await memory.persistResearchNotes(pg, '10', [note('strategy_ineffective', 'durable lesson')]);
  assert.equal(rows.length, 1);
  assert.equal(rows[0][2], 'research_note');
  assert.equal(rows[0][1], '10');
  const ddl = statements.filter((s) => /^CREATE /i.test(s));
  assert.ok(ddl.every((s) => /scout_intelligence_memory/.test(s)), 'only the pre-existing memory tables are ensured');
  assert.ok(!statements.some((s) => /research_note/i.test(s) && /^CREATE /i.test(s)));
});
