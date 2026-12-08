'use strict';

/**
 * Real PostgreSQL verification of durable research memory: the existing
 * scout_intelligence_memory table, the research_note type, tenant isolation,
 * idempotent re-persist, lifecycle filtering, revalidation, and that no table
 * other than the pre-existing memory tables is created. Requires PostgreSQL
 * binaries (initdb/pg_ctl) and a non-root user; it skips, with a stated reason,
 * only if the disposable server cannot start.
 */

const test = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const memory = require('../packages/scout/memory');

const DAY = 24 * 60 * 60 * 1000;
const T0 = new Date('2026-12-01T00:00:00Z');
const at = (d) => new Date(T0.getTime() + d * DAY);
const mkNote = (tenantId, kind, text, extra = {}) => memory.buildResearchNote({ tenantId, missionId: 'm1', kind, text, citedFacts: ['f1'], now: T0, ...extra });

test('durable research memory on a real PostgreSQL', { timeout: 120000 }, async (t) => {
  let pg;
  try { pg = await startDisposablePostgres('scout-research-memory-'); } catch (e) { t.skip(`disposable postgres unavailable: ${String(e.message).split('\n')[0]}`); return; }
  const pool = new Pool({ connectionString: pg.connectionString, max: 4 });
  t.after(async () => { await pool.end().catch(() => {}); await pg.stop().catch(() => {}); });
  const store = memory.createPostgresIntelligenceStore(pool);

  await t.test('persist -> retrieve round-trips as research_note with advisory authority', async () => {
    const n = mkNote('10', 'strategy_ineffective', 'Hiring-shortage queries returned job directories');
    assert.deepEqual(await memory.persistResearchNotes(store, '10', [n]), { persisted: 1 });
    const { rows } = await pool.query(`SELECT memory_type, tenant_id, payload FROM scout_intelligence_memory WHERE tenant_id='10'`);
    assert.equal(rows.length, 1); assert.equal(rows[0].memory_type, 'research_note');
    assert.equal(rows[0].payload.authority, 'none');
    const got = await memory.retrieveAdvisoryNotes(store, '10', { missionId: 'm1', now: at(1) });
    assert.equal(got.length, 1); assert.equal(got[0].authority, 'none'); assert.equal(got[0].lifecycle, 'active');
  });

  await t.test('re-persisting the same note is idempotent (one row)', async () => {
    const n = mkNote('10', 'strategy_ineffective', 'Hiring-shortage queries returned job directories');
    await memory.persistResearchNotes(store, '10', [n]);
    await memory.persistResearchNotes(store, '10', [n]);
    const { rows } = await pool.query(`SELECT count(*)::int AS c FROM scout_intelligence_memory WHERE tenant_id='10' AND memory_type='research_note'`);
    assert.equal(rows[0].c, 1);
  });

  await t.test('tenant isolation: another tenant never sees the note', async () => {
    assert.deepEqual(await memory.retrieveAdvisoryNotes(store, '11', { missionId: 'm1', now: at(1) }), []);
    await memory.persistResearchNotes(store, '11', [mkNote('11', 'vocabulary', 'permit finalized means occupancy is near')]);
    const ten = await memory.retrieveAdvisoryNotes(store, '10', { missionId: 'm1', now: at(1) });
    assert.ok(ten.every((x) => x.kind !== 'vocabulary'));
  });

  await t.test('retention lifecycle against stored rows: 30-day strategy note hides; 180-day hypothesis revalidates', async () => {
    await memory.persistResearchNotes(store, '12', [mkNote('12', 'strategy_ineffective', 'old wording'), mkNote('12', 'validated_hypothesis', 'medical offices open in spring')]);
    const day31 = await memory.retrieveAdvisoryNotes(store, '12', { missionId: 'm1', now: at(31) });
    assert.deepEqual(day31.map((x) => x.kind), ['validated_hypothesis']);
    const day100 = await memory.retrieveAdvisoryNotes(store, '12', { missionId: 'm1', now: at(100) });
    assert.equal(day100[0].lifecycle, 'needs_revalidation'); assert.equal(day100[0].weight, 0.5);
    assert.deepEqual(await memory.retrieveAdvisoryNotes(store, '12', { missionId: 'm1', now: at(181) }), []);
    const { rows } = await pool.query(`SELECT count(*)::int AS c FROM scout_intelligence_memory WHERE tenant_id='12'`);
    assert.equal(rows[0].c, 2, 'hidden, never deleted');
  });

  await t.test('revalidation restarts the clock; a failed revalidation stops influence without deleting', async () => {
    const [stored] = await store.query('12', { type: 'research_note', entityKey: memory.noteEntityKey('validated_hypothesis', 'medical offices open in spring') });
    const refreshed = memory.applyRevalidation(stored, { holds: true, now: at(100) });
    await memory.persistResearchNotes(store, '12', [refreshed]);
    const later = await memory.retrieveAdvisoryNotes(store, '12', { missionId: 'm1', now: at(181) });
    assert.equal(later.length, 1);
    await memory.persistResearchNotes(store, '12', [memory.applyRevalidation(refreshed, { holds: false, now: at(110) })]);
    assert.deepEqual(await memory.retrieveAdvisoryNotes(store, '12', { missionId: 'm1', now: at(120) }), []);
  });

  await t.test('only the pre-existing memory tables exist (no research-specific table or migration)', async () => {
    const { rows } = await pool.query(`SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY 1`);
    assert.ok(rows.every((r) => /memory/.test(r.table_name)), JSON.stringify(rows));
  });
});
