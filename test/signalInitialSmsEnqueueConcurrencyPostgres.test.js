'use strict';

/**
 * Signal initial SMS — concurrent identical enqueue on real PostgreSQL.
 *
 * The delivery row has two unique keys that encode the same logical identity:
 * the deterministic primary key id = sha256([tenant, namespace, alertId, 'sms'])
 * and UNIQUE(tenant_id, namespace, event_id, channel). An ON CONFLICT clause
 * that names only one of them lets a racing identical insert fail on the other
 * with 23505. These tests release many identical enqueues at once (gated on an
 * advisory lock so they start together), and pin the semantics around it:
 * exactly one row and exactly one created:true per logical event, the same id
 * for every caller, per-tenant isolation, and no suppression of other errors.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { InitialSmsStore } = require('../services/signalOperator/initialSms');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');

const CA = 'So11111111111111111111111111111111111111112';
const GATE = 0x51c5;
const CONTENDERS = 12;
const ROUNDS = 40;
const event = (id) => ({
  sourceId: 'telegram-front-runners', externalMessageId: `telegram:123:${id}`, extractedCa: CA,
  occurredAt: new Date().toISOString(), ingestedAt: new Date().toISOString(),
  provenance: { dataClass: 'EMPIRICAL', telegramChannelId: '123' },
});
// One fixed window per tenant: the window id is a hash of its bounds.
const WINDOW = { startsAt: new Date(Date.now() - 60000).toISOString(), endsAt: new Date(Date.now() + 3600000).toISOString() };
const config = (tenantId) => ({ tenantId, channelId: '123', ...WINDOW, limit: 5 });

async function fixture(t) {
  const instance = await startDisposablePostgres('initial-sms-race-');
  const pool = createTrackedPostgresPool({ connectionString: instance.connectionString, max: CONTENDERS * 2 + 4 });
  pool.on('error', () => {}); // idle-client termination at shutdown is not a test result
  t.after(() => closePostgresFixture(pool, instance));
  await pool.query(fs.readFileSync(path.join(__dirname, '../docs/sql-drafts/2026-10-22-signal-initial-sms.sql'), 'utf8'));
  return pool;
}

async function seededStore(pool, tenantId, base = pool) {
  const s = new InitialSmsStore(base, config(tenantId));
  await pool.query('INSERT INTO signal_initial_sms_windows(id,tenant_id,namespace,starts_at,ends_at,sms_limit) VALUES($1,$2,$3,$4,$5,$6)',
    [s.windowId, s.tenantId, s.namespace, s.startsAt, s.endsAt, s.limit]);
  return s;
}

async function connect(pool) {
  const c = await pool.connect();
  c.on('error', () => {}); // shutdown termination of a held connection
  return c;
}

// A store bound to one dedicated connection, so the gate and the enqueue run on it.
function onClient(client, cfg) {
  return new InitialSmsStore({ query: (...a) => client.query(...a), connect: () => { throw new Error('not used'); } }, cfg);
}

/** Release `stores.length` identical enqueues together; returns settled results. */
async function gatedEnqueue(pool, clients, stores, ev) {
  const holder = await connect(pool);
  try {
    await holder.query('SELECT pg_advisory_lock($1)', [GATE]);
    const pending = clients.map((c, i) => c.query('SELECT pg_advisory_lock_shared($1)', [GATE])
      .then(() => stores[i].enqueue(ev))
      .finally(() => c.query('SELECT pg_advisory_unlock_shared($1)', [GATE])));
    // Wait until every contender is queued on the gate, then open it.
    for (;;) {
      const { rows } = await holder.query("SELECT count(*)::int AS n FROM pg_locks WHERE locktype='advisory' AND objid=$1 AND NOT granted", [GATE]);
      if (rows[0].n === clients.length) break;
      await new Promise((r) => setTimeout(r, 2));
    }
    await holder.query('SELECT pg_advisory_unlock($1)', [GATE]);
    return await Promise.allSettled(pending);
  } finally {
    holder.release();
  }
}

test('concurrent identical enqueues resolve to one logical record without 23505 (tenant-isolated)', { timeout: 180000 }, async (t) => {
  const pool = await fixture(t);
  const a = await seededStore(pool, '1');
  const b = await seededStore(pool, '2');
  const clients = [];
  for (let i = 0; i < CONTENDERS; i++) clients.push(await connect(pool));
  try {
  // Half the contenders enqueue for tenant 1, half for tenant 2, the same event.
  const stores = clients.map((c, i) => onClient(c, config(i % 2 ? '2' : '1')));

  for (let round = 0; round < ROUNDS; round++) {
    const ev = event(1000 + round);
    const settled = await gatedEnqueue(pool, clients, stores, ev);
    const failures = settled.filter((s) => s.status === 'rejected').map((s) => `${s.reason.code || ''} ${s.reason.message}`);
    assert.deepEqual(failures, [], `round ${round}: every identical enqueue resolves`);
    for (const [tenant, store] of [['1', a], ['2', b]]) {
      const mine = settled.filter((_, i) => (i % 2 ? '2' : '1') === tenant).map((s) => s.value);
      assert.equal(mine.filter((r) => r.created).length, 1, `round ${round} tenant ${tenant}: exactly one created`);
      assert.equal(new Set(mine.map((r) => r.id)).size, 1, `round ${round} tenant ${tenant}: one logical id`);
      const rows = (await pool.query('SELECT id, tenant_id, window_id FROM signal_initial_sms_deliveries WHERE tenant_id=$1 AND event_id=(SELECT event_id FROM signal_initial_sms_deliveries WHERE id=$2)', [tenant, mine[0].id])).rows;
      assert.deepEqual(rows, [{ id: mine[0].id, tenant_id: tenant, window_id: store.windowId }], `round ${round} tenant ${tenant}: one row in its own window`);
    }
  }
  const perTenant = (await pool.query('SELECT tenant_id, count(*)::int AS n FROM signal_initial_sms_deliveries GROUP BY tenant_id ORDER BY tenant_id')).rows;
  assert.deepEqual(perTenant, [{ tenant_id: '1', n: ROUNDS }, { tenant_id: '2', n: ROUNDS }]);
  } finally {
    clients.forEach((c) => c.release());
  }
});

test('an enqueue that waits on an uncommitted identical insert resolves to that record', { timeout: 60000 }, async (t) => {
  const pool = await fixture(t);
  await seededStore(pool, '1');
  const first = await connect(pool);
  const second = await connect(pool);
  try {
  const ev = event(7);
  await first.query('BEGIN');
  const created = await onClient(first, config('1')).enqueue(ev);
  assert.equal(created.created, true);
  const pid = (await second.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
  const waiting = onClient(second, config('1')).enqueue(ev);
  for (;;) { // deterministic: the second enqueue is blocked on the first transaction
    const { rows } = await pool.query('SELECT wait_event_type FROM pg_stat_activity WHERE pid=$1', [pid]);
    if (rows[0]?.wait_event_type === 'Lock') break;
    await new Promise((r) => setTimeout(r, 5));
  }
  await first.query('COMMIT');
  assert.deepEqual(await waiting, { id: created.id, created: false });
  assert.equal((await pool.query('SELECT count(*)::int AS n FROM signal_initial_sms_deliveries')).rows[0].n, 1);
  } finally {
    first.release();
    second.release();
  }
});

test('a key conflict with a different logical identity is raised, not treated as a duplicate', { timeout: 60000 }, async (t) => {
  const pool = await fixture(t);
  const store = await seededStore(pool, '1');
  const ev = event(9);
  const { id } = await store.enqueue(ev);
  // Simulate a deterministic-id collision: the stored row no longer carries this identity.
  await pool.query("UPDATE signal_initial_sms_deliveries SET event_id='other-event' WHERE id=$1", [id]);
  await assert.rejects(() => store.enqueue(ev), (e) => e.message === 'initial_sms_delivery_identity_conflict' && e.code === undefined);
  assert.equal((await pool.query('SELECT count(*)::int AS n FROM signal_initial_sms_deliveries')).rows[0].n, 1);
});

test('unrelated database errors from enqueue are not suppressed', { timeout: 60000 }, async (t) => {
  const pool = await fixture(t);
  const store = await seededStore(pool, '1');
  // A constraint the enqueue does not own: still raised with its own code.
  await pool.query("ALTER TABLE signal_initial_sms_deliveries ADD CONSTRAINT test_reject_payload CHECK (payload ? 'never_present')");
  await assert.rejects(() => store.enqueue(event(11)), (e) => e.code === '23514');
  await pool.query('ALTER TABLE signal_initial_sms_deliveries DROP CONSTRAINT test_reject_payload');
  await pool.query('ALTER TABLE signal_initial_sms_deliveries RENAME TO signal_initial_sms_deliveries_moved');
  await assert.rejects(() => store.enqueue(event(12)), (e) => e.code === '42P01');
});

test('a closed window still reports created:false without a row (existing semantics)', { timeout: 60000 }, async (t) => {
  const pool = await fixture(t);
  const store = await seededStore(pool, '1');
  await pool.query("UPDATE signal_initial_sms_windows SET starts_at=clock_timestamp()-interval '2 hours', ends_at=clock_timestamp()-interval '1 hour' WHERE id=$1", [store.windowId]);
  const r = await store.enqueue(event(13));
  assert.equal(r.created, false);
  assert.equal((await pool.query('SELECT count(*)::int AS n FROM signal_initial_sms_deliveries')).rows[0].n, 0);
});
