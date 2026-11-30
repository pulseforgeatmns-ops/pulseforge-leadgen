'use strict';

/**
 * MAX-P0-005 Package D -- the ONLY evidence interface a verification source receives.
 *
 * D0 finding: `runReadOnly` on a transaction client is a savepoint plus `SET LOCAL transaction_read_only`, and a raw client can
 * `RESET`/`SET` its way back to read-write (and take advisory locks, run DDL on that path). So a source is never given a client.
 * It is given `read(name, params)` over a CLOSED catalog of fixed, parameterised, tenant- and family-scoped SELECTs, executed on a
 * SEPARATE pooled connection in `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` (one snapshot; the server itself rejects writes
 * and DDL), with no way to send other SQL.
 *
 * Runtime is bounded by ONE absolute deadline for the whole source run (not per-statement): each read is clamped to the time that
 * remains, a stalled source or read is abandoned at the deadline, the connection is destroyed (cancelling in-flight work) and every later
 * read rejects, so a timed-out source holds no transaction resource and its late result is discarded by the caller.
 */
const DEFAULT_TIMEOUT_MS = 5_000;
const HARD_MAX_TIMEOUT_MS = 15_000;
const MAX_READS = 64;
const MAX_ROWS = 200;
const HARD_MAX_PARAM = 1024;
/** F2: acquiring the reader connection is bounded and never waits on the pool longer than this (the family transaction already holds one). */
const DEFAULT_ACQUIRE_MS = 1_000;
const HARD_MAX_ACQUIRE_MS = 5_000;

/** Recursively freeze a JSON-shaped value (own copy; the caller's object is never frozen in place). */
function deepFreeze(value) {
  if (value === null || typeof value !== 'object') return value;
  for (const k of Object.keys(value)) deepFreeze(value[k]);
  return Object.freeze(value);
}
const frozenCopy = (value) => deepFreeze(value === undefined ? undefined : JSON.parse(JSON.stringify(value)));

class VerificationReaderError extends Error {
  constructor(code, message) { super(message); this.name = 'VerificationReaderError'; this.code = code; }
}
const fail = (code, message) => new VerificationReaderError(code, message);

/** Closed read catalog. Every statement binds tenant + root family; none takes SQL from the source. */
const READS = Object.freeze({
  /** One family task: state and reported result. */
  family_task: {
    params: ['taskId'],
    sql: `SELECT t.id::text AS id, t.state, t.result_ref, t.evidence_refs, t.execution_scope->>'stepId' AS step_id
            FROM max_durable_execution_tasks t
           WHERE t.tenant_id = $1 AND t.id = $3::uuid AND (t.id = $2::uuid OR t.parent_task_id = $2::uuid) LIMIT 1`,
  },
  /** Bounded event history of one family task. */
  family_task_events: {
    params: ['taskId'],
    sql: `SELECT e.id::text AS id, e.event, e.from_state, e.to_state, e.detail
            FROM max_durable_execution_task_events e JOIN max_durable_execution_tasks t ON t.id = e.task_id AND t.tenant_id = e.tenant_id
           WHERE e.tenant_id = $1 AND e.task_id = $3::uuid AND (t.id = $2::uuid OR t.parent_task_id = $2::uuid) ORDER BY e.id LIMIT ${MAX_ROWS}`,
  },
});
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function clampTimeout(ms) {
  const n = Number(ms);
  if (!Number.isFinite(n) || n <= 0) return DEFAULT_TIMEOUT_MS;
  return Math.min(Math.floor(n), HARD_MAX_TIMEOUT_MS);
}

/**
 * Opens the read-only snapshot. Returns { reader, close, deadlineMs }. `reader.read` is the only capability handed to a source.
 * `extraReads` lets Package D-B register further CLOSED named reads at module load (never per call, never from a source).
 */
async function openVerificationReader(pool, { tenantId, rootTaskId, timeoutMs, acquireMs, extraReads = null }) {
  const budget = clampTimeout(timeoutMs);
  const catalog = extraReads ? Object.freeze({ ...READS, ...extraReads }) : READS;
  const startedAt = Date.now();
  const deadline = startedAt + budget;
  // F2: bounded acquisition. A pool exhausted by family transactions fails fast and retryably instead of waiting on itself; a client that
  // arrives after the bound is released at once and never used.
  const acquireBudget = Math.min(Number.isFinite(Number(acquireMs)) && Number(acquireMs) > 0 ? Math.floor(Number(acquireMs)) : DEFAULT_ACQUIRE_MS, HARD_MAX_ACQUIRE_MS, budget);
  let client;
  {
    let timer; let expired = false;
    const connecting = pool.connect();
    connecting.then((c) => { if (expired) { try { c.release(); } catch (_) { /* already gone */ } } }, () => {});
    try {
      client = await Promise.race([connecting, new Promise((_, rej) => { timer = setTimeout(() => { expired = true; rej(fail('verification_reader_unavailable', 'No reader connection became available in time.')); }, acquireBudget); })]);
    } catch (cause) {
      if (cause instanceof VerificationReaderError) throw cause;
      throw fail('verification_reader_unavailable', 'The reader connection could not be acquired.');
    } finally { clearTimeout(timer); }
  }
  let broken = null; let closed = false; let reads = 0; let destroyed = false;
  const onError = (cause) => { broken = cause || new Error('connection terminated'); };
  client.on('error', onError);
  const destroy = () => { if (destroyed) return; destroyed = true; client.removeListener('error', onError); client.on('error', () => {}); client.release(broken || true); };
  const close = async () => {
    if (closed) return; closed = true;
    if (!destroyed) {
      try { await Promise.race([client.query('ROLLBACK'), new Promise((_, rej) => setTimeout(() => rej(new Error('rollback_timeout')), 1000))]); client.removeListener('error', onError); client.on('error', () => {}); destroyed = true; client.release(broken || undefined); }
      catch (_) { destroy(); }
    }
  };
  try { await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY'); } catch (cause) { destroy(); closed = true; throw fail('verification_reader_unavailable', 'The read-only snapshot could not be opened.'); }

  const read = async (name, params = {}) => {
    if (closed) throw fail('verification_source_timeout', 'The verification source run has ended.');
    const def = Object.prototype.hasOwnProperty.call(catalog, name) ? catalog[name] : null;
    if (!def) throw fail('verification_read_unknown', 'Unknown named read.');
    if (++reads > MAX_READS) throw fail('verification_read_limit', 'Too many reads in one verification run.');
    const values = [];
    for (const p of def.params) {
      const v = params && params[p];
      // D-B: a closed read may declare a bounded, pattern-checked parameter (e.g. a short id list); otherwise the default 128-char string.
      const rule = def.rules && def.rules[p];
      const max = rule ? Math.min(rule.max, HARD_MAX_PARAM) : 128;
      if (typeof v !== 'string' || !v || v.length > max || (rule && !rule.pattern.test(v))) throw fail('verification_read_invalid', `Parameter ${p} is required.`);
      values.push(v);
    }
    if (def.params.includes('taskId') && !UUID.test(values[def.params.indexOf('taskId')])) throw fail('verification_read_invalid', 'taskId must be a task id.');
    const remaining = deadline - Date.now();
    if (remaining <= 0) { closed = true; destroy(); throw fail('verification_source_timeout', 'The verification source ran past its absolute deadline.'); }
    let timer;
    const timeout = new Promise((_, rej) => { timer = setTimeout(() => { closed = true; destroy(); rej(fail('verification_source_timeout', 'The verification source ran past its absolute deadline.')); }, remaining); });
    try {
      await client.query(`SET LOCAL statement_timeout = ${Math.max(1, Math.floor(remaining))}`);
      const res = await Promise.race([client.query(def.sql, [tenantId, rootTaskId, ...values]), timeout]);
      return Object.freeze(res.rows.slice(0, MAX_ROWS).map((r) => frozenCopy(r)));
    } catch (cause) {
      if (cause instanceof VerificationReaderError) throw cause;
      closed = true; destroy();
      throw fail('verification_read_failed', 'A verification read failed.');
    } finally { clearTimeout(timer); }
  };
  return { reader: Object.freeze({ read }), close, deadlineMs: deadline, budgetMs: budget };
}

/** Race one async source run against the absolute deadline. A late result is discarded and can never be applied. */
async function runWithDeadline(run, deadlineMs, onTimeout) {
  let timer;
  const remaining = deadlineMs - Date.now();
  if (remaining <= 0) { onTimeout(); throw fail('verification_source_timeout', 'The verification source ran past its absolute deadline.'); }
  const timeout = new Promise((_, rej) => { timer = setTimeout(() => { onTimeout(); rej(fail('verification_source_timeout', 'The verification source ran past its absolute deadline.')); }, remaining); });
  const work = Promise.resolve().then(run);
  work.catch(() => {}); // a stalled/late rejection after the deadline must not become an unhandled rejection
  try { return await Promise.race([work, timeout]); } finally { clearTimeout(timer); }
}

module.exports = { deepFreeze, frozenCopy, DEFAULT_ACQUIRE_MS, openVerificationReader, runWithDeadline, VerificationReaderError, READS, DEFAULT_TIMEOUT_MS, HARD_MAX_TIMEOUT_MS, MAX_READS, clampTimeout };
