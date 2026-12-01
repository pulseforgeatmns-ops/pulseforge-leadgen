'use strict';

/**
 * MAX-P0-006 -- advances ONE Tenant 10 research objective: runs a research-only cycle through the existing grant machinery when (and only
 * when) one is due. It is the driver's `advance` hook; it is never a loop of its own and never polls.
 *
 *  - Due time is derived from the durable cycle ledger (`obj:<root>:<n>` cycle ids), so it survives restarts, UTC days and disconnects.
 *  - A daily-ceiling stop is a WAIT until the next UTC day, not a failure. Only cycle/grant/deadline exhaustion ends the objective, and then
 *    it escalates with the verified progress so far (the ledger keeps every retained business).
 *  - It writes no outreach hold, DNC or setter state (`recordHold` is a recorder, never a writer), and calls no enrichment or send path.
 *  - Cycles beyond the grant's released allowance wait for the operator's existing cycle release; this module never releases one.
 */
const { READS } = require('./outcomeVerifiers/reads');
const { qualify, TARGET } = require('./outcomeVerifiers/researchDiscovery');
const DAY_MS = 86_400_000;
const DEFAULT_GAP_MS = 6 * 3_600_000;
const BLOCKED_RETRY_MS = 3_600_000;
const ALERT_COOLDOWN_MS = 6 * 3_600_000;
const TENANT = '10';
const ROOT_RE = /^[A-Za-z0-9-]{1,64}$/;

const cycleIdFor = (rootTaskId, n) => `obj:${rootTaskId}:${n}`;
const nextUtcDay = (ms) => (Math.floor(ms / DAY_MS) + 1) * DAY_MS + 60_000;

/** Production cycle runner: the existing research-only cycle with a RECORDING (not writing) hold sink. */
function defaultRunCycle(pool, env = process.env) {
  return async (cycleId) => {
    const { GovernedOutboundStore } = require('../governedOutboundStore');
    const { createGovernedOutboundContext } = require('../governedOutboundContext');
    const governed = createGovernedOutboundContext({ tenantId: TENANT });
    const store = new GovernedOutboundStore(pool, TENANT);
    const program = await store.program();
    if (!program) return { halted: 'no_enabled_program' };
    const holds = [];
    const out = await require('../scoutResearchOnlyCycle').runResearchOnlyCycleIfGranted({
      pool, store, program, governed: createGovernedOutboundContext({ governedContext: governed, program, tenantId: TENANT }), cycleId, env,
      recordHold: async (hold) => { holds.push(hold); },
    });
    return out ? { ...out, recordedHolds: holds } : null;
  };
}

function createResearchObjectiveRunner({ pool, runCycle, gapMs = DEFAULT_GAP_MS, alert = () => {}, now = () => Date.now(), env = process.env } = {}) {
  if (!pool || typeof pool.query !== 'function') throw Object.assign(new Error('A pool is required.'), { code: 'research_runner_pool_required' });
  const run = runCycle || defaultRunCycle(pool, env);
  const waits = new Map(); // rootTaskId -> { until, reason } (in-process only: a restart re-derives from the ledger)
  const lastAlert = new Map();

  const raise = (type, rootTaskId, detail) => {
    const key = `${type}:${rootTaskId}`; const t = now();
    if (t - (lastAlert.get(key) || 0) < ALERT_COOLDOWN_MS) return;
    lastAlert.set(key, t);
    try { alert({ type, tenantId: TENANT, rootTaskId, ...detail }); } catch { /* an alert sink must never break the runner */ }
  };

  /** Ledger view for one root: its cycles, and when the next one may start. */
  async function ledger(rootTaskId) {
    const { rows } = await pool.query(
      `SELECT cycle_number, cycle_id, state, finished_at, lease_expires_at, (clock_timestamp() AT TIME ZONE 'UTC')::date AS day, clock_timestamp() AS db_now
         FROM scout_research_only_cycles WHERE tenant_id=$1 AND cycle_id LIKE $2 ORDER BY cycle_number`, [TENANT, `obj:${rootTaskId}:%`]);
    const dbNow = rows[0] ? new Date(rows[0].db_now).getTime() : now();
    let readyAt = 0; let inProgress = false;
    for (const r of rows) {
      if (r.state === 'claimed' && new Date(r.lease_expires_at).getTime() > dbNow) { inProgress = true; readyAt = Math.max(readyAt, new Date(r.lease_expires_at).getTime()); }
      else if (r.finished_at) readyAt = Math.max(readyAt, new Date(r.finished_at).getTime() + gapMs);
    }
    return { cycles: rows.length, readyAt, inProgress };
  }

  /** The same ledger rows and qualification the verifier uses (one SQL source), so no cycle is spent after the target is already met. */
  async function qualifiedCount(rootTaskId) {
    const win = (await pool.query('SELECT created_at FROM max_durable_execution_tasks WHERE tenant_id=$1 AND id=$2::uuid', [TENANT, rootTaskId])).rows[0];
    if (!win) return null;
    const rows = (await pool.query(READS.research_candidates.sql, [TENANT, rootTaskId])).rows;
    const area = (await pool.query(READS.client_service_area.sql, [TENANT, rootTaskId])).rows[0];
    if (!area || !area.service_area) return null;
    return qualify(rows, { serviceArea: [].concat(area.service_area), startedAt: win.created_at }).length;
  }

  /** Run at most one cycle for this root if it is due. Never throws for an ordinary refusal. */
  async function advance({ tenantId, rootTaskId, halted = false, escalate }) {
    if (String(tenantId) !== TENANT) return { ran: false, reason: 'tenant_not_permitted' };
    if (!ROOT_RE.test(String(rootTaskId))) return { ran: false, reason: 'root_invalid' };
    if (halted) return { ran: false, reason: 'objective_halted' };
    const t = now(); const w = waits.get(rootTaskId);
    if (w && t < w.until) return { ran: false, reason: w.reason, nextAt: new Date(w.until).toISOString() };
    const have = await qualifiedCount(rootTaskId).catch(() => null);
    if (have !== null && have >= TARGET) return { ran: false, reason: 'target_met', qualified: have };
    const led = await ledger(rootTaskId);
    if (led.readyAt > t) { waits.set(rootTaskId, { until: led.readyAt, reason: led.inProgress ? 'cycle_in_progress' : 'between_cycles' }); return { ran: false, reason: led.inProgress ? 'cycle_in_progress' : 'between_cycles', nextAt: new Date(led.readyAt).toISOString() }; }

    const out = await run(cycleIdFor(rootTaskId, led.cycles + 1));
    if (!out) { waits.set(rootTaskId, { until: t + BLOCKED_RETRY_MS, reason: 'no_open_grant' }); raise('research_objective_no_grant', rootTaskId, {}); return { ran: false, reason: 'no_open_grant' }; }
    const halt = out.halted || null;
    if (halt === 'research_only_daily_budget_exhausted') {
      const until = nextUtcDay(t); waits.set(rootTaskId, { until, reason: 'daily_budget_wait' });
      return { ran: false, reason: 'daily_budget_wait', nextAt: new Date(until).toISOString() }; // progress is persisted; wait for the next UTC day
    }
    if (halt === 'research_only_awaiting_cycle_release') {
      waits.set(rootTaskId, { until: t + BLOCKED_RETRY_MS, reason: 'awaiting_cycle_release' });
      raise('research_objective_awaiting_cycle_release', rootTaskId, { cyclesUsed: led.cycles });
      return { ran: false, reason: 'awaiting_cycle_release' };
    }
    if (halt === 'research_only_monthly_budget_exhausted') { // the aggregate (monthly) ceiling is terminal for this objective
      raise('research_objective_budget_exhausted', rootTaskId, { reason: 'monthly_budget' });
      if (typeof escalate === 'function') await escalate('research_budget_exhausted', { reason: 'monthly_budget' });
      return { ran: false, reason: 'budget_exhausted', terminal: true };
    }
    if (halt === 'research_only_cycles_exhausted') {
      raise('research_objective_cycles_exhausted', rootTaskId, { cyclesUsed: led.cycles });
      if (typeof escalate === 'function') await escalate('research_cycles_exhausted', { cyclesUsed: led.cycles });
      return { ran: false, reason: 'cycles_exhausted', terminal: true };
    }
    if (halt && halt !== 'research_only_cycle_stopped') { // revision, schema, grant window, source or any other refusal: blocked, never bypassed
      waits.set(rootTaskId, { until: t + BLOCKED_RETRY_MS, reason: 'blocked' });
      raise('research_objective_blocked', rootTaskId, { reason: String(halt).slice(0, 80) });
      return { ran: false, reason: 'blocked', detail: String(halt).slice(0, 80) };
    }
    const ro = out.researchOnly || {};
    if (/monthly|aggregate/.test(String(ro.discoveryReason || ro.reason || ''))) { // the shared monthly/aggregate ceiling is terminal for this objective
      raise('research_objective_budget_exhausted', rootTaskId, { reason: 'aggregate_budget' });
      if (typeof escalate === 'function') await escalate('research_budget_exhausted', { reason: 'aggregate_budget' });
      return { ran: true, reason: 'budget_exhausted', terminal: true };
    }
    waits.set(rootTaskId, { until: t + gapMs, reason: 'between_cycles' });
    return { ran: true, cycleNumber: ro.cycleNumber || led.cycles + 1, retained: Number(ro.retainedCandidates || 0), stopped: halt === 'research_only_cycle_stopped' };
  }

  /** Earliest moment any given root may need a cycle. null = none known (the driver then wakes on its own persisted work). */
  async function nextAt(rootTaskIds) {
    let best = null;
    for (const id of rootTaskIds) {
      if (!ROOT_RE.test(String(id))) continue;
      const w = waits.get(id); let at = w ? w.until : (await ledger(id)).readyAt || now();
      if (at < now()) at = now();
      if (best === null || at < best) best = at;
    }
    return best;
  }
  return Object.freeze({ advance, nextAt, cycleIdFor, _waits: waits });
}

module.exports = { createResearchObjectiveRunner, defaultRunCycle, cycleIdFor, nextUtcDay, TENANT, DEFAULT_GAP_MS };
