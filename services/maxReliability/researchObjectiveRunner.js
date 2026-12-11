'use strict';

/**
 * MAX-P0-006 -- advances ONE Tenant 10 research objective: runs a research-only cycle through the existing grant machinery when (and only
 * when) one is due. It is the driver's `advance` hook; it is never a loop of its own and never polls.
 *
 *  - Every wake is DERIVED from durable state (cycle ledger `obj:<root>:<n>`, the Tenant 10 day-spend ledger, the grant authority);
 *    nothing is held in memory, so restarts, UTC days and disconnects change nothing. The runner offers only FUTURE wake times: a blocked or
 *    release-gated objective is retried at the driver's own durable verification-poll cadence (1h..6h, attempt-bounded), never continuously.
 *  - Real Google Places activity needs explicit contract authority (`evaluateResearchProvider`: provider listed, usd/calls caps) checked here
 *    before every cycle; cumulative spend/calls come from the durable debit ledger and are reported as per-cycle accounting.
 *  - A daily-ceiling stop is a WAIT until the next UTC day, not a failure. Only cycle/grant/deadline exhaustion ends the objective, and then
 *    it escalates with the verified progress so far (the ledger keeps every retained business).
 *  - It writes no outreach hold, DNC or setter state (`recordHold` is a recorder, never a writer), and calls no enrichment or send path.
 *  - Historical v1 grants retain their per-cycle release gate. Standing v2 grants are signed to one deterministic objective, bounded to eight cycles,
 *    and cannot authorize a successor objective.
 */
const { READS } = require('./outcomeVerifiers/reads');
const { qualify, TARGET } = require('./outcomeVerifiers/researchDiscovery');
const { evaluateResearchProvider } = require('./objectiveGovernance');
const binding = require('./researchObjectiveBinding');
const { PLACES_UPPER_BOUND } = require('../../utils/apiPricing');
const grants = require('../scoutResearchOnlyGrant');
const DAY_MS = 86_400_000;
const DEFAULT_GAP_MS = 0;
const BLOCKED_RETRY_MS = 3_600_000;
const ALERT_COOLDOWN_MS = 6 * 3_600_000;
const TENANT = '10';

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
  const lastAlert = new Map(); // alert rate limiting only (never a wake condition)
  const searchMicros = Math.ceil(PLACES_UPPER_BOUND.text_search * 1e6);

  const raise = (type, rootTaskId, detail) => {
    const key = `${type}:${rootTaskId}`; const t = now();
    if (t - (lastAlert.get(key) || 0) < ALERT_COOLDOWN_MS) return;
    lastAlert.set(key, t);
    try { alert({ type, tenantId: TENANT, rootTaskId, ...detail }); } catch { /* an alert sink must never break the runner */ }
  };

  /** Ledger view for one root: its cycles, active lease, and any configured gap. */
  async function ledger(rootTaskId) {
    const { rows } = await pool.query(
      `SELECT cycle_number, cycle_id, state, finished_at, lease_expires_at, clock_timestamp() AS db_now
         FROM scout_research_only_cycles WHERE tenant_id=$1 AND cycle_id LIKE $2 ORDER BY cycle_number`, [TENANT, `obj:${rootTaskId}:%`]);
    const dbNow = rows[0] ? new Date(rows[0].db_now).getTime() : now();
    let readyAt = 0; let inProgress = false;
    for (const r of rows) {
      if (r.state === 'claimed' && new Date(r.lease_expires_at).getTime() > dbNow) { inProgress = true; readyAt = Math.max(readyAt, new Date(r.lease_expires_at).getTime()); }
      else if (r.finished_at) readyAt = Math.max(readyAt, new Date(r.finished_at).getTime() + gapMs);
    }
    return { cycles: rows.length, readyAt, inProgress };
  }

  /** Durable accounting of this objective's real Google activity (debits are written before each HTTP attempt and never refunded). */
  async function accounting(rootTaskId) {
    const a = await binding.objectiveSpend(pool, rootTaskId);
    return { spentUsd: a.spentUsd, calls: a.calls };
  }

  /**
   * Spend today (UTC) versus the effective daily ceiling, DB-derived so a restart cannot lose a daily wait. A pre-check only (the grant
   * claim and the reservation meter stay authoritative): Tenant 10's research ledger against the grant/policy ceiling, AND the provider-wide
   * metered total against the shared `api_spend_policies` daily limit, so a day already spent by other callers is a wait, not a consumed cycle.
   */
  async function dailyState() {
    const spent = Number((await pool.query(`SELECT COALESCE(sum(reserved_usd_micros),0)::bigint AS m FROM scout_research_google_spend
      WHERE tenant_id=$1 AND usage_day=(clock_timestamp() AT TIME ZONE 'UTC')::date`, [TENANT])).rows[0].m);
    const limits = await grants.policyLimits(pool);
    const cap = Math.min(5_000_000, limits.dailyMicros === null ? Infinity : limits.dailyMicros);
    let providerExhausted = false;
    if (limits.dailyMicros !== null) {
      const present = (await pool.query("SELECT to_regclass('public.api_usage_events') IS NOT NULL AS e")).rows[0].e;
      if (present) {
        const used = Number((await pool.query(`SELECT COALESCE(sum(ceil(COALESCE(estimated_usd,reserved_usd)*1000000)),0)::bigint AS m FROM api_usage_events
          WHERE provider='google_places' AND created_at >= date_trunc('day', clock_timestamp() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'`)).rows[0].m);
        const inFlight = Number((await pool.query(`SELECT COALESCE(sum(reserved_usd_micros),0)::bigint AS m FROM scout_research_google_spend
          WHERE tenant_id=$1 AND api_usage_id IS NULL AND state IN ('reserved','uncertain') AND usage_day=(clock_timestamp() AT TIME ZONE 'UTC')::date`, [TENANT])).rows[0].m);
        providerExhausted = used + inFlight + searchMicros > limits.dailyMicros;
      }
    }
    return { exhausted: spent + searchMicros > cap || providerExhausted, monthlyExhausted: limits.monthlyRemainingMicros !== null && limits.monthlyRemainingMicros < searchMicros };
  }

  /** Historical grants remain release-gated; a v2 grant is bounded by its signed objective and cycle ceiling. */
  async function releaseGated() {
    const g = (await pool.query("SELECT grant_id,manifest FROM scout_research_only_grants WHERE tenant_id=$1 AND revoked_at IS NULL", [TENANT])).rows[0];
    if (!g) return false;
    if (g.manifest?.authorizationPolicyVersion === 'scout-research-authorization-v2') return false;
    const released = Number((await pool.query('SELECT COALESCE(max(released_cycles),0)::int AS n FROM scout_research_cycle_releases WHERE grant_id=$1', [g.grant_id])).rows[0].n);
    const used = Number((await pool.query('SELECT count(*)::int AS n FROM scout_research_only_cycles WHERE grant_id=$1', [g.grant_id])).rows[0].n);
    return used >= released;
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
  async function advance({ tenantId, rootTaskId, halted = false, contract, escalate, executeNow = null }) {
    if (String(tenantId) !== TENANT) return { ran: false, reason: 'tenant_not_permitted' };
    if (!binding.isRootId(rootTaskId)) return { ran: false, reason: 'root_invalid' };
    if (halted) return { ran: false, reason: 'objective_halted' };
    const t = now();
    const have = await qualifiedCount(rootTaskId).catch(() => null);
    if (have !== null && have >= TARGET) return { ran: false, reason: 'target_met', qualified: have };
    const led = await ledger(rootTaskId);
    const nextCycleId = cycleIdFor(rootTaskId, led.cycles + 1);
    if (executeNow && (executeNow.cycleId !== nextCycleId || !executeNow.grantId || !executeNow.controlKey)) return { ran: false, reason: 'execute_now_cycle_changed' };
    if (executeNow) {
      const authorized = (await pool.query(`SELECT 1 FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2::uuid
        AND event='objective_execute_now_requested' AND detail->>'cycleId'=$3 AND detail->>'grantId'=$4
        AND detail->>'controlKey'=$5 LIMIT 1`, [TENANT, rootTaskId, nextCycleId, executeNow.grantId, executeNow.controlKey])).rows[0];
      if (!authorized) return { ran: false, reason: 'execute_now_not_authorized' };
    }
    if (led.inProgress) return { ran: false, reason: 'cycle_in_progress', nextAt: new Date(led.readyAt).toISOString() };
    if (led.readyAt > t && !executeNow) return { ran: false, reason: 'between_cycles', nextAt: new Date(led.readyAt).toISOString() };

    // Explicit provider authority + cumulative accounting, enforced at execution (before any cycle can claim or spend).
    const acct = await accounting(rootTaskId);
    const authority = evaluateResearchProvider({ contract, provider: 'google_places', halted, nowMs: t, spentUsd: acct.spentUsd, calls: acct.calls, nextUsd: searchMicros / 1e6 });
    if (!authority.allowed) {
      raise(`research_objective_provider_${authority.reason}`, rootTaskId, { reason: authority.reason, spentUsd: acct.spentUsd, calls: acct.calls });
      if (authority.terminal && typeof escalate === 'function') await escalate('research_objective_budget_exhausted', { reason: authority.reason, spentUsd: acct.spentUsd, calls: acct.calls });
      return { ran: false, reason: authority.reason, terminal: authority.terminal === true, accounting: acct };
    }

    const day = await dailyState();
    if (day.monthlyExhausted) { // the aggregate monthly ceiling is terminal for this objective
      raise('research_objective_budget_exhausted', rootTaskId, { reason: 'monthly_budget' });
      if (typeof escalate === 'function') await escalate('research_budget_exhausted', { reason: 'monthly_budget' });
      return { ran: false, reason: 'budget_exhausted', terminal: true, accounting: acct };
    }
    if (day.exhausted) return { ran: false, reason: 'daily_budget_wait', nextAt: new Date(nextUtcDay(t)).toISOString(), accounting: acct };
    if (await releaseGated()) {
      raise('research_objective_awaiting_cycle_release', rootTaskId, { cyclesUsed: led.cycles });
      return { ran: false, reason: 'awaiting_cycle_release', accounting: acct };
    }
    if (executeNow) {
      const open = (await pool.query('SELECT grant_id FROM scout_research_only_grants WHERE tenant_id=$1 AND revoked_at IS NULL', [TENANT])).rows[0];
      if (!open || open.grant_id !== executeNow.grantId) return { ran: false, reason: 'execute_now_grant_changed' };
    }

    // The `halted` argument is the driver's per-tick snapshot. Re-read the DURABLE halt immediately before any research activity begins
    // (the claim and every provider reservation re-check it again under the root lock), so a halt recorded mid-tick is honoured.
    if (await binding.readHalt(pool, rootTaskId)) return { ran: false, reason: 'objective_halted' };
    const out = await run(nextCycleId);
    if (!out) { raise('research_objective_no_grant', rootTaskId, {}); return { ran: false, reason: 'no_open_grant' }; }
    if (out.intelligenceDisposition) {
      const disposition = out.intelligenceDisposition;
      const ran = !out.halted && disposition.replenishment.state === 'completed';
      return { ran, reason: disposition.replenishment.status,
        ...(out.halted ? { detail: out.halted } : {}), disposition, accounting: await accounting(rootTaskId) };
    }
    const halt = out.halted || null;
    const after = await accounting(rootTaskId);
    if (halt === 'research_only_objective_halted') return { ran: false, reason: 'objective_halted', accounting: after };
    if (halt === 'research_only_objective_budget_exhausted') {
      raise('research_objective_budget_exhausted', rootTaskId, { reason: 'objective_cap', spentUsd: after.spentUsd, calls: after.calls });
      if (typeof escalate === 'function') await escalate('research_objective_budget_exhausted', { reason: 'objective_cap', spentUsd: after.spentUsd, calls: after.calls });
      return { ran: false, reason: 'research_budget_exhausted', terminal: true, accounting: after };
    }
    if (halt === 'research_only_daily_budget_exhausted') return { ran: false, reason: 'daily_budget_wait', nextAt: new Date(nextUtcDay(t)).toISOString(), accounting: after };
    if (halt === 'research_only_awaiting_cycle_release') { raise('research_objective_awaiting_cycle_release', rootTaskId, { cyclesUsed: led.cycles }); return { ran: false, reason: 'awaiting_cycle_release', accounting: after }; }
    if (halt === 'research_only_monthly_budget_exhausted') {
      raise('research_objective_budget_exhausted', rootTaskId, { reason: 'monthly_budget' });
      if (typeof escalate === 'function') await escalate('research_budget_exhausted', { reason: 'monthly_budget' });
      return { ran: false, reason: 'budget_exhausted', terminal: true, accounting: after };
    }
    if (halt === 'research_only_cycles_exhausted') {
      raise('research_objective_cycles_exhausted', rootTaskId, { cyclesUsed: led.cycles });
      if (typeof escalate === 'function') await escalate('research_cycles_exhausted', { cyclesUsed: led.cycles });
      return { ran: false, reason: 'cycles_exhausted', terminal: true, accounting: after };
    }
    if (halt && halt !== 'research_only_cycle_stopped') { // revision, schema, grant window, source or any other refusal: blocked, never bypassed
      raise('research_objective_blocked', rootTaskId, { reason: String(halt).slice(0, 80) });
      return { ran: false, reason: 'blocked', detail: String(halt).slice(0, 80), accounting: after };
    }
    const ro = out.researchOnly || {};
    // A cycle that stopped because the objective's own cap or a recorded halt refused a reservation ends the objective's research here.
    const stopReason = String(ro.discoveryReason || ro.reason || '');
    if (/objective_halted/.test(stopReason)) return { ran: true, reason: 'objective_halted', stopped: true, accounting: after };
    if (/research_budget_exhausted/.test(stopReason)) {
      raise('research_objective_budget_exhausted', rootTaskId, { reason: 'objective_cap', spentUsd: after.spentUsd, calls: after.calls });
      if (typeof escalate === 'function') await escalate('research_objective_budget_exhausted', { reason: 'objective_cap', spentUsd: after.spentUsd, calls: after.calls });
      return { ran: true, reason: 'research_budget_exhausted', terminal: true, accounting: after };
    }
    if (/monthly|aggregate/.test(String(ro.discoveryReason || ro.reason || ''))) {
      raise('research_objective_budget_exhausted', rootTaskId, { reason: 'aggregate_budget' });
      if (typeof escalate === 'function') await escalate('research_budget_exhausted', { reason: 'aggregate_budget' });
      return { ran: true, reason: 'budget_exhausted', terminal: true, accounting: after };
    }
    if (authority.usdCap && after.spentUsd >= 0.8 * authority.usdCap) raise('research_objective_budget_near_cap', rootTaskId, { spentUsd: after.spentUsd, usdCap: authority.usdCap });
    return { ran: true, cycleNumber: ro.cycleNumber || led.cycles + 1, retained: Number(ro.retainedCandidates || 0), stopped: halt === 'research_only_cycle_stopped', accounting: after };
  }

  /**
   * Wake a standing grant when a single cycle can be attempted. The driver has
   * a 250 ms minimum sleep, single-flight lock and durable cycle lease; grant,
   * objective and spending checks remain authoritative in advance and claim.
   */
  async function nextAt(rootTaskIds) {
    const t = now(); let best = null;
    const day = await dailyState().catch(() => null);
    if (!day) return null; // unavailable spending enforcement cannot create an immediate wake loop
    const grant = (await pool.query("SELECT grant_id,manifest,max_cycles,expires_at FROM scout_research_only_grants WHERE tenant_id=$1 AND revoked_at IS NULL", [TENANT])).rows[0];
    const expectedObjectiveId = grant?.manifest?.authorizationPolicyVersion === 'scout-research-authorization-v2'
      ? require('./researchObjectiveContext').deterministicObjectiveId({ grantId: grant.grant_id,
        researchMissionId: grant.manifest.researchMissionId, researchMissionHash: grant.manifest.researchMissionHash }) : null;
    for (const id of rootTaskIds) {
      if (!binding.isRootId(id)) continue;
      const root = (await pool.query('SELECT state,objective_id FROM max_durable_execution_tasks WHERE tenant_id=$1 AND id=$2::uuid', [TENANT, id])).rows[0];
      if (!root || ['completed', 'failed', 'cancelled', 'escalated'].includes(root.state) || await binding.readHalt(pool, id)) continue;
      const have = await qualifiedCount(id).catch(() => null);
      if (have === null || have >= TARGET) continue;
      const led = await ledger(id);
      let at = led.readyAt > t ? led.readyAt : null;
      if (day && day.exhausted && !day.monthlyExhausted) at = Math.max(at || 0, nextUtcDay(t));
      else if (grant?.manifest?.authorizationPolicyVersion === 'scout-research-authorization-v2'
        && String(root.objective_id) === expectedObjectiveId && Date.parse(grant.expires_at) > t
        && led.cycles < Number(grant.max_cycles) && !led.inProgress && !day?.monthlyExhausted)
        at = Math.max(at || 0, t);
      if (at !== null && (best === null || at < best)) best = at;
    }
    return best;
  }
  return Object.freeze({ advance, nextAt, cycleIdFor });
}

module.exports = { createResearchObjectiveRunner, defaultRunCycle, cycleIdFor, nextUtcDay, TENANT, DEFAULT_GAP_MS };
