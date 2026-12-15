'use strict';

/**
 * MAX-P0-006 (independent review B1 + B2) -- the authoritative binding between a research-only cycle and the Tenant 10 objective that owns it.
 *
 * A cycle id of the form `obj:<root>:<n>` is only a label. It is never proof of ownership: every use here resolves the root in
 * `max_durable_execution_tasks` (tenant '10', a real objective-orchestration ROOT, not terminal), validates the persisted contract, reads the
 * durable halt and the objective's cumulative Google ledger, and only then lets a cycle be claimed or a provider call be reserved. Any
 * `obj:` id that does not validate is refused (fail closed); ids without the prefix are other research-only cycles and are untouched.
 *
 * The caller (`reserveGoogle`) runs this inside the reservation transaction, after it holds the Tenant 10 spend advisory lock (every ledger
 * insert takes that lock, so the cumulative read cannot race another reservation) and takes the root row FOR SHARE here. A halt records its
 * event while holding the root FOR UPDATE, so a reservation is either ordered wholly before the halt (already-authorized in-flight work,
 * counted in the ledger) or sees the halt and is refused. The ledger row is written before the HTTP attempt and never refunded, so in-flight
 * reservations are part of every cap calculation. No schema change; the provider-wide $/day and $/month limits stay in the callers.
 */
const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
const { evaluateResearchProvider } = require('./objectiveGovernance');

const TENANT = '10';
const UUID = '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}';
const ROOT_ID_RE = new RegExp(`^${UUID}$`);
const OBJECTIVE_CYCLE_RE = new RegExp(`^obj:(${UUID}):([1-9][0-9]{0,5})$`);
const TERMINAL = Object.freeze(['completed', 'failed', 'cancelled', 'escalated']);

const isRootId = (v) => typeof v === 'string' && ROOT_ID_RE.test(v);
const isObjectiveCycleId = (v) => typeof v === 'string' && v.startsWith('obj:');
const parseObjectiveCycleId = (v) => { const m = typeof v === 'string' ? OBJECTIVE_CYCLE_RE.exec(v) : null; return m ? { rootTaskId: m[1], n: Number(m[2]) } : null; };

/** The durable halt state of one objective root (latest halt/resume event, the same read as getObjectiveControl). */
async function readHalt(db, rootTaskId) {
  if (!isRootId(rootTaskId)) return false;
  const r = await db.query(`SELECT event FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2::uuid
    AND event IN ('objective_halted','objective_resumed') ORDER BY id DESC LIMIT 1`, [TENANT, rootTaskId]);
  return Boolean(r.rows[0] && r.rows[0].event === 'objective_halted');
}

// Only status needs to distinguish malformed data from a real zero balance.
// Keep the reservation query and its result contract independent of these diagnostics.
const STATUS_CHECK = `, count(*) FILTER (
  WHERE s.reserved_usd_micros IS NULL OR s.reserved_usd_micros NOT BETWEEN 1 AND 5000000
     OR c.cycle_id !~ '^obj:[^:]+:[1-9][0-9]{0,5}$'
)::int AS invalid`;

/** Each reservation counts once, regardless of settlement or shared-meter linkage. */
async function objectiveDebitTotals(db, rootTaskId, { checkIntegrity = false } = {}) {
  if (!isRootId(rootTaskId)) throw Object.assign(new Error('A valid objective root id is required.'), { code: 'research_objective_root_invalid' });
  return (await db.query(
    `SELECT COALESCE(sum(s.reserved_usd_micros),0)::bigint AS micros, count(*)::int AS calls${checkIntegrity ? STATUS_CHECK : ''}
       FROM scout_research_google_spend s JOIN scout_research_only_cycles c ON c.grant_id=s.grant_id AND c.cycle_number=s.cycle_number
      WHERE c.tenant_id=$1 AND s.tenant_id=$1 AND c.cycle_id LIKE $2`, [TENANT, `obj:${rootTaskId}:%`])).rows[0];
}

/** Cumulative Google activity of one objective: every debit ever written for its `obj:<root>:%` cycles (in-flight included, never refunded). */
async function objectiveSpend(db, rootTaskId) {
  const r = await objectiveDebitTotals(db, rootTaskId);
  return { micros: Number(r.micros), calls: Number(r.calls), spentUsd: Number(r.micros) / 1e6 };
}

/**
 * Resolve and authorize the objective behind a cycle id. Returns { bound:false } for a non-objective cycle id, { bound:true, ... } when the
 * objective is authoritative and funds `nextMicros` more spend and one more call, or { refused:true, reason, terminal } otherwise.
 * Must run inside the caller's transaction (it locks the root row FOR SHARE).
 */
async function bindObjectiveCycle(db, { cycleId, nextMicros = 0, nowMs = Date.now() } = {}) {
  if (!isObjectiveCycleId(cycleId)) return { bound: false };
  const refuse = (reason, extra = {}) => ({ refused: true, reason, ...extra });
  const parsed = parseObjectiveCycleId(cycleId);
  if (!parsed) return refuse('objective_cycle_invalid');
  const root = (await db.query(`SELECT id, state, immutable_input, objective_id FROM max_durable_execution_tasks
     WHERE id=$1::uuid AND tenant_id=$2 AND parent_task_id IS NULL
       AND execution_scope->>'kind'='objective_orchestration' AND execution_scope->>'role'='root' FOR SHARE`, [parsed.rootTaskId, TENANT])).rows[0];
  if (!root) return refuse('objective_not_found');
  if (TERMINAL.includes(root.state)) return refuse('objective_terminal');
  let contract;
  try { contract = C.validateObjectiveContract(root.immutable_input && root.immutable_input.contract, { allowExpired: true }); }
  catch (_) { return refuse('objective_contract_invalid'); }
  const halted = await readHalt(db, parsed.rootTaskId);
  const spend = await objectiveSpend(db, parsed.rootTaskId);
  const auth = evaluateResearchProvider({ contract, provider: 'google_places', halted, nowMs, spentUsd: spend.spentUsd, calls: spend.calls, nextUsd: nextMicros / 1e6 });
  if (!auth.allowed) return refuse(auth.reason, { terminal: auth.terminal === true, spend });
  return { bound: true, rootTaskId: parsed.rootTaskId, objectiveId: String(root.objective_id), n: parsed.n,
    spend, remainingUsd: auth.remainingUsd, remainingCalls: auth.remainingCalls };
}

module.exports = { bindObjectiveCycle, readHalt, objectiveSpend, objectiveDebitTotals, isRootId, isObjectiveCycleId, parseObjectiveCycleId, TENANT };
