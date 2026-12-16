'use strict';

// Operator control for exactly one already-released cycle. The Max driver owns
// the single-flight lock; the research-only claim and reservation ledger remain
// the final authority over dispatch and spending.
const { createMaxObjectiveDriver } = require('./maxObjectiveDriver');
const { createResearchObjectiveRunner } = require('./researchObjectiveRunner');
const { createAlertSink } = require('./researchObjectiveAlerts');
const { researchExecutors } = require('./researchObjectiveExecutors');
const { validateOpenGrantBindings } = require('../scoutResearchOnlyGrant');
const { authorizeObjectiveAdmission } = require('./objectiveAdmissionAuthorization');
const { resolveResearchObjectiveContext } = require('./researchObjectiveContext');

const fail = (reason) => ({ status: 'blocked', reason });
const cycleIdFor = (root, n) => `obj:${root}:${n}`;
const researchOutcome = (row) => {
  const r = row?.result || {};
  const provider = r.providerReceipt?.providers?.find(p => p.provider === 'google_places' && p.executed);
  return { cycleState: row.state, retainedCandidates: Number(r.retainedCandidates || 0),
    previouslyKnownCandidates: Number(r.previouslyKnownCandidates || 0), identityCollisions: Number(r.identityCollisions || 0),
    googleReservedUsdMicros: Number(r.googleReservedUsdMicros || 0), googleStatus: provider?.queries?.[0]?.status || null,
    discoveryOutcome: r.providerReceipt?.discovery?.outcome || null, blocker: r.providerReceipt?.discovery?.blocker || null };
};

async function executeResearchNow({ pool, verificationReaderPool, tenantId, rootTaskId, objectiveId, operatorId,
  expectedCycleNumber, confirmation, controlKey, env = process.env, runCycle } = {}) {
  if (String(tenantId) !== '10' || !/^[0-9a-f-]{36}$/i.test(String(rootTaskId)) || !/^[0-9a-f-]{36}$/i.test(String(objectiveId))) return fail('objective_identity_invalid');
  if (!/^[1-9][0-9]{0,18}$/.test(String(operatorId)) || !/^[a-zA-Z0-9_.:-]{1,120}$/.test(String(controlKey))) return fail('operator_or_control_key_invalid');
  if (!Number.isSafeInteger(expectedCycleNumber) || expectedCycleNumber < 1 || expectedCycleNumber > 8) return fail('expected_cycle_invalid');
  if (confirmation !== `Execute one released research cycle for objective ${objectiveId}; Google Places charges may apply within the existing grant limits.`) return fail('confirmation_required');
  const initialAuth = await authorizeObjectiveAdmission(pool, { id: operatorId, authorizedTenantId: '10' }, '10');
  if (!initialAuth.authorized) return fail('operator_unauthorized');
  const binding = await validateOpenGrantBindings(pool, { env });
  if (!binding.ok) return fail(binding.reason);
  let approvedContext;
  try { approvedContext = await resolveResearchObjectiveContext(pool, { env }); }
  catch (err) { return fail(err.code || 'research_context_invalid'); }
  if (approvedContext.grantId !== binding.grantId) return fail('research_grant_changed');
  const alert = createAlertSink({ env });
  const runner = createResearchObjectiveRunner({ pool, runCycle, alert, env });
  const driver = createMaxObjectiveDriver({ pool, verificationReaderPool, env, executors: researchExecutors(), onAlert: alert,
    advance: { run: runner.advance, nextAt: runner.nextAt }, options: { tenantIds: ['10'], concurrency: 1, perTenantMax: 1, maxTasksPerTick: 2 } });
  const cycleId = cycleIdFor(rootTaskId, expectedCycleNumber);
  const authorize = async (root) => {
    if (String(root.objectiveId) !== objectiveId) return fail('objective_identity_changed');
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query("SET LOCAL lock_timeout='5000ms'");
      const auth = await authorizeObjectiveAdmission(client, { id: operatorId, authorizedTenantId: '10' }, '10');
      if (!auth.authorized) { await client.query('ROLLBACK'); return fail('operator_unauthorized'); }
      const task = (await client.query(`SELECT t.state,t.fence_epoch,o.status AS objective_status,o.context AS objective_context FROM max_durable_execution_tasks t
        JOIN operator_objectives o ON o.tenant_id=t.tenant_id AND o.id::text=t.objective_id
        WHERE t.tenant_id='10' AND t.id=$1::uuid AND t.objective_id=$2 FOR UPDATE OF t,o`, [rootTaskId, objectiveId])).rows[0];
      if (!task || task.objective_status !== 'active' || ['completed','failed','cancelled','escalated'].includes(task.state)) { await client.query('ROLLBACK'); return fail('objective_not_active'); }
      const canonical = x => JSON.stringify({ geography: [...(x?.geography || [])].sort(), segments: [...(x?.segments || [])].sort() });
      if (canonical(task.objective_context) !== canonical(approvedContext.context)) { await client.query('ROLLBACK'); return fail('research_objective_mission_changed'); }
      const halt = (await client.query(`SELECT event FROM max_durable_execution_task_events WHERE tenant_id='10' AND task_id=$1::uuid
        AND event IN ('objective_halted','objective_resumed') ORDER BY id DESC LIMIT 1`, [rootTaskId])).rows[0];
      if (halt?.event === 'objective_halted') { await client.query('ROLLBACK'); return fail('objective_halted'); }
      const grantId = binding.grantId;
      const currentGrant = (await client.query(`SELECT grant_id FROM scout_research_only_grants WHERE tenant_id='10' AND grant_id=$1
        AND revoked_at IS NULL AND clock_timestamp()>=not_before AND clock_timestamp()<expires_at`, [grantId])).rows[0];
      if (!currentGrant) { await client.query('ROLLBACK'); return fail('research_grant_changed'); }
      const rows = (await client.query(`SELECT cycle_id,state,result,lease_expires_at,clock_timestamp() AS db_now FROM scout_research_only_cycles
        WHERE tenant_id='10' AND cycle_id LIKE $1 ORDER BY cycle_number`, [`obj:${rootTaskId}:%`])).rows;
      if (rows.length + 1 !== expectedCycleNumber) {
        const prior = rows.find(r => r.cycle_id === cycleId);
        await client.query('ROLLBACK');
        if (!prior) return fail('execute_now_cycle_changed');
        const live = prior.state === 'claimed' && new Date(prior.lease_expires_at) > new Date(prior.db_now);
        return { status: prior.state === 'claimed' ? (live ? 'already_running' : 'blocked') : prior.state === 'completed' ? 'completed' : 'blocked',
          reason: prior.state === 'claimed' && !live ? 'cycle_outcome_uncertain' : prior.state !== 'claimed' && prior.state !== 'completed' ? `cycle_${prior.state}` : null,
          cycleId, cycleNumber: expectedCycleNumber, researchOutcome: prior.state === 'claimed' ? null : researchOutcome(prior) };
      }
      const allowance = (await client.query('SELECT COALESCE(max(released_cycles),0)::int AS n FROM scout_research_cycle_releases WHERE grant_id=$1', [grantId])).rows[0].n;
      const used = (await client.query('SELECT count(*)::int AS n FROM scout_research_only_cycles WHERE grant_id=$1', [grantId])).rows[0].n;
      if (used >= allowance) { await client.query('ROLLBACK'); return fail('awaiting_cycle_release'); }
      const existing = (await client.query(`SELECT detail FROM max_durable_execution_task_events WHERE tenant_id='10' AND task_id=$1::uuid
        AND event='objective_execute_now_requested' AND detail->>'cycleId'=$2 ORDER BY id DESC LIMIT 1`, [rootTaskId, cycleId])).rows[0];
      if (existing && (existing.detail.controlKey !== controlKey || existing.detail.grantId !== grantId)) {
        await client.query('ROLLBACK'); return fail('execute_now_cycle_already_authorized');
      }
      if (!existing) await client.query(`INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,detail)
        VALUES($1,'10',$2,'objective_execute_now_requested',$3::jsonb)`, [rootTaskId, task.fence_epoch, JSON.stringify({ operatorId: String(operatorId), objectiveId, cycleId,
          cycleNumber: expectedCycleNumber, grantId, controlKey, authorizedAt: new Date().toISOString() })]);
      await client.query('COMMIT');
      return { executeNow: { cycleId, cycleNumber: expectedCycleNumber, grantId, controlKey } };
    } catch (err) { await client.query('ROLLBACK').catch(() => {}); throw err; }
    finally { client.release(); }
  };
  // Finalize while still holding the Max driver lock. A crash after a provider
  // outcome but before this event is repaired by a replay from the cycle row.
  const finalize = async (value) => {
    let result = value;
    if (result?.cycleId === cycleId && result.status === 'executed') {
      const row = (await pool.query('SELECT state,result FROM scout_research_only_cycles WHERE tenant_id=$1 AND cycle_id=$2', ['10', cycleId])).rows[0];
      if (row && row.state !== 'claimed') result = { ...result, status: row.state === 'completed' ? 'completed' : 'blocked',
        reason: row.state === 'completed' ? result.reason : `cycle_${row.state}`, researchOutcome: researchOutcome(row) };
    }
    if (result?.cycleId === cycleId) {
      await driver.tasks.recordDriverEvent({ tenantId: '10', taskId: rootTaskId, event: 'objective_driver_decision',
        dedupeKey: `execute-now-outcome:${cycleId}:${result.status}:${result.reason || 'none'}`, detail: { decision: 'execute_now_outcome', operatorId: String(operatorId), objectiveId,
          cycleId, cycleNumber: expectedCycleNumber, status: result.status, reason: result.reason || null } });
    }
    return result;
  };
  try { return await driver.executeNow({ tenantId: '10', rootTaskId, authorize, finalize }); }
  catch (err) { return fail(err.code || 'execute_now_failed'); }
  finally { await alert.flush(); }
}

module.exports = { executeResearchNow };
