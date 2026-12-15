'use strict';

const crypto = require('crypto');
const {
  GOVERNED_OUTBOUND_CONTROL_LOCK_NAMESPACE,
  assertGovernedOutboundTenantId,
  createGovernedOutboundTenantContext,
  parseGovernedOutboundTenantIds,
  maxControlExecutionEnabledForTenant,
} = require('./governedOutboundTenant');

const EXECUTION_HOLD = 'max_control_execution_disabled';
async function controlExecutionAllowed(pool, tenantId, execute) {
  if (execute === false || maxControlExecutionEnabledForTenant(tenantId)) return true;
  // A separately governed research-only grant is not Max execution authority.
  // Preserve its existing scheduler path while maintenance is armed.
  try { return await require('./scoutResearchOnlyCycle').hasResearchOnlyOpportunity(pool); }
  catch { return false; } // An unverified exception cannot authorize execution.
}

// In-process reservation plus a session advisory lock. The reservation closes
// the gap before the database lock returns; the advisory lock covers another
// worker. The lock namespace is not the send/tick namespace, so Scout work
// does not take Emmett's lock.
const cycles = new Map();
const background = new Set();
// SPEC-SCOUT-P0-005: one throttle per process, shared by every caller of the
// dispatcher (HTTP cron and the in-process clock), so duplicate schedulers do
// not double the diagnostic stream.
let holdLog = require('./researchHoldLogThrottle').createResearchHoldLogThrottle();

function defaultRunControl(options) {
  return require('./maxOutboundControlLoop').runMaxOutboundControlLoop(options);
}

function resolveTenantIds({ tenantId = null, tenantIds = null } = {}) {
  if (tenantId != null && String(tenantId).trim()) {
    return [assertGovernedOutboundTenantId(tenantId)];
  }
  if (Array.isArray(tenantIds) && tenantIds.length) {
    return [...new Set(tenantIds.map(assertGovernedOutboundTenantId))];
  }
  return parseGovernedOutboundTenantIds();
}

function publicTenantStatus({ tenantId, status, cycleId, reason, timestamp }) {
  return {
    tenant: String(tenantId),
    status,
    cycleId: cycleId || null,
    reason: reason || null,
    timestamp,
  };
}

function track(promise) {
  const tracked = Promise.resolve(promise).finally(() => {
    background.delete(tracked);
  });
  background.add(tracked);
  return tracked;
}

async function whenControlDispatchSettled() {
  while (background.size) {
    await Promise.allSettled([...background]);
  }
}

function resetControlDispatchForTests(throttleOptions) {
  cycles.clear();
  background.clear();
  holdLog = require('./researchHoldLogThrottle').createResearchHoldLogThrottle(throttleOptions);
}

async function admitControlCycle(pool, tenantId) {
  const tid = assertGovernedOutboundTenantId(tenantId);
  if (cycles.has(tid)) return { admitted: false, reason: 'overlap', cycleId: null };
  const ctx = createGovernedOutboundTenantContext(tid);
  const cycleId = `moc_${tid}_${crypto.randomBytes(8).toString('hex')}`;
  cycles.set(tid, { cycleId });
  let client = null;
  try {
    client = await pool.connect();
    const locked = (await client.query(
      'SELECT pg_try_advisory_lock($1,$2) AS locked',
      [ctx.controlLockNamespace, ctx.advisoryLockKey]
    )).rows[0]?.locked === true;
    if (!locked) {
      cycles.delete(tid);
      client.release();
      return { admitted: false, reason: 'overlap', cycleId: null };
    }
    let released = false;
    const release = async () => {
      if (released) return;
      released = true;
      cycles.delete(tid);
      try {
        await client.query(
          'SELECT pg_advisory_unlock($1,$2)',
          [ctx.controlLockNamespace, ctx.advisoryLockKey]
        );
      } finally {
        client.release();
      }
    };
    return { admitted: true, reason: null, cycleId, release };
  } catch (error) {
    cycles.delete(tid);
    if (client) {
      try { client.release(); } catch (_) { /* connection already closed */ }
    }
    throw error;
  }
}

// The dispatcher has already answered "started" for this tenant. Without a
// durable row, a crashed cycle reads the same as one that never needed to run.
async function recordControlCycleFailure(pool, { tenantId, cycleId, error, logger = console }) {
  if (typeof pool?.query !== 'function') return;
  try {
    await pool.query(`
      INSERT INTO agent_log (agent_name, action, payload, status, error_msg, ran_at, client_id)
      VALUES ('max_outbound_control', 'control_cycle', $1::jsonb, 'failed', $2, NOW(), $3)
    `, [JSON.stringify({ tenantId: String(tenantId), cycleId, replenishment: { status: 'failed' } }),
      String(error?.code || error?.message || 'control_cycle_failed').slice(0, 200),
      createGovernedOutboundTenantContext(tenantId).clientId]);
  } catch (logError) {
    logger.error?.('[max-outbound-control] cycle failure record failed', logError.code || logError.message);
  }
}

function launchControlCycle({
  pool,
  tenantId,
  cycleId,
  execute,
  logger,
  runControl,
  release,
}) {
  const launched = (async () => {
    try {
      const result = await runControl({
        pool,
        execute,
        logger,
        tenantId,
        cycleId,
      });
      const decision = holdLog(tenantId, result);
      if (decision.emit) {
        const diagnostic = result?.researchOnly?.diagnostic || null;
        logger.log?.('[max-outbound-control] cycle finished', JSON.stringify({
          tenant: tenantId,
          cycleId,
          status: 'finished',
          halted: result?.halted || null,
          state: result?.plan?.state || null,
          replenishment: result?.replenishment?.status || null,
          ...(decision.kind === 'initial' || decision.kind === 'heartbeat'
            ? { holdDiagnostic: decision.kind, suppressedRepeats: decision.suppressed, ...(diagnostic ? { diagnostic } : {}) } : {}),
        }));
      }
      return result;
    } catch (error) {
      logger.error?.('[max-outbound-control] tenant cycle failed', JSON.stringify({
        tenant: tenantId,
        cycleId,
        reason: error.code || error.message,
      }));
      await recordControlCycleFailure(pool, { tenantId, cycleId, error, logger });
      return null;
    } finally {
      try {
        await release();
      } catch (error) {
        logger.error?.('[max-outbound-control] control lock release failed', JSON.stringify({
          tenant: tenantId,
          cycleId,
          reason: error.code || error.message,
        }));
      }
    }
  })();
  return track(launched);
}

async function dispatchGovernedOutboundControl(options = {}) {
  const durable = require('./governedOutboundStageScheduler');
  const tenantIds = resolveTenantIds(options);
  const pool = options.pool || require('../db');
  const execute = options.execute !== false;
  const runnable = [], blocked = [];
  for (const tenantId of tenantIds) {
    (await controlExecutionAllowed(pool, tenantId, execute) ? runnable : blocked).push(tenantId);
  }
  const scoped = execute ? durable.scopedDurableControlTenantIds(tenantIds).filter(id => runnable.includes(id)) : [];
  // API `execute` is a boolean, whereas runStage's injection option is a
  // function. Never forward that boolean (or the legacy handler override) to
  // the durable runner: real execution must use its contained native worker.
  const { execute: _execute, runControl: _runControl, ...stageOptions } = options;
  if (durable.durableSchedulingEnabled() && execute) {
    const result = runnable.length ? durable.dispatchStages({ ...stageOptions, pool, tenantIds: runnable, stages: ['control'] })
      : { durable: true, status: 'blocked', requests: [] };
    return { ...result, requests: [...result.requests, ...blocked.map(tenantId =>
      ({ tenantId, stage: 'control', status: 'blocked', reason: EXECUTION_HOLD }))] };
  }
  const logger = options.logger || console;
  const runControl = options.runControl || defaultRunControl;
  const dispatchedAt = new Date().toISOString();
  const tenants = {};
  for (const tenantId of blocked) tenants[tenantId] = publicTenantStatus({
    tenantId, status: 'blocked', cycleId: null, reason: EXECUTION_HOLD, timestamp: dispatchedAt,
  });

  if (scoped.length) {
    const receipt = durable.dispatchStages({ ...stageOptions, pool, tenantIds: scoped, stages: ['control'] });
    for (const tenantId of scoped) {
      const request = receipt.requests.find(row => row.tenantId === tenantId);
      tenants[tenantId] = { ...publicTenantStatus({ tenantId,
        status: request?.status || receipt.status, cycleId: null,
        reason: receipt.reason || null, timestamp: dispatchedAt }), durable: true, stage: 'control' };
    }
  }

  await Promise.all(runnable.filter(tenantId => !scoped.includes(tenantId)).map(async (tenantId) => {
    const timestamp = new Date().toISOString();
    try {
      const admission = await admitControlCycle(pool, tenantId);
      if (!admission.admitted) {
        tenants[tenantId] = publicTenantStatus({
          tenantId,
          status: 'skipped',
          cycleId: null,
          reason: admission.reason || 'overlap',
          timestamp,
        });
        logger.log?.('[max-outbound-control] dispatched', JSON.stringify(tenants[tenantId]));
        return;
      }
      // Start the cycle now. Do not wait for Scout or the rest of the loop:
      // another tenant must be able to begin inside this same tick.
      launchControlCycle({
        pool,
        tenantId,
        cycleId: admission.cycleId,
        execute,
        logger,
        runControl,
        release: admission.release,
      });
      tenants[tenantId] = publicTenantStatus({
        tenantId,
        status: 'started',
        cycleId: admission.cycleId,
        reason: null,
        timestamp,
      });
      logger.log?.('[max-outbound-control] dispatched', JSON.stringify(tenants[tenantId]));
    } catch (error) {
      tenants[tenantId] = publicTenantStatus({
        tenantId,
        status: 'skipped',
        cycleId: null,
        reason: error.code || 'dispatch_failed',
        timestamp,
      });
      logger.error?.('[max-outbound-control] dispatch failed', JSON.stringify(tenants[tenantId]));
    }
  }));

  return {
    bounded: true,
    dispatchedAt,
    execute,
    tenants,
  };
}

async function runBoundedMaxOutboundControl(options = {}) {
  const pool = options.pool || require('../db');
  const tenantId = require('./governedOutboundContext').assertGovernedOutboundTenantRequired(options.tenantId);
  if (!await controlExecutionAllowed(pool, tenantId, options.execute !== false)) {
    return { halted: EXECUTION_HOLD, tenantId, status: 'blocked', reason: EXECUTION_HOLD };
  }
  const logger = options.logger || console;
  const runControl = options.runControl || defaultRunControl;
  const admission = await admitControlCycle(pool, tenantId);
  const timestamp = new Date().toISOString();
  if (!admission.admitted) {
    return {
      halted: 'overlap',
      ...publicTenantStatus({
        tenantId,
        status: 'skipped',
        cycleId: null,
        reason: admission.reason || 'overlap',
        timestamp,
      }),
    };
  }
  try {
    return await runControl({
      ...options,
      pool,
      tenantId,
      cycleId: admission.cycleId,
      logger,
    });
  } finally {
    await admission.release();
  }
}

module.exports = {
  GOVERNED_OUTBOUND_CONTROL_LOCK_NAMESPACE,
  dispatchGovernedOutboundControl,
  runBoundedMaxOutboundControl,
  whenControlDispatchSettled,
  resetControlDispatchForTests,
  _test: {
    admitControlCycle,
    recordControlCycleFailure,
    resolveTenantIds,
    publicTenantStatus,
  },
};
