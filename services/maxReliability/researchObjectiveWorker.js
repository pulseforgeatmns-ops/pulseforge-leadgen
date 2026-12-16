'use strict';

/**
 * MAX-P0-006 -- the persistent host for the Tenant 10 research objective: the existing always-on Render web service, via one env-gated
 * in-process loop (same pattern as the independent Levi weekly clock). It is NOT a second runtime: it runs the existing objective driver with
 * tenant '10', concurrency one and its advisory-lock single flight; ownership, leases, fencing, halt and verification are unchanged.
 *
 * Off unless MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED=true AND the objective flags are on (driver `enabled`). Restart-safe: every wake is derived
 * from durable state, the loop only sleeps to the persisted next wake (capped at idleMs, a single cheap read; never a tight poll).
 * Halt is NOT gated by this flag or by admission: an operator halt of an owned objective is honoured by the driver on every tick.
 */
const FLAG = 'MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED';
const IDLE_MS = 300_000;

const workerEnabled = (env = process.env) => String(env[FLAG] || '').toLowerCase() === 'true';

function startResearchObjectiveWorker({ pool, env = process.env, log = console, deps = {} } = {}) {
  if (!workerEnabled(env)) return { started: false, reason: 'worker_disabled' };
  const { createMaxObjectiveDriver } = deps.createMaxObjectiveDriver ? deps : require('./maxObjectiveDriver');
  const { researchExecutors } = require('./researchObjectiveExecutors');
  const { createResearchObjectiveRunner } = require('./researchObjectiveRunner');
  const { createAlertSink } = require('./researchObjectiveAlerts');
  const alert = createAlertSink({ env, log });
  const readerPool = deps.readerPool || new (require('pg').Pool)({ connectionString: env.DATABASE_URL, max: 2 });
  const runner = createResearchObjectiveRunner({ pool, alert, env });
  const driver = createMaxObjectiveDriver({ pool, verificationReaderPool: readerPool, executors: researchExecutors(), onAlert: alert,
    advance: { run: runner.advance, nextAt: runner.nextAt },
    options: { tenantIds: ['10'], concurrency: 1, perTenantMax: 1, maxTasksPerTick: 2, idleMs: IDLE_MS } });
  if (!driver.enabled()) return { started: false, reason: 'objective_driver_flags_off', driver };
  driver.start().then(() => log.log('[research-objective] worker stopped'))
    .catch((error) => {
      alert({ type: 'objective_driver_failed', tenantId: '10', code: error?.code });
      log.error('[research-objective] worker failed');
    });
  const stop = () => driver.stop();
  process.once('SIGTERM', stop);
  return { started: true, driver, stop };
}
module.exports = { startResearchObjectiveWorker, workerEnabled, FLAG, IDLE_MS };
