'use strict';

const CATEGORIES = Object.freeze({
  objective_driver_event_persist_failed: 'driver_failure',
  objective_advance_failed: 'driver_failure',
  objective_driver_failed: 'driver_failure',
  objective_lease_lost: 'lease_loss',
  objective_verification_reader_unavailable: 'verification_latency',
  objective_verification_delayed: 'verification_latency',
  objective_budget_rejected: 'budget_rejection',
  research_objective_budget_exhausted: 'budget_rejection',
  research_objective_provider_research_budget_exhausted: 'budget_rejection',
  objective_requires_intervention: 'required_intervention',
});
const safeId = value => typeof value === 'string' && /^[0-9a-f-]{36}$/.test(value) ? value : null;
const REASONS = new Set([
  'lease_expired', 'durable_task_fenced', 'lease_event_read_failed', 'next_wake_read_failed',
  'verification_deadline_exceeded', 'deadline_exceeded', 'verification_attempts_exhausted',
  'verification_no_window', 'verification_refused_exhausted', 'verifier_refresh_exhausted', 'source_timeout',
  'budget_exhausted', 'daily_budget_wait', 'monthly_budget', 'objective_cap', 'aggregate_budget',
  'research_budget_exhausted', 'research_objective_budget_exhausted', 'research_objective_cycles_exhausted',
  'external_action_unresolved', 'retry_budget_exhausted', 'retry_not_permitted', 'governance_denied', 'root_escalated',
]);

// Max uses the existing operational email dispatcher and its durable cooldown.
// Keeps the monitored destination separate from other agents' alert recipients.
function createAlertSink({
  dispatch = (...args) => require('../../utils/agentObservability').dispatchAlert(...args),
  env = process.env,
  log = console,
} = {}) {
  const pending = new Map();
  function send(alert) {
    if (!alert || !Object.hasOwn(CATEGORIES, alert.type)) return;
    const category = CATEGORIES[alert.type];
    const tenant = String(alert.tenantId ?? '');
    if (tenant && !/^[0-9]{1,9}$/.test(tenant)) return;
    const clientId = tenant ? Number(tenant) : null;
    const rootTaskId = safeId(alert.rootTaskId);
    const taskId = safeId(alert.taskId);
    const reportedReason = alert.reason ?? alert.code;
    const reason = REASONS.has(reportedReason) ? reportedReason : alert.type;
    const event = { event: 'max_operational_alert', category, clientId, rootTaskId, taskId, reason };
    log.warn?.(JSON.stringify(event));

    const to = env.MAX_OPS_ALERT_EMAIL?.trim();
    if (!to || !/^[^@\s,<>]+@[^@\s,<>]+$/.test(to)) {
      log.error?.(JSON.stringify({ ...event, delivery: 'ops_email_unconfigured' }));
      return;
    }
    const key = `${tenant}:${category}`;
    if (pending.has(key)) return;
    const delivery = Promise.resolve().then(() => dispatch({
      agent: `max:${category}`,
      clientId,
      runId: rootTaskId || taskId || 'max-objective-driver',
      attempts: 1,
      errorSample: { reason, rootTaskId, taskId },
    }, {
      email: {
        to,
        subject: `[Pulseforge Max] ${category.replaceAll('_', ' ')}`,
        body: JSON.stringify(event, null, 2),
      },
    })).then((result) => {
      if (!result?.sent && !result?.suppressed) {
        log.error?.(JSON.stringify({ ...event, delivery: 'ops_email_failed' }));
      }
    }).catch(() => {
      log.error?.(JSON.stringify({ ...event, delivery: 'ops_email_failed' }));
    }).finally(() => pending.delete(key));
    pending.set(key, delivery);
    return delivery;
  }
  send.flush = () => Promise.all(pending.values());
  return send;
}

module.exports = { createAlertSink };
