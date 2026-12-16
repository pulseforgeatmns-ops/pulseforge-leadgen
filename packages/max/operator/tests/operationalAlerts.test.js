'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createAlertSink } = require('../../../../services/maxReliability/researchObjectiveAlerts');

test('Max pages the configured internal inbox for each of the five categories with sanitized details', async () => {
  const alerts = [];
  const emails = [];
  const log = { warn() {}, error: (value) => alerts.push(JSON.parse(value)) };
  const send = createAlertSink({
    env: { MAX_OPS_ALERT_EMAIL: 'operator@example.invalid' },
    dispatch: async (...args) => { emails.push(args); return { sent: true }; },
    log,
  });
  const rootTaskId = '94904f8c-1dec-4224-967e-1f9a004c626a';
  for (const type of ['objective_driver_failed', 'objective_lease_lost', 'objective_verification_delayed',
    'research_objective_budget_exhausted', 'objective_requires_intervention']) {
    send({ type, tenantId: '10', rootTaskId, reason: 'unknown-secret', raw: { token: 'private-payload' } });
  }
  // A concurrent alert in the same category joins the existing delivery.
  send({ type: 'objective_budget_rejected', tenantId: '10', rootTaskId });
  // A normal operator hold is not a failure alert.
  send({ type: 'research_objective_awaiting_cycle_release', tenantId: '10', rootTaskId });
  await send.flush();
  assert.deepEqual(emails.map(([job]) => job.agent), [
    'max:driver_failure', 'max:lease_loss', 'max:verification_latency', 'max:budget_rejection', 'max:required_intervention',
  ]);
  for (const [job, options] of emails) {
    assert.equal(job.clientId, 10);
    assert.equal(job.runId, rootTaskId);
    assert.equal(options.email.to, 'operator@example.invalid');
    assert.doesNotMatch(JSON.stringify([job, options]), /unknown-secret|private-payload/);
  }
  assert.deepEqual(alerts, []);
});

test('Max logs an absent inbox or failed delivery without falling back to another channel', async () => {
  const alerts = [];
  const log = { warn() {}, error: (value) => alerts.push(JSON.parse(value)) };
  const input = { type: 'objective_driver_failed', tenantId: '10' };
  let attempts = 0;
  const dispatch = async () => { attempts += 1; throw Error('private-provider-response'); };
  const missing = createAlertSink({ env: {}, dispatch, log });
  await missing(input);
  const failure = createAlertSink({ env: { MAX_OPS_ALERT_EMAIL: 'ops@example.invalid' }, dispatch, log });
  await failure(input);
  assert.equal(attempts, 1);
  assert.deepEqual(alerts.map(a => a.delivery), ['ops_email_unconfigured', 'ops_email_failed']);
  assert.doesNotMatch(JSON.stringify(alerts), /private-provider-response/);
});

test('the existing observability dispatcher sends explicit ops email through its durable ledger', async (t) => {
  const previousKey = process.env.BREVO_API_KEY;
  process.env.BREVO_API_KEY = 'offline-fixture-key';
  t.after(() => {
    if (previousKey === undefined) delete process.env.BREVO_API_KEY;
    else process.env.BREVO_API_KEY = previousKey;
  });
  const db = require('../../../../db');
  const axios = require('axios');
  const { dispatchAlert } = require('../../../../utils/agentObservability');
  const recorded = [];
  let cooldown = false;
  t.mock.method(db, 'query', async (sql, values) => {
    if (/^\s*SELECT/.test(sql)) return { rows: cooldown ? [{ sent_at: new Date() }] : [] };
    assert.match(sql, /INSERT INTO agent_alert_dispatches/);
    recorded.push(values);
    return { rows: [{}] };
  });
  let sent = 0;
  t.mock.method(axios, 'post', async (url, body) => {
    assert.equal(url, 'https://api.brevo.com/v3/smtp/email');
    assert.equal(body.to[0].email, 'ops@example.invalid');
    assert.equal(body.subject, 'Max verification latency');
    sent += 1;
    return { data: { messageId: 'offline-receipt' } };
  });
  const event = { agent: 'max:verification_latency', clientId: 10, runId: 'test-operation', attempts: 1 };
  const options = { email: { to: 'ops@example.invalid', subject: 'Max verification latency', body: 'Synthetic fixture.' } };
  assert.equal((await dispatchAlert(event, options)).sent, true);
  cooldown = true;
  assert.equal((await dispatchAlert(event, options)).suppressed, true);
  assert.equal(sent, 1);
  assert.deepEqual(recorded.map(row => row[3]), ['email', 'suppressed']);
});
