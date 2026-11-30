'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const root = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(root, f), 'utf8');

test('E-S1 the driver is not wired into any entry point, route, cron or scheduler, and makes no model or provider call', () => {
  const driver = read('services/maxReliability/maxObjectiveDriver.js');
  const scout = read('services/maxReliability/scoutObjectiveExecutors.js');
  for (const f of ['server.js', 'routes/cron.js', 'routes/api.js']) assert.ok(!/maxObjectiveDriver|scoutObjectiveExecutors/.test(read(f)), `${f} must not reference the driver`);
  const importers = [];
  (function walk(d) { for (const e of fs.readdirSync(path.join(root, d), { withFileTypes: true })) {
    if (['node_modules', '.git', 'test', 'docs'].includes(e.name)) continue;
    const rel = path.join(d, e.name);
    if (e.isDirectory()) walk(rel); else if (/\.(c|m)?js$/.test(e.name) && rel !== path.join('services/maxReliability/maxObjectiveDriver.js') && /maxObjectiveDriver/.test(read(rel))) importers.push(rel);
  } }('.'));
  assert.deepEqual(importers, [], 'nothing in production code imports the driver');
  for (const src of [driver, scout]) assert.ok(!/anthropic|gemini|fetch\(|https?:\/\/|axios|sendMail|guardedDispatch|routeExecutionRequest/i.test(src), 'no model, network or dispatch primitive');
  assert.match(driver, /MAX_OBJECTIVE_DRIVER/); assert.match(driver, /withWorkerAdvisoryLock/); assert.match(driver, /driver_reader_pool_required/);
});

test('E-S2 production executors are default-deny and the verdict path is the only way a step completes', () => {
  const driver = read('services/maxReliability/maxObjectiveDriver.js');
  assert.ok(!/\b(UPDATE|DELETE\s+FROM)\s+max_durable|INSERT INTO max_durable/i.test(driver), 'the driver issues no direct task/event writes: only the store API');
  assert.match(driver, /applyVerdict/); assert.match(driver, /!executorFor\(task\)\) continue/);
});
