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
  // Execute Now is reached only through the existing operator recovery CLI; it is never scheduled or mounted as a route.
  assert.deepEqual(importers.sort(), ['scripts/max-reliability/researchObjective.cjs', 'services/maxReliability/researchExecuteNow.js',
    'services/maxReliability/researchObjectiveWorker.js'], 'only operator-run controls and the env-gated worker import the driver');
  const executeNowImporters = [];
  (function walk(d) { for (const e of fs.readdirSync(path.join(root, d), { withFileTypes: true })) {
    if (['node_modules', '.git', 'test', 'docs'].includes(e.name)) continue;
    const rel = path.join(d, e.name);
    if (e.isDirectory()) walk(rel); else if (/\.(c|m)?js$/.test(e.name) && rel !== path.join('services/maxReliability/researchExecuteNow.js') && /researchExecuteNow/.test(read(rel))) executeNowImporters.push(rel);
  } }('.'));
  assert.deepEqual(executeNowImporters, ['scripts/max-reliability/recover.cjs']);
  // The worker is started ONLY from server.js's listen block (default-off) and nowhere else.
  const workerRefs = []; (function walk(d) { for (const e of fs.readdirSync(path.join(root, d), { withFileTypes: true })) { if (['node_modules', '.git', 'test', 'docs'].includes(e.name)) continue; const rel = path.join(d, e.name); if (e.isDirectory()) walk(rel); else if (/\.(c|m)?js$/.test(e.name) && /startResearchObjectiveWorker/.test(read(rel))) workerRefs.push(rel); } }('.'));
  assert.deepEqual(workerRefs.sort(), ['server.js', 'services/maxReliability/researchObjectiveWorker.js'], 'only server.js starts the research-objective worker');
  for (const f of ['server.js', 'routes/cron.js', 'routes/api.js', 'railway.json', 'package.json']) assert.ok(!/researchObjective\.cjs/.test(read(f)), `${f} must not schedule or start the research-objective script`);
  for (const src of [driver, scout]) assert.ok(!/anthropic|gemini|fetch\(|https?:\/\/|axios|sendMail|guardedDispatch|routeExecutionRequest/i.test(src), 'no model, network or dispatch primitive');
  assert.match(driver, /MAX_OBJECTIVE_DRIVER/); assert.match(driver, /withWorkerAdvisoryLock/); assert.match(driver, /driver_reader_pool_required/);
});

test('E-S2 production executors are default-deny and the verdict path is the only way a step completes', () => {
  const driver = read('services/maxReliability/maxObjectiveDriver.js');
  assert.ok(!/\b(UPDATE|DELETE\s+FROM)\s+max_durable|INSERT INTO max_durable/i.test(driver), 'the driver issues no direct task/event writes: only the store API');
  assert.match(driver, /applyVerdict/); assert.match(driver, /!executorFor\(task\)\) continue/);
});

test('F-S1 governance is pure, Anthropic-free and migration-free; budget lives in root events, not a new table', () => {
  const gov = read('services/maxReliability/objectiveGovernance.js');
  assert.ok(!/require\((?!['"]\.\.\/\.\.\/packages|['"]\.\/)/.test(gov), 'governance imports only contract/plan modules');
  assert.ok(!/pool|query\(|process\.env|fetch\(|anthropic/i.test(gov), 'no I/O, environment or retired provider');
  const store = read('services/maxReliability/durableExecutionOwnership.js');
  const f = store.slice(store.indexOf('Package F: governance completion'), store.indexOf('Package E: the Max objective driver records'));
  assert.ok(f.length > 1000 && !/CREATE TABLE|ALTER TABLE|anthropic/i.test(f), 'Package F adds no DDL');
  assert.match(f, /objective_budget_reserved/); assert.match(f, /GOVERNANCE_ESCALATIONS/);
  assert.ok(!/ANTHROPIC_API_KEY/.test(read('services/maxReliability/maxObjectiveDriver.js')));
});
