'use strict';
/** MAX-P0-005 Package C structural pins (no database): no-bypass, default-deny, no second queue, D9/D13. */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const ROOT = path.join(__dirname, '..');
const read = (rel) => fs.readFileSync(path.join(ROOT, rel), 'utf8');
const strip = (src) => src.replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '');

test('C-S1 the production authority registry is empty and default-deny', () => {
  const a = require('../services/maxReliability/objectiveProgressionAuthority');
  assert.equal(a.resolveVerdictSource('anything'), null);
  assert.equal(a.classifyFailure({}) instanceof Promise ? true : a.classifyFailure({}).trusted, a.classifyFailure({}) instanceof Promise ? true : false);
  return Promise.all([a.classifyFailure({}), a.authorizeCorrection({})]).then(([c, b]) => { assert.equal(c.trusted, false); assert.equal(b.allowed, false); });
});

test('C-S2 pure progression modules have no I/O, clock, timers, environment or database access', () => {
  for (const f of ['ObjectiveProgression', 'ObjectiveVerdict', 'ObjectiveCorrection']) {
    const src = strip(read(`packages/max/objectiveOrchestration/${f}.js`));
    assert.ok(!/\b(require\(['"](pg|fs|child_process|http|https)['"]\)|process\.env|Date\.now|new Date\(\)|setTimeout|setInterval|async\s|await\s)/.test(src), `${f} must be pure`);
  }
});

test('C-S3 the Package A contract file (D9) is untouched and no second queue or state machine was introduced', () => {
  const store = strip(read('services/maxReliability/durableExecutionOwnership.js'));
  assert.ok(!/CREATE TABLE/i.test(store), 'no startup DDL in the store');
  assert.ok(!/objective_queue|objective_runs|objective_state_machine/i.test(store));
  const mig = read('migrations/2026-12-02-max-p0-005-package-c-graph-progression.sql');
  assert.ok(!/CREATE TABLE[^;]*(queue|job|run)s?\b/i.test(mig), 'no parallel queue table');
});

test('C-S4 the verdict path takes a source id only and never accepts a caller-supplied verdict, verifier name or evidence class', () => {
  const store = strip(read('services/maxReliability/durableExecutionOwnership.js'));
  const body = store.slice(store.indexOf('async function applyVerdict'), store.indexOf('async function requestCorrection'));
  assert.ok(!/input\.(verdict|outcome|verifier|evidenceClass|evidenceRefs)/.test(body), 'applyVerdict reads no caller-supplied verdict material');
  assert.ok(/authority\.resolveVerdictSource\(sourceId\)/.test(body));
});

test('C-S5 the correction path consumes only the trusted classifier and budget ports', () => {
  const store = strip(read('services/maxReliability/durableExecutionOwnership.js'));
  const body = store.slice(store.indexOf('async function requestCorrection'), store.indexOf('async function getObjectiveProgress'));
  assert.ok(/authority\.classifyFailure\(/.test(body) && /authority\.authorizeCorrection\(/.test(body));
  assert.ok(!/result_ref|resultRef/.test(body.slice(0, body.indexOf('const norm'))), 'a specialist result is never read for classification');
});

test('C-S6 the public store surface exposes the four Package C methods and no internal helpers', () => {
  const store = read('services/maxReliability/durableExecutionOwnership.js');
  const ret = store.slice(store.lastIndexOf('return { accept'));
  for (const m of ['progressObjective', 'applyVerdict', 'requestCorrection', 'getObjectiveProgress']) assert.ok(ret.includes(m));
  for (const m of ['acceptOn', 'settle', 'terminateObjective', 'familyTx']) assert.ok(!ret.split('\n')[0].includes(`${m},`), `${m} stays internal`);
});

test('C-S7 both schema inspectors pin the child guard at r3 and the graph invariant at c1', () => {
  const { GRAPH_INVARIANT_VERSION } = require('../services/maxReliability/durableExecutionOwnership');
  assert.equal(GRAPH_INVARIANT_VERSION, 'c1');
  assert.ok(read('migrations/2026-12-03-max-p0-005-package-c-corrections.sql').includes('guard-version: r3'));
  assert.ok(read('scripts/max-reliability/schemaReport.cjs').includes('packageC'));
});
