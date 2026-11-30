'use strict';
/** MAX-P0-005 Package D structural pins (no database): authority is default-deny, verifiers get no client, pure modules stay pure, scope is bounded. */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const ROOT = path.join(__dirname, '..');
const read = (rel) => fs.readFileSync(path.join(ROOT, rel), 'utf8');
const strip = (src) => src.replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '');

test('D-S1 production authority denies by default: no source, no predicate requirement', () => {
  const a = require('../services/maxReliability/objectiveProgressionAuthority');
  assert.equal(a.resolveVerdictSource('x'), null); assert.equal(a.resolvePredicateRequirement('lead_list_ready'), null);
  assert.deepEqual(Object.keys(a.REGISTRY), []);
});

test('D-S2 ObjectiveVerification is pure: no I/O, clock, timers, environment or database access', () => {
  const src = strip(read('packages/max/objectiveOrchestration/ObjectiveVerification.js'));
  assert.ok(!/\b(require\(['"](pg|fs|child_process|http|https|net|dns)['"]\)|process\.env|Date\.now|new Date\(\)|setTimeout|setInterval|async\s|await\s|Math\.random)/.test(src));
});

test('D-S3 the store never hands a source a database client, never calls reconcile or a provider, and has no network access', () => {
  const store = strip(read('services/maxReliability/durableExecutionOwnership.js'));
  const body = store.slice(store.indexOf('async function applyVerdict'), store.indexOf('async function refreshVerifierReport'));
  assert.ok(!/db:\s*ro\b|runReadOnly\(db/.test(body), 'a source must not receive a client from runReadOnly');
  assert.ok(/read:\s*opened\.reader\.read/.test(body));
  assert.ok(!/\.reconcile\(|fetch\(|https?:\/\/|require\(['"](https?|net)['"]\)/.test(body + strip(read('services/maxReliability/objectiveVerificationReader.js'))));
});

test('D-S4 the reader catalog is closed: fixed parameterised SELECTs only, tenant-scoped, no caller SQL', () => {
  const { READS } = require('../services/maxReliability/objectiveVerificationReader');
  assert.deepEqual(Object.keys(READS).sort(), ['family_task', 'family_task_events']);
  for (const def of Object.values(READS)) { assert.ok(/^\s*SELECT\b/i.test(def.sql)); assert.ok(!/\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|LOCK|pg_advisory)\b/i.test(def.sql)); assert.ok(/tenant_id = \$1/.test(def.sql)); }
  assert.ok(Object.isFrozen(READS));
});

test('D-S5 D1 is additive only and the Package A contract (D9 requirement) is unchanged by Package D', () => {
  const mig = strip(read('migrations/2026-12-05-max-p0-005-package-d-verification.sql'));
  assert.ok(!/\b(DROP\s+(TABLE|COLUMN|INDEX)|ALTER\s+TABLE|CREATE\s+TABLE|TRUNCATE|DELETE\s+FROM)\b/i.test(mig));
  assert.ok(/guard-version: d1/.test(mig));
  assert.ok(!/PACKAGE-D|package-d/i.test(read('packages/max/objectiveOrchestration/ObjectiveContract.js')));
});

test('D-S6 no worker, provider authorization, external dispatch or Anthropic dependency is introduced', () => {
  for (const f of ['packages/max/objectiveOrchestration/ObjectiveVerification.js', 'services/maxReliability/objectiveVerificationReader.js']) {
    const s = strip(read(f)); assert.ok(!/anthropic|guardedDispatch|executeOutboundBundle|setInterval|cron/i.test(s), f);
  }
});

test('D-S7 remediation structure: every verification event write is bounded, source faults are never thrown out of the transaction, reader acquisition is bounded', () => {
  const fs = require('node:fs');
  const store = fs.readFileSync(require('node:path').join(__dirname, '../services/maxReliability/durableExecutionOwnership.js'), 'utf8');
  const reader = fs.readFileSync(require('node:path').join(__dirname, '../services/maxReliability/objectiveVerificationReader.js'), 'utf8');
  assert.ok((store.match(/compactDetail\(/g) || []).length >= 5, 'attempt, refresh and verdict events go through compactDetail');
  assert.ok(!/objective_verdict_source_timeout|objective_verdict_source_failed/.test(store), 'a source fault is recorded as an attempt, not thrown');
  assert.match(store, /objective_verification_reader_unavailable/);
  assert.match(reader, /acquireBudget/); assert.match(reader, /verification_reader_unavailable/);
  assert.match(store, /options\.verificationReaderPool \|\| pool/);
});
