'use strict';

/**
 * MAX-P0-005 Package B2 structural pins (no database). These are inventory and
 * no-bypass checks only; behavior is proven by maxP005PackageBAdmissionPostgres.
 */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.join(__dirname, '..');
const read = (rel) => fs.readFileSync(path.join(ROOT, rel), 'utf8');
const strip = (src) => src.replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '');
function sources(dir, out = []) {
  for (const e of fs.readdirSync(path.join(ROOT, dir), { withFileTypes: true })) {
    const rel = path.join(dir, e.name);
    if (e.isDirectory()) { if (!['node_modules', '.git', 'test', 'tests', 'sites', 'public'].includes(e.name)) sources(rel, out); } else if (/\.(js|cjs)$/.test(e.name) && !/\.test\.js$/.test(e.name)) out.push(rel);
  }
  return out;
}
const PRODUCTION = ['packages', 'services', 'routes', 'lib', 'scripts', 'utils'].flatMap((d) => (fs.existsSync(path.join(ROOT, d)) ? sources(d) : []));
const ORCH = fs.readdirSync(path.join(ROOT, 'packages/max/objectiveOrchestration')).filter((f) => /\.js$/.test(f) && !/\.test\.js$/.test(f)).map((f) => `packages/max/objectiveOrchestration/${f}`);

test('B3-10 no production code under objectiveOrchestration claims, starts or schedules anything', () => {
  for (const f of ORCH) {
    const src = strip(read(f));
    assert.ok(!/\.(claim|claimTask|start|heartbeat|checkpoint|reportCompletion|verify)\s*\(/.test(src.replace(/Date\.parse|\.verify\w*/g, '')), `${f} must not drive tasks`);
    assert.ok(!/\b(setInterval|setTimeout|setImmediate|cron|schedule)\b/.test(src), `${f} must not schedule work`);
  }
});

test('B3-09 admitObjectivePlan has exactly one production caller: ObjectiveTaskAdmission', () => {
  const callers = PRODUCTION.filter((f) => /\.admitObjectivePlan\s*\(/.test(strip(read(f))));
  assert.deepEqual(callers, ['packages/max/objectiveOrchestration/ObjectiveTaskAdmission.js']);
});

test('X-02 ObjectiveTaskAdmission takes no caller-supplied authorizer and resolves the trusted policy at call time', () => {
  const src = strip(read('packages/max/objectiveOrchestration/ObjectiveTaskAdmission.js'));
  assert.ok(/require\('\.\.\/\.\.\/\.\.\/services\/maxReliability\/objectiveAdmissionAuthorization'\)\.authorizeObjectiveAdmission\(/.test(src));
  assert.ok(!/opts\.(authorize|authorizer|policy|authorization)\b/.test(src) && !/input\.(authorize|authorizer|authorization|policy)\b/.test(src));
  const prod = strip(read('services/maxReliability/objectiveAdmissionAuthorization.js'));
  assert.ok(/authorized:\s*false/.test(prod) && !/authorized:\s*true/.test(prod), 'the production decision stays default-deny');
});

test('X-03 no model, provider or network client is reachable from the admission module', () => {
  const src = strip(read('packages/max/objectiveOrchestration/ObjectiveTaskAdmission.js'));
  assert.ok(!/require\(['"](https?|node-fetch|axios|undici|@anthropic-ai\/sdk|openai|@google\/genai|@google\/generative-ai)['"]\)/.test(src));
  assert.ok(!/\b(fetch|XMLHttpRequest)\s*\(/.test(src));
  assert.ok(!/anthropic|claude/i.test(src.replace(/\/\/.*$/gm, '')), 'retired provider names never appear in structured code');
});

test('B3-13 production delegation-execution call sites are pinned and none is objective-bound', () => {
  const callers = PRODUCTION.filter((f) => /\b(executeDelegation|delegateAndExecute)\s*\(/.test(strip(read(f)))).sort();
  assert.deepEqual(callers, [
    'packages/max/scoutAcquisition/index.js', // legacy_untasked
    'packages/max/specialistDelegation/index.js', // definition + guard
    'packages/max/workspace/SpecialistDelegationContext.js', // legacy_untasked
    'routes/paigeSocial.js', // legacy_untasked
  ], 'a new executeDelegation caller must be classified here (legacy_untasked or objective_bound with a task fence)');
  const guard = strip(read('packages/max/specialistDelegation/index.js'));
  assert.ok(/await assertObjectiveStepFence\(delegation, tenantId, opts\);/.test(guard), 'the guard runs before any status handling or adapter');
  assert.ok(guard.indexOf('await assertObjectiveStepFence(') < guard.indexOf('resolveAdapter(capability)', guard.indexOf('async function executeDelegation')), 'the guard precedes adapter resolution');
});

test('9.1 the dispatch fence names objective scope; the migration carries its database twin', () => {
  const ledger = strip(read('services/maxReliability/externalActionLedger.js'));
  assert.ok(/execution_scope\?\.kind === 'objective_orchestration'/.test(ledger));
  assert.ok(/max_objective_verifier/.test(ledger));
  const mig = read('migrations/2026-11-29-max-p0-005-package-b-durable-admission.sql');
  assert.ok(/max_p005_objective_dispatch_guard/.test(mig) && /max_p005_objective_child_guard/.test(mig) && /max_p005_delegation_marker_guard/.test(mig));
  assert.ok(/execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration'/.test(mig), 'the child guard keys on the scope kind children really carry');
});

test('B2-10 the migration is operator-applied only: no production code executes it at startup', () => {
  for (const f of PRODUCTION) assert.ok(!/package-b-durable-admission/.test(read(f)), `${f} must not load the Package B migration`);
});
