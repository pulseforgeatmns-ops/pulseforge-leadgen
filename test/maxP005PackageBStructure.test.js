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
  // MAX-P0-006: still default-deny. The ONLY grant is an explicit operator allowlist on top of an active Tenant 10 admin/manager (behaviour pinned in maxP006ResearchObjective P6-2).
  assert.ok(/authorized:\s*false/.test(prod) && (prod.match(/authorized:\s*true/g) || []).length === 1, 'exactly one grant path');
  assert.ok(prod.indexOf('!allowed || !allowed.has(') !== -1 && prod.indexOf('authorized: true') > prod.indexOf('!allowed || !allowed.has('), 'the grant comes only after the allowlist check');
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

/* ------------------------------------------------------------------ PR-B2-R1 pins */

test('R1 only the durable store consumes the objective-admission delegation capability', () => {
  const users = PRODUCTION.filter((f) => /\bOBJECTIVE_ADMISSION\b/.test(strip(read(f)))).sort();
  assert.deepEqual(users, ['packages/max/specialistDelegation/index.js', 'services/maxReliability/durableExecutionOwnership.js']);
});

test('R1 the adapter exposes no injectable seam and passes no authorization to the store', () => {
  const src = strip(read('packages/max/objectiveOrchestration/ObjectiveTaskAdmission.js'));
  for (const seam of ['opts.taskStore', 'opts.objectiveService', 'opts.evidenceReaders', 'opts.readers', 'readOnlyPool', 'createReaders']) assert.ok(!src.includes(seam), `${seam} must not exist`);
  const call = src.slice(src.indexOf('store.admitObjectivePlan('), src.indexOf('store.admitObjectivePlan(') + 160);
  assert.ok(!/authoriz/i.test(call), 'the store call carries no authorization decision');
  assert.ok(/module\.exports = \{ ObjectiveAdmissionError, admitObjectiveTasks, previewObjectivePlan \}/.test(src));
});

test('R1 acceptOn is internal and both store entry points enforce the flags and the invariant before any write', () => {
  const src = strip(read('services/maxReliability/durableExecutionOwnership.js'));
  const retAt = src.lastIndexOf('return { accept, claim'); const ret = src.slice(retAt, src.indexOf(' };', retAt)); // the whole frozen public object, however long it grows
  assert.ok(ret.includes('admitObjectivePlan') && !/\bacceptOn\b/.test(ret), 'acceptOn is not exported through the public store object');
  for (const fn of ['recordObjectiveIntervention', 'admitObjectivePlan']) {
    const body = src.slice(src.indexOf(`async function ${fn}(`));
    const head = body.slice(0, body.indexOf('return await tx(') > 0 ? body.indexOf('return await tx(') : 1500);
    assert.ok(/rejectUnknownKeys\(/.test(head) && /requireFlags\(\)/.test(head), `${fn}: caller-asserted keys are rejected and both flags are read first`);
  }
  assert.equal((src.match(/await assertObjectivePlanInvariant\(db\)/g) || []).length, 2, 'both write paths verify the schema invariant inside their transaction');
  assert.ok(/require\('\.\/objectiveAdmissionAuthorization'\)\.authorizeObjectiveAdmission\(db,/.test(src), 'the trusted policy is resolved at call time inside the store');
});

test('R1 the two schema-invariant implementations name the same indexes and triggers, and the guard version agrees', () => {
  const store = read('services/maxReliability/durableExecutionOwnership.js');
  const report = read('scripts/max-reliability/schemaReport.cjs');
  const mig = read('migrations/2026-11-29-max-p0-005-package-b-durable-admission.sql');
  for (const name of ['max_durable_execution_task_events_one_objective_plan', 'max_durable_execution_task_events_plan_identity', 'max_durable_execution_task_events_intervention_identity',
    'max_durable_execution_tasks_objective_step_delegation', 'max_p005_objective_child_guard', 'max_p005_objective_dispatch_guard', 'max_p005_delegation_marker_guard']) {
    assert.ok(store.includes(name), `store inspection names ${name}`);
    assert.ok(report.includes(name), `schema report names ${name}`);
    assert.ok(mig.includes(name), `migration creates ${name}`);
  }
  const version = /PLAN_INVARIANT_VERSION = '([a-z0-9]+)'/.exec(store)[1];
  assert.equal((mig.match(new RegExp(`-- guard-version: ${version}\\b`, 'g')) || []).length, 3, 'every guard body carries the version the inspection requires');
  // Per-trigger versions: the B2 child guard is at r2 (Package C), the dispatch and marker guards stay at the plan version.
  assert.ok(report.includes('guard-version: ${version}') && report.includes(`'max_p005_objective_dispatch_guard', 'max_external_action_claims', 23, '${version}'`)
    && report.includes(`'max_p005_delegation_marker_guard', 'specialist_delegations', 23, '${version}'`), 'the report requires the same guard version');
  assert.ok(report.includes("'max_p005_objective_child_guard', 'max_durable_execution_tasks', 7, 'r3'") && /version: 'r3'/.test(store), 'child guard pinned at r3 in both implementations');
});

test('R1 the dedicated PG18 workflow pins and verifies the running server version, using the shared provisioning action', () => {
  const wf = read('.github/workflows/max-p005-postgres18.yml');
  assert.ok(/MAX_P005_EXPECT_PG_MAJOR:\s*'18'/.test(wf) && /MAX_P005_REQUIRE_EXPECTED_PG:\s*'1'/.test(wf));
  assert.ok(wf.includes('uses: ./.github/actions/setup-postgres-environment'));
  assert.ok(/npm run test:max:reliability-core/.test(wf));
  const helper = read('test/helpers/disposablePostgres.js');
  assert.ok(/current_setting\('server_version_num'\)/.test(helper) && /MAX_P005_REQUIRE_EXPECTED_PG/.test(helper) && /GITHUB_STEP_SUMMARY/.test(helper));
  // R2/NEW-01: the version is read from the running server in a CHILD process, never through this process's guarded net module.
  assert.ok(/readVersionInChild/.test(helper) && !/new Client\(\{ connectionString \}\)/.test(helper));
  assert.ok(/reportPostgresVersion\.cjs/.test(wf) && /disposablePostgresNetworkGuard\.test\.js/.test(wf), 'the PG18 job prints readable version evidence and runs the guarded-lane regression');
  const pkg = JSON.parse(read('package.json'));
  for (const f of ['maxP005PackageBR1EvidencePostgres', 'maxP005PackageBR1AdmissionPostgres', 'maxP005PackageBR1SchemaPostgres', 'maxP005PackageBR1ConcurrencyPostgres', 'maxP005PackageBR2ScoutExecutionPostgres', 'disposablePostgresNetworkGuard']) {
    assert.ok(pkg.scripts['test:max:reliability-core'].includes(`${f}.test.js`), `${f} runs in the reliability lane`);
  }
});

test('R1 the evidence reader and the read-only runner are the only evidence path, and nothing in production calls them outside admission', () => {
  const callers = PRODUCTION.filter((f) => /createObjectiveEvidenceReaders|objectiveReadOnly|assembleAuthoritativeContext/.test(strip(read(f)))).sort();
  assert.deepEqual(callers, ['services/maxReliability/durableExecutionOwnership.js', 'services/maxReliability/objectiveAdmissionContext.js',
    'services/maxReliability/objectiveEvidenceReader.js', 'packages/max/objectiveOrchestration/ObjectiveTaskAdmission.js'].sort());
  const src = strip(read('services/maxReliability/objectiveEvidenceReader.js'));
  assert.ok(!/\b(INSERT|UPDATE|DELETE|TRUNCATE)\b/i.test(src.replace(/Date|UPDATE-free/g, '')), 'the reader contains no write statement');
});

test('R2 M03 is an equivalent mutant: every public authorization entry point performs the identical actor-tenant check before the internal trustedAuthorization', () => {
  const src = strip(read('services/maxReliability/durableExecutionOwnership.js'));
  const exported = src.slice(src.lastIndexOf('module.exports'));
  assert.ok(!/trustedAuthorization/.test(exported), 'trustedAuthorization is internal (not exported)');
  const calls = [...src.matchAll(/await trustedAuthorization\(/g)].map((m) => m.index);
  assert.equal(calls.length, 3, 'exactly the three public entry points call it: recordObjectiveIntervention, admitObjectivePlan and (Package F) controlObjective');
  const precheck = /String\((?:input\.)?actor\.authorizedTenantId\) !== tenantId/;
  for (const at of calls) {
    const before = src.slice(Math.max(0, at - 1600), at);
    assert.ok(precheck.test(before), 'the caller compares the actor tenant to the tenantId before calling trustedAuthorization');
  }
});
