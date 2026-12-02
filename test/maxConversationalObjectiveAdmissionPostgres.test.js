'use strict';

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const objectives = require('../services/operatorObjectives');
const policy = require('../services/maxReliability/objectiveAdmissionAuthorization');
const { maybeAdmitObjectiveFromChat } = require('../services/maxConversationalObjectiveAdmission');

const MIGRATIONS = [
  '2026-08-13-operator-objectives.sql',
  '2026-08-16-specialist-delegation.sql',
  '2026-08-17-specialist-result-payload.sql',
  '2026-11-25-max-p0-003-reliability-core.sql',
  '2026-11-25-max-p0-004-durable-execution-ownership.sql',
  '2026-11-27-max-p0-005-package-a-contract-roots.sql',
  '2026-11-29-max-p0-005-package-b-durable-admission.sql',
  '2026-12-02-max-p0-005-package-c-graph-progression.sql',
  '2026-12-03-max-p0-005-package-c-corrections.sql',
];

const OPERATOR_ID = 33;
const ADMISSION_CONTEXT = { geography: ['Manchester NH'], segments: ['managed_facilities'] };

let fixture;
let pool;
let savedEnv;

function req({ userId = OPERATOR_ID, body = {}, poolRef }) {
  return {
    user: { id: userId, role: 'manager' },
    body,
    app: { locals: { pool: poolRef } },
  };
}

before(async () => {
  const instance = await startDisposablePostgres('max-chat-objective-');
  pool = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 8 });
  fixture = { instance, pool };
  await pool.query(`CREATE TABLE users(id INT PRIMARY KEY, client_id INT, active BOOLEAN, role TEXT);
    INSERT INTO users VALUES(${OPERATOR_ID}, 10, true, 'manager');`);
  for (const f of MIGRATIONS) {
    await pool.query(fs.readFileSync(path.join(__dirname, '../migrations', f), 'utf8'));
  }
  savedEnv = {
    a: process.env.MAX_AUTONOMOUS_OBJECTIVES,
    d: process.env.MAX_DURABLE_TASKS,
    u: process.env.MAX_OBJECTIVE_AUTHORITY_USER_IDS,
  };
  process.env.MAX_AUTONOMOUS_OBJECTIVES = 'true';
  process.env.MAX_DURABLE_TASKS = 'true';
  process.env.MAX_OBJECTIVE_AUTHORITY_USER_IDS = String(OPERATOR_ID);
});

after(async () => {
  for (const [k, v] of [
    ['MAX_AUTONOMOUS_OBJECTIVES', savedEnv?.a],
    ['MAX_DURABLE_TASKS', savedEnv?.d],
    ['MAX_OBJECTIVE_AUTHORITY_USER_IDS', savedEnv?.u],
  ]) {
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
  if (fixture) await closePostgresFixture(fixture.pool, fixture.instance);
});

test('establishment creates objective without admission language', async () => {
  const question = 'Persist this as an active objective: our objective is to qualify ten Manchester facility buyers for shadow preparation.';
  const result = await maybeAdmitObjectiveFromChat(req({ poolRef: pool }), {
    tenantId: '10',
    question,
  });
  assert.equal(result.handled, true);
  assert.equal(result.ok, true);
  assert.equal(result.route, 'objective_established');
  assert.ok(result.objectiveId);
  const row = await objectives.getObjectiveById(result.objectiveId, { pool, tenantId: '10' });
  assert.equal(row.status, 'active');
});

test('establishment plus admission language admits durable root and plan', async () => {
  const question = 'Persist this as an active objective: our objective is to research Manchester clinics. Admit the objective plan for durable orchestration.';
  const result = await maybeAdmitObjectiveFromChat(req({
    poolRef: pool,
    body: { context: ADMISSION_CONTEXT },
  }), {
    tenantId: '10',
    question,
  });
  assert.equal(result.handled, true);
  assert.equal(result.ok, true, result.error || result.prose);
  assert.ok(result.objectiveId);
  assert.ok(result.rootTaskId);
  assert.equal(result.admission.admitted, true);
  const decision = await policy.authorizeObjectiveAdmission(pool, {
    id: String(OPERATOR_ID),
    authorizedTenantId: '10',
  }, '10');
  assert.equal(decision.authorized, true);
  const replay = await maybeAdmitObjectiveFromChat(req({
    poolRef: pool,
    body: { context: ADMISSION_CONTEXT },
  }), {
    tenantId: '10',
    question,
    objectiveId: result.objectiveId,
    rootTaskId: result.rootTaskId,
  });
  assert.equal(replay.admission.outcome, 'replay');
});

test('ID-only admission path remains tenant-isolated', async () => {
  const objective = await objectives.createOperatorObjective({
    tenantId: '10',
    scope: 'operator',
    title: 'chat-id-admit',
    objectiveText: 'Qualify buyers.',
    context: ADMISSION_CONTEXT,
  }, { pool });
  const other = await objectives.createOperatorObjective({
    tenantId: '11',
    scope: 'operator',
    title: 'other-tenant',
    objectiveText: 'Other tenant.',
  }, { pool });
  const missingRoot = await maybeAdmitObjectiveFromChat(req({ poolRef: pool }), {
    tenantId: '10',
    question: 'Admit the objective plan',
    objectiveId: other.id,
  });
  assert.equal(missingRoot.error, 'objective_context_required');
  assert.ok(objective.id);
});

test('non-allowlisted operator cannot admit via production authority', async () => {
  const denied = await policy.authorizeObjectiveAdmission(pool, {
    id: '999',
    authorizedTenantId: '10',
  }, '10');
  assert.equal(denied.authorized, false);
});