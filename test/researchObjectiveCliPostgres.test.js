'use strict';
// MAX-P0-006: the REAL scripts/max-reliability/researchObjective.cjs run as a child process against disposable PostgreSQL with the real
// migrations, a REAL installed research-only grant + approved research mission (full fixture), and the real operator authorization.
const deny = require('./helpers/denyExternalProviders.cjs');
const test = require('node:test'), assert = require('node:assert/strict');
const fs = require('node:fs'), path = require('node:path');
const { spawn } = require('node:child_process');
const { startResearchOnlyHarness, ENV, REVISION } = require('./helpers/scoutResearchOnlyFixture');
const { hash } = require('../services/scoutBoundedAcquisitionBudget');

const CLI = path.join(__dirname, '../scripts/max-reliability/researchObjective.cjs');
const MIG = ['2026-08-13-operator-objectives.sql', '2026-08-16-specialist-delegation.sql', '2026-08-17-specialist-result-payload.sql',
  '2026-11-25-max-p0-003-reliability-core.sql', '2026-11-25-max-p0-004-durable-execution-ownership.sql', '2026-11-27-max-p0-005-package-a-contract-roots.sql',
  '2026-11-29-max-p0-005-package-b-durable-admission.sql', '2026-12-02-max-p0-005-package-c-graph-progression.sql',
  '2026-12-03-max-p0-005-package-c-corrections.sql', '2026-12-05-max-p0-005-package-d-verification.sql'];
const OPERATOR = '33';
const iso = ms => new Date(Math.floor((Date.now() + ms) / 1000) * 1000).toISOString();

async function world(t, { legacyGrant = false } = {}) {
  const h = await startResearchOnlyHarness(); t.after(() => h.close());
  const { pool } = h;
  for (const f of MIG) await pool.query(fs.readFileSync(path.join(__dirname, '../migrations', f), 'utf8'));
  // Production roles: grant approval = GLOBAL admin user 3 (no tenant client); objective authority = tenant-scoped MANAGER user 33.
  await pool.query("INSERT INTO users(id,client_id,role,active) VALUES(3,NULL,'admin',true)");
  await pool.query("INSERT INTO users(id,client_id,role,active) VALUES($1,10,'manager',true)", [OPERATOR]);
  await pool.query('INSERT INTO "session"(sid,sess,expire) VALUES($1,$2,$3)', ['synthetic-research-admin-session-3',
    { authenticated: true, active_client_id: 10, user: { id: '3', role: 'admin', client_id: null, active: true, email_verified: true, password_change_required: false } }, '2099-01-01']);
  h.actor = { id: '3', role: 'admin', sessionId: 'synthetic-research-admin-session-3' };
  const grants = require('../services/scoutResearchOnlyGrant'), missions = require('../services/scoutResearchMission');
  const preview = await missions.previewResearchMission(pool, { approvalRef: 'cli-research-mission-1' }, h.actor);
  assert.deepEqual(preview.blockers, []);
  const mission = await missions.installResearchMission(pool, { approvalRef: 'cli-research-mission-1', mission: preview.mission, missionHash: preview.missionHash }, h.actor);
  const gp = await grants.previewResearchOnlyGrant(pool, { approvalRef: 'cli-research-only-1', expiresAt: iso(86400000),
    statement: 'Synthetic operator approval for research-only Scout discovery.', researchMissionId: mission.missionId }, h.actor);
  assert.deepEqual(gp.blockers, []);
  const manifest = legacyGrant ? { ...gp.manifest, expectedRevision: REVISION } : gp.manifest;
  if (legacyGrant) delete manifest.authorizationPolicyVersion;
  const grant = await grants.installResearchOnlyGrant(pool, { manifest, manifestHash: hash(manifest) }, h.actor);
  assert.equal(grant.installed, true);
  const env = { ...process.env, ...ENV, DATABASE_URL: h.postgres.connectionString, PF_CLI_OWN_POOL: '1',
    MAX_AUTONOMOUS_OBJECTIVES: 'true', MAX_DURABLE_TASKS: 'true', MAX_OBJECTIVE_VERIFIERS: 'true', MAX_OBJECTIVE_DRIVER: 'true',
    MAX_OBJECTIVE_AUTHORITY_USER_IDS: OPERATOR };
  delete env.MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED;
  const run = (args, over = {}) => new Promise((resolve) => {
    const child = spawn(process.execPath, [CLI, ...args], { env: { ...env, ...over }, stdio: ['ignore', 'pipe', 'pipe'] });
    let out = '', err = ''; child.stdout.on('data', d => out += d); child.stderr.on('data', d => err += d);
    child.on('close', code => { let json = null; try { json = JSON.parse(out.slice(out.search(/^\{$/m))); } catch (_) {} if (process.env.CLI_DEBUG) console.error('CLIOUT', code, JSON.stringify(out.slice(0, 1500)), JSON.stringify(err.slice(0, 800))); resolve({ code, out, err, json }); });
  });
  const create = (over) => run(['--create', '--confirm-tenant', '10', '--operator', OPERATOR], over);
  const n = async (sql, v = []) => (await pool.query(sql, v)).rows[0].n;
  const state = async () => ({
    objectives: await n('SELECT count(*)::int n FROM operator_objectives'), tasks: await n('SELECT count(*)::int n FROM max_durable_execution_tasks'),
    events: await n('SELECT count(*)::int n FROM max_durable_execution_task_events'), deps: await n('SELECT count(*)::int n FROM max_durable_execution_task_dependencies'),
    delegations: await n('SELECT count(*)::int n FROM specialist_delegations'), results: await n('SELECT count(*)::int n FROM specialist_results'),
    claims: await n('SELECT count(*)::int n FROM max_external_action_claims'), audit: await n('SELECT count(*)::int n FROM max_reliability_audit'),
    usage: await n('SELECT count(*)::int n FROM api_usage_events'), cycles: await n('SELECT count(*)::int n FROM scout_research_only_cycles'),
    candidates: await n('SELECT count(*)::int n FROM scout_research_candidates'), googleSpend: await n('SELECT count(*)::int n FROM scout_research_google_spend') });
  const seeded = await state();
  const delta = async () => { const s = await state(); return Object.fromEntries(Object.keys(s).map(k => [k, s[k] - seeded[k]])); };
  return { h, pool, grant, mission, run, create, state: delta, n, env, seeded };
}
const ZERO = { objectives: 0, tasks: 0, events: 0, deps: 0, delegations: 0, results: 0, claims: 0, audit: 0, usage: 0, cycles: 0, candidates: 0, googleSpend: 0 };

test('Execute Now uses the admitted Max root, one released cycle and durable replay without a second claim', { timeout: 300000 }, async t => {
  const w = await world(t);
  const admitted = await w.create(); assert.equal(admitted.code, 0, admitted.out + admitted.err);
  const { objectiveId, rootTaskId } = admitted.json;
  const { Pool } = require('pg');
  const reader = new Pool({ connectionString: w.h.postgres.connectionString, max: 2 });
  t.after(() => reader.end());
  const { executeResearchNow } = require('../services/maxReliability/researchExecuteNow');
  const grantModule = require('../services/scoutResearchOnlyGrant');
  const manifest = (await w.pool.query('SELECT manifest FROM scout_research_only_grants WHERE revoked_at IS NULL')).rows[0].manifest;
  let dispatches = 0;
  const runCycle = async cycleId => {
    dispatches++;
    const claim = await grantModule.claimResearchCycle(w.pool, { cycleId,
      program: { id: manifest.programId, tenant_id: '10' }, source: { id: manifest.missionId }, env: w.env });
    assert.ok(claim);
    await grantModule.finishResearchCycle(w.pool, claim, { completed: true, result: { status: 'completed', retainedCandidates: 0 } });
    return { researchOnly: { cycleNumber: claim.cycleNumber, retainedCandidates: 0 } };
  };
  const keys = ['MAX_AUTONOMOUS_OBJECTIVES', 'MAX_DURABLE_TASKS', 'MAX_OBJECTIVE_VERIFIERS', 'MAX_OBJECTIVE_DRIVER', 'MAX_OBJECTIVE_AUTHORITY_USER_IDS'];
  const old = Object.fromEntries(keys.map(k => [k, process.env[k]]));
  for (const k of keys) process.env[k] = w.env[k];
  t.after(() => { for (const k of keys) old[k] === undefined ? delete process.env[k] : process.env[k] = old[k]; });
  const request = (cycle, key = `execute-cycle-${cycle}`, extra = {}) => executeResearchNow({ pool: w.pool, verificationReaderPool: reader,
    tenantId: '10', rootTaskId, objectiveId, operatorId: OPERATOR, expectedCycleNumber: cycle, controlKey: key,
    confirmation: `Execute one released research cycle for objective ${objectiveId}; Google Places charges may apply within the existing grant limits.`,
    env: w.env, runCycle, ...extra });
  assert.equal((await request(1, 'wrong-tenant', { tenantId: '11' })).reason, 'objective_identity_invalid');
  assert.equal((await request(1, 'bad-operator', { operatorId: '999' })).reason, 'operator_unauthorized');
  const control = require('../services/maxReliability/durableExecutionOwnership').createDurableExecutionOwnership(w.pool);
  await control.controlObjective({ tenantId: '10', rootTaskId, action: 'halt', controlKey: 'execute-now-halt', actor: { id: OPERATOR, authorizedTenantId: '10' } });
  assert.equal((await request(1)).reason, 'objective_halted');
  await control.controlObjective({ tenantId: '10', rootTaskId, action: 'resume', controlKey: 'execute-now-resume', actor: { id: OPERATOR, authorizedTenantId: '10' } });
  const pair = await Promise.all([request(1), request(1)]);
  const first = pair.find(x => x.status === 'completed'); assert.ok(first, JSON.stringify(pair));
  assert.ok(pair.some(x => ['already_running','completed'].includes(x.status)), JSON.stringify(pair));
  assert.equal(dispatches, 1);
  const replay = await request(1); assert.equal(replay.status, 'completed');
  assert.equal(dispatches, 1, 'an identical request does not dispatch again');
  assert.equal((await request(2)).reason, 'awaiting_cycle_release');
  const audit = (await w.pool.query(`SELECT event,detail FROM max_durable_execution_task_events WHERE task_id=$1
    AND (event='objective_execute_now_requested' OR detail->>'decision'='execute_now_outcome') ORDER BY id`, [rootTaskId])).rows;
  assert.equal(audit.length, 2); assert.equal(audit[0].detail.operatorId, OPERATOR);
  assert.equal(audit[0].detail.cycleNumber, 1);
  assert.ok(audit.some(e => e.detail.status === 'completed'));
  await w.pool.query("UPDATE scout_research_only_grants SET revoked_at=clock_timestamp(),revoke_approval_ref='fixture-revoked',revoked_by='3' WHERE revoked_at IS NULL");
  assert.equal((await request(2)).reason, 'research_only_no_open_grant');
});

test('corrected CLI: preflight, successful admission, exact persisted graph, zero execution/spend, idempotent duplicate', { timeout: 300000 }, async t => {
  const w = await world(t);
  assert.deepEqual(await w.state(), ZERO);
  assert.equal(w.seeded.tasks, 0);
  const plan = await w.run(['--plan', '--operator', OPERATOR]);
  assert.equal(plan.code, 0, plan.out + plan.err);
  assert.ok(plan.json.checks.find(c => c.name === 'research_objective_context_resolved' && c.ok));
  assert.ok(plan.json.checks.find(c => c.name === 'grant_and_research_mission_bindings_current' && c.ok));
  assert.deepEqual(await w.state(), ZERO, '--plan writes nothing');

  const first = await w.create();
  assert.equal(first.code, 0, first.out + first.err);
  assert.equal(first.json.created, true); assert.equal(first.json.status, 'created_and_admitted'); assert.equal(first.json.admitted, true); assert.equal(first.json.replay, false); assert.equal(first.json.outcome, 'admitted');
  const { objectiveId, rootTaskId } = first.json;

  // Objective: deterministic id; context equals the grant-bound stored mission's canonical values; no manual labels.
  const stored = (await w.pool.query('SELECT payload FROM scout_research_missions WHERE id=$1', [w.mission.missionId])).rows[0].payload.structuredMission;
  const obj = (await w.pool.query('SELECT * FROM operator_objectives WHERE id=$1', [objectiveId])).rows;
  assert.equal(obj.length, 1); assert.equal(w.seeded.objectives, 1, 'the migration seeds one unrelated objective; the CLI adds exactly one more'); assert.equal(obj[0].id, objectiveId); assert.equal(obj[0].tenant_id, '10');
  assert.deepEqual(obj[0].context, { geography: [...stored.geography.cities].sort(), segments: [...stored.market.eligibleSubsegments].sort() });
  const { deterministicObjectiveId } = require('../services/maxReliability/researchObjectiveContext');
  const row = (await w.pool.query('SELECT manifest FROM scout_research_only_grants')).rows[0];
  assert.equal(objectiveId, deterministicObjectiveId({ grantId: await grantId(w.pool), researchMissionId: w.mission.missionId, researchMissionHash: row.manifest.researchMissionHash }));

  // Tasks: 1 root + 2 children, exact states, 2 edges, 5 events, 2 delegations.
  const t3 = (await w.pool.query('SELECT id, tenant_id, state, specialist, execution_scope FROM max_durable_execution_tasks ORDER BY created_at, id')).rows;
  assert.equal(t3.length, 4); assert.ok(t3.every(r => r.tenant_id === '10'));
  const root = t3.find(r => r.execution_scope.role === 'root'); assert.equal(root.id, rootTaskId); assert.equal(root.state, 'queued');
  const kids = t3.filter(r => r.id !== rootTaskId);
  assert.equal(kids.length, 3); assert.equal(kids.filter(k => k.state === 'queued').length, 1); assert.equal(kids.filter(k => k.state === 'blocked_dependency').length, 2);
  const s = await w.state();
  assert.deepEqual({ ...s }, { ...ZERO, objectives: 1, tasks: 4, events: 5, deps: 2, delegations: 2 }, 'only the planned rows; zero claims/audit/usage/cycles/candidates/spend');
  const plan_ev = (await w.pool.query("SELECT detail FROM max_durable_execution_task_events WHERE event='objective_plan_admitted'")).rows;
  assert.equal(plan_ev.length, 1); assert.equal(plan_ev[0].detail.actor.id, OPERATOR); assert.equal(plan_ev[0].detail.authorization.verified, true);
  assert.equal(plan_ev[0].detail.children.length, 3);

  // Duplicate invocation: exact replay, no new rows, success exit but created:false.
  const second = await w.create();
  assert.equal(second.code, 0, second.out + second.err);
  assert.equal(second.json.created, false); assert.equal(second.json.status, 'replayed_existing_admitted_objective'); assert.equal(second.json.replay, true); assert.equal(second.json.admitted, true);
  assert.equal(second.json.objectiveId, objectiveId); assert.equal(second.json.rootTaskId, rootTaskId);
  assert.deepEqual(await w.state(), s, 'duplicate invocation writes nothing');
  const third = await w.create();
  assert.equal(third.code, 0); assert.deepEqual(await w.state(), s);
});

async function grantId(pool) { return (await pool.query('SELECT grant_id FROM scout_research_only_grants')).rows[0].grant_id; }

test('corrected CLI: fails closed with ZERO persisted records on missing/tampered/mismatched grant or mission context', { timeout: 300000 }, async t => {
  const w = await world(t);
  // (a) tampered stored mission payload (hash no longer matches) -> mission integrity.
  const tamper = async (subs) => { const c = await w.pool.connect(); try { await c.query("SET session_replication_role = replica");
    await c.query("UPDATE scout_research_missions SET payload=jsonb_set(payload,'{structuredMission,market,eligibleSubsegments}',$2::jsonb) WHERE id=$1", [w.mission.missionId, JSON.stringify(subs)]); } finally { await c.query('RESET session_replication_role'); c.release(); } };
  await tamper(['realtor']);
  let r = await w.create();
  assert.equal(r.code, 3, r.out + r.err); assert.equal(r.json.created, false);
  assert.equal(r.json.checks.find(c => c.name === 'research_objective_context_resolved').ok, false);
  assert.deepEqual(await w.state(), ZERO);
  // (b) no open grant.
  const g = require('../services/scoutResearchOnlyGrant');
  await tamper(['managed_facilities', 'restaurant_foh']);
  const base = await w.run(['--plan', '--operator', OPERATOR]);
  assert.equal(base.code, 0, 'restoring the exact stored values restores the integrity check: ' + base.out);
  await g.revokeResearchOnlyGrant(w.pool, { grantId: await grantId(w.pool), approvalReference: 'cli-test-revoke' }, { kind: 'operator_cli' });
  r = await w.create();
  assert.equal(r.code, 3); assert.equal(r.json.created, false); assert.deepEqual(await w.state(), ZERO);
});

test('corrected CLI: revision pinning is NOT weakened — a different deployed revision fails preflight; nothing persists', { timeout: 300000 }, async t => {
  const w = await world(t, { legacyGrant: true });
  const r = await w.create({ RAILWAY_GIT_COMMIT_SHA: 'c'.repeat(40) });
  assert.equal(r.code, 3, r.out + r.err); assert.equal(r.json.created, false);
  const b = r.json.checks.find(c => c.name === 'grant_and_research_mission_bindings_current');
  assert.equal(b.ok, false); assert.equal(b.detail, 'research_only_revision_mismatch');
  assert.deepEqual(await w.state(), ZERO);
  const ok = await w.create({ RAILWAY_GIT_COMMIT_SHA: REVISION });
  assert.equal(ok.code, 0, ok.out + ok.err);
});

test('corrected CLI: admission refusal is a FAILURE (exit 4, created:false), reports what persisted, and a retry resumes without duplicating', { timeout: 300000 }, async t => {
  const w = await world(t);
  // Pre-create the objective exactly as the CLI would, then make admission refuse (paused objective -> no admissible context).
  const objectives = require('../services/operatorObjectives');
  const { resolveResearchObjectiveContext } = require('../services/maxReliability/researchObjectiveContext');
  const resolved = await resolveResearchObjectiveContext(w.pool, { env: w.env });
  await objectives.createOperatorObjective({ id: resolved.objectiveId, tenantId: '10', scope: 'operator',
    title: 'Anchor research: 10 net-new qualified facility prospects',
    objectiveText: 'Discover and independently verify 10 net-new, unique, in-area research-qualified prospects. Research only; no outreach.', context: resolved.context }, { pool: w.pool });
  await w.pool.query("UPDATE operator_objectives SET status='paused' WHERE id=$1", [resolved.objectiveId]);
  const r = await w.create();
  assert.equal(r.code, 4, r.out + r.err);
  assert.equal(r.json.created, false); assert.equal(r.json.admitted, false); assert.equal(r.json.reason, 'context_objective_not_active'); assert.equal(r.json.resumable, true);
  assert.deepEqual({ ...r.json.persisted, objectiveId: undefined, rootTaskId: undefined }, { objective: true, rootTask: true, plan: false, objectiveId: undefined, rootTaskId: undefined });
  const after = await w.state();
  assert.equal(after.objectives, 1); assert.equal(after.tasks, 1); assert.equal(after.deps, 0); assert.equal(after.delegations, 0);
  assert.equal(after.claims + after.usage + after.cycles + after.candidates + after.googleSpend, 0);
  assert.equal(await w.n("SELECT count(*)::int n FROM max_durable_execution_task_events WHERE event='objective_plan_admitted'"), 0);
  // Retry after the cause is fixed resumes the SAME objective and root.
  await w.pool.query("UPDATE operator_objectives SET status='active' WHERE id=$1", [resolved.objectiveId]);
  const retry = await w.create();
  assert.equal(retry.code, 0, retry.out + retry.err);
  assert.equal(retry.json.objectiveId, resolved.objectiveId); assert.equal(retry.json.resumedExistingRoot, true); assert.equal(retry.json.created, true);
  const end = await w.state();
  assert.equal(end.objectives, 1); assert.equal(end.tasks, 4); assert.equal(end.deps, 2); assert.equal(end.delegations, 2);
});

test('corrected CLI: a genuine admission REFUSAL outcome is reported as failure (exit 4), never as created', { timeout: 300000 }, async t => {
  const w = await world(t);
  const r = await w.create({ NODE_OPTIONS: `--require ${path.join(__dirname, 'helpers/refuseAdmission.cjs')}` });
  assert.equal(r.code, 4, r.out + r.err);
  assert.equal(r.json.created, false); assert.equal(r.json.admitted, false); assert.equal(r.json.reason, 'insufficient_context'); assert.equal(r.json.outcome, 'refused');
  assert.equal(r.json.persisted.objective, true); assert.equal(r.json.persisted.rootTask, true); assert.equal(r.json.persisted.plan, false);
  const s = await w.state(); assert.equal(s.objectives, 1); assert.equal(s.tasks, 1); assert.equal(s.deps + s.delegations, 0);
  assert.equal(s.claims + s.usage + s.cycles + s.candidates + s.googleSpend, 0);
  const retry = await w.create(); // the same command, once the cause is gone, completes the SAME objective
  assert.equal(retry.code, 0, retry.out + retry.err); assert.equal(retry.json.objectiveId, r.json.objectiveId); assert.equal(retry.json.created, true);
  const e = await w.state(); assert.equal(e.objectives, 1); assert.equal(e.tasks, 4);
});

test('corrected CLI: an existing objective whose context differs from the mission fails closed (exit 5), nothing added', { timeout: 300000 }, async t => {
  const w = await world(t);
  const objectives = require('../services/operatorObjectives');
  const { resolveResearchObjectiveContext } = require('../services/maxReliability/researchObjectiveContext');
  const resolved = await resolveResearchObjectiveContext(w.pool, { env: w.env });
  await objectives.createOperatorObjective({ id: resolved.objectiveId, tenantId: '10', scope: 'operator', title: 'Anchor research: 10 net-new qualified facility prospects',
    objectiveText: 'Discover and independently verify 10 net-new, unique, in-area research-qualified prospects. Research only; no outreach.',
    context: { geography: ['Manchester'], segments: ['realtor'] } }, { pool: w.pool });
  const r = await w.create();
  assert.equal(r.code, 5, r.out + r.err); assert.equal(r.json.created, false);
  const s = await w.state(); assert.equal(s.objectives, 1); assert.equal(s.tasks, 0);
});

test('deriveObjectiveContext: missing, malformed and mismatched mission context fail closed (pure)', () => {
  const { deriveObjectiveContext } = require('../services/maxReliability/researchObjectiveContext');
  const approved = require('../scripts/activateAnchorFacilityBuyerMission');
  const mk = (cities, subs) => ({ payload: { structuredMission: { geography: { cities }, market: { eligibleSubsegments: subs } } } });
  const good = mk([...approved.SERVICE_CITIES], [...approved.ELIGIBLE_SUBSEGMENTS]);
  assert.deepEqual(Object.keys(deriveObjectiveContext(good, { approved })), ['geography', 'segments']);
  const code = (fn) => { try { fn(); } catch (e) { return e.code; } return null; };
  assert.equal(code(() => deriveObjectiveContext({ payload: {} })), 'research_context_missing');
  assert.equal(code(() => deriveObjectiveContext(null)), 'research_context_missing');
  assert.equal(code(() => deriveObjectiveContext(mk(undefined, ['a']))), 'research_context_missing');
  assert.equal(code(() => deriveObjectiveContext(mk([], ['a']))), 'research_context_missing');
  assert.equal(code(() => deriveObjectiveContext(mk(['Concord'], []))), 'research_context_missing');
  assert.equal(code(() => deriveObjectiveContext(mk(['Concord', 5], ['a']))), 'research_context_invalid');
  assert.equal(code(() => deriveObjectiveContext(mk([' Concord'], ['a']))), 'research_context_invalid');
  assert.equal(code(() => deriveObjectiveContext(mk(['Con\ncord'], ['a']))), 'research_context_invalid');
  assert.equal(code(() => deriveObjectiveContext(mk(['x'.repeat(121)], ['a']))), 'research_context_invalid');
  assert.equal(code(() => deriveObjectiveContext(mk(['Concord', 'Concord'], ['a']))), 'research_context_invalid');
  assert.equal(code(() => deriveObjectiveContext(mk(Array.from({ length: 21 }, (_, i) => `c${i}`), ['a']))), 'research_context_invalid');
  assert.equal(code(() => deriveObjectiveContext(mk(['Concord'], ['realtor']), { approved })), 'research_context_mismatch');
  assert.equal(code(() => deriveObjectiveContext(mk([...approved.SERVICE_CITIES].slice(1), [...approved.ELIGIBLE_SUBSEGMENTS]), { approved })), 'research_context_mismatch');
});

// Revision-binding consequence of deploying a NEW commit, and the controlled replacement sequence. Pinning is never relaxed: the old
// grant simply cannot be used on the new revision, so it is revoked and a successor is installed that pins the new revision.
test('revision replacement: new deployed revision invalidates the pinned grant; revoke + successor install restores the preflight; spend/cycle ledgers untouched', { timeout: 300000 }, async t => {
  const w = await world(t, { legacyGrant: true });
  const grants = require('../services/scoutResearchOnlyGrant'), missions = require('../services/scoutResearchMission');
  const NEW = 'c'.repeat(40), newEnv = { ...ENV, RAILWAY_GIT_COMMIT_SHA: NEW };
  const old = await grantId(w.pool);
  const ledgers = async () => ({ cycles: await w.n('SELECT count(*)::int n FROM scout_research_only_cycles'), spend: await w.n('SELECT count(*)::int n FROM scout_research_google_spend'),
    usage: await w.n('SELECT count(*)::int n FROM api_usage_events'), policy: (await w.pool.query('SELECT to_jsonb(p) j FROM api_spend_policies p ORDER BY 1')).rows });
  const before = await ledgers();
  // 1. New revision, old grant: every binding consumer fails closed (preflight, claim, release use the same assertEnvironment).
  assert.deepEqual(await grants.validateOpenGrantBindings(w.pool, { env: newEnv }), { ok: false, reason: 'research_only_revision_mismatch' });
  assert.equal((await w.create({ RAILWAY_GIT_COMMIT_SHA: NEW })).code, 3);
  // 2. Install a SECOND grant while the first is open is refused (one open grant per tenant).
  const blocked = await grants.previewResearchOnlyGrant(w.pool, { approvalRef: 'cli-research-only-2', expiresAt: iso(86400000), statement: 'Synthetic successor approval.',
    researchMissionId: w.mission.missionId }, w.h.actor, { env: newEnv });
  assert.ok(blocked.blockers.includes('research_only_other_grant_open'));
  await assert.rejects(grants.installResearchOnlyGrant(w.pool, { manifest: blocked.manifest, manifestHash: blocked.manifestHash }, w.h.actor, { env: newEnv }), /other_grant_open/);
  // 3. Controlled sequence: revoke the pinned grant (explicit approval reference), preview + install the successor on the new revision.
  const rev = await grants.revokeResearchOnlyGrant(w.pool, { grantId: old, approvalReference: 'cli-revision-rotation-1' }, { kind: 'operator_cli' });
  assert.equal(rev.revoked, true);
  const preview = await grants.previewResearchOnlyGrant(w.pool, { approvalRef: 'cli-research-only-2', expiresAt: iso(86400000), statement: 'Synthetic successor approval.',
    researchMissionId: w.mission.missionId }, w.h.actor, { env: newEnv });
  assert.deepEqual(preview.blockers, []); assert.equal(preview.manifest.authorizationPolicyVersion, grants.RESEARCH_AUTHORIZATION_POLICY_VERSION);
  assert.equal(preview.manifest.researchMissionId, w.mission.missionId); assert.equal(preview.manifest.dailyGoogleUsdMicros, 5000000); assert.equal(preview.manifest.maxCycles, 8);
  const next = await grants.installResearchOnlyGrant(w.pool, { manifest: preview.manifest, manifestHash: preview.manifestHash }, w.h.actor, { env: newEnv });
  assert.equal(next.installed, true); assert.equal(next.releasedCycles, 1);
  assert.notEqual(next.grantId, old);
  // The old approval reference can never be reused; the revoked grant stays revoked and cannot be re-installed.
  const reuse = await grants.previewResearchOnlyGrant(w.pool, { approvalRef: 'cli-research-only-1', expiresAt: iso(86400000), statement: 'again', researchMissionId: w.mission.missionId }, w.h.actor, { env: newEnv });
  await assert.rejects(grants.installResearchOnlyGrant(w.pool, { manifest: reuse.manifest, manifestHash: reuse.manifestHash }, w.h.actor, { env: newEnv }), /grant_conflict|grant_revoked/);
  // 4. Ledgers (cycles, Google spend, usage, spend policy) are untouched by replacement; tenant-level caps continue to apply.
  assert.deepEqual(await ledgers(), before);
  assert.equal(await w.n("SELECT count(*)::int n FROM scout_research_only_grants WHERE tenant_id='10' AND revoked_at IS NULL"), 1);
  // 5. The policy-version successor works on either deployment SHA.
  const ok = await w.create({ RAILWAY_GIT_COMMIT_SHA: NEW });
  assert.equal(ok.code, 0, ok.out + ok.err); assert.equal(ok.json.created, true);
  assert.equal((await w.create({ RAILWAY_GIT_COMMIT_SHA: REVISION })).code, 0);
  // The objective id is bound to the successor grant, and its context is the same mission-derived context.
  const { deterministicObjectiveId } = require('../services/maxReliability/researchObjectiveContext');
  const mh = (await w.pool.query('SELECT mission_hash FROM scout_research_missions WHERE id=$1', [w.mission.missionId])).rows[0].mission_hash;
  assert.equal(ok.json.objectiveId, deterministicObjectiveId({ grantId: next.grantId, researchMissionId: w.mission.missionId, researchMissionHash: mh }));
  assert.notEqual(ok.json.objectiveId, deterministicObjectiveId({ grantId: old, researchMissionId: w.mission.missionId, researchMissionHash: mh }));
});
