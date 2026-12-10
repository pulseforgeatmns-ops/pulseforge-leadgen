'use strict';
// MAX-P0-006 final acceptance: concurrency, interruption at every transaction boundary, no execution from partial state, recovery revalidation,
// successor-grant rotation (expiry preserved, installer vs authority roles). REAL CLI, real migrations, real grant, disposable PostgreSQL.
const deny = require('./helpers/denyExternalProviders.cjs');
const test = require('node:test'), assert = require('node:assert/strict');
const path = require('node:path'), { spawn } = require('node:child_process');
const { world, ZERO, CLI, OPERATOR, iso, grantId } = require('./helpers/researchObjectiveCliWorld');
const { ENV } = require('./helpers/scoutResearchOnlyFixture');
const HOOKS = path.join(__dirname, 'helpers/crashHooks.cjs'), DENY = path.join(__dirname, 'helpers/denyExternalProviders.cjs');
const crash = (at) => ({ NODE_OPTIONS: `--require ${HOOKS}`, P0_CRASH_AFTER: at });
const FULL = { objectives: 1, tasks: 4, events: 5, deps: 2, delegations: 2 };
const noExec = (s) => s.claims + s.audit + s.usage + s.cycles + s.candidates + s.googleSpend + s.results;
const pick = (s) => ({ objectives: s.objectives, tasks: s.tasks, events: s.events, deps: s.deps, delegations: s.delegations });

test('CONCURRENCY: parallel invocations create exactly one admitted objective; no duplicates; every loser is a replay or a resumable failure', { timeout: 600000 }, async t => {
  const w = await world(t);
  for (const n of [2, 6, 10]) {
    const w2 = n === 2 ? w : await world(t);
    const results = await Promise.all(Array.from({ length: n }, () => w2.create()));
    const codes = results.map(r => r.code).sort(), statuses = results.map(r => r.json && (r.json.status || r.json.reason));
    console.log(`# concurrency n=${n}: exit codes ${JSON.stringify(codes)}; outcomes ${JSON.stringify(statuses)}`);
    // Safety (hard): no duplicate objective/root/graph, ever.
    assert.deepEqual(pick(await w2.state()), FULL, `n=${n} codes=${codes} statuses=${JSON.stringify(statuses)}`);
    assert.equal(noExec(await w2.state()), 0);
    assert.equal(await w2.n("SELECT count(*)::int n FROM operator_objectives WHERE title LIKE 'Anchor research%'"), 1);
    assert.equal(await w2.n("SELECT count(*)::int n FROM max_durable_execution_tasks WHERE execution_scope->>'role'='root'"), 1);
    // No outcome may report success without an admitted plan; no unexplained crash (exit 1).
    for (const r of results) {
      assert.equal(r.code, 0, `unexpected exit ${r.code}: ${r.out}${r.err}`);
      if (r.code === 0) { assert.equal(r.json.admitted, true); assert.ok(['created_and_admitted', 'replayed_existing_admitted_objective'].includes(r.json.status)); }
      else { assert.equal(r.json.created, false); assert.equal(r.json.resumable, true); }
    }
    assert.ok(results.filter(r => r.json.status === 'created_and_admitted').length <= 1, 'at most ONE invocation reports created_and_admitted');
    assert.ok(results.some(r => r.code === 0), 'at least one invocation succeeded');
    // Converges: a follow-up run is a clean replay.
    const after = await w2.create(); assert.equal(after.code, 0); assert.equal(after.json.status, 'replayed_existing_admitted_objective');
    assert.deepEqual(pick(await w2.state()), FULL);
  }
});

test('INTERRUPTION: SIGKILL after each existing transaction boundary leaves a recoverable state; the same command converges', { timeout: 900000 }, async t => {
  for (const at of ['objective', 'root', 'admission:0', 'admission:10', 'admission:25', 'admission:50', 'admission:90']) {
    const w = await world(t);
    const k = await w.create(crash(at));
    assert.ok(k.code === null || k.code === 0 || k.code === 4 || k.code === 137, `${at}: exit ${k.code}`); // SIGKILL => null signal, or finished before the kill
    const s = await w.state();
    // Never a partial graph: either none of the plan, or all of it (admission is one atomic transaction).
    const graph = s.tasks > 1 || s.deps > 0 || s.delegations > 0;
    if (graph) assert.deepEqual(pick(s), FULL, `${at}: partial admission graph`); else assert.ok(s.events <= 1 && s.deps === 0 && s.delegations === 0, `${at}: ${JSON.stringify(s)}`);
    if (at === 'objective') assert.deepEqual(pick(s), { objectives: 1, tasks: 0, events: 0, deps: 0, delegations: 0 });
    if (at === 'root') assert.deepEqual(pick(s), { objectives: 1, tasks: 1, events: 1, deps: 0, delegations: 0 });
    assert.equal(noExec(s), 0, `${at}: nothing executed or spent`);
    assert.equal(await w.n("SELECT count(*)::int n FROM max_durable_execution_task_events WHERE event='objective_plan_admitted'"), graph ? 1 : 0);
    const rec = await w.create();
    assert.equal(rec.code, 0, `${at}: ${rec.out}${rec.err}`);
    assert.ok(['created_and_admitted', 'replayed_existing_admitted_objective'].includes(rec.json.status));
    assert.deepEqual(pick(await w.state()), FULL, `${at}: recovered to exactly one objective graph`);
    assert.equal(noExec(await w.state()), 0);
    assert.equal((await w.create()).json.status, 'replayed_existing_admitted_objective');
  }
});

test('NO EXECUTION: an objective/root without an admitted plan cannot be driven, claimed or spent', { timeout: 600000 }, async t => {
  for (const at of ['objective', 'root']) {
    const w = await world(t);
    await w.create(crash(at));
    const before = await w.state();
    const rootId = at === 'root' ? (await w.pool.query("SELECT id FROM max_durable_execution_tasks WHERE execution_scope->>'role'='root'")).rows[0].id : null;
    const snap = async () => JSON.stringify((await w.pool.query('SELECT id,state,ownership_token,fence_epoch,recovery_attempts,heartbeat_at FROM max_durable_execution_tasks ORDER BY id')).rows);
    const rows = await snap();
    // B3 worker gate is unset: the worker is not started by the CLI/server; drive/tick are operator-only and need an explicit root.
    if (rootId) {
      const tick = await w.run(['--tick', '--objective', rootId, '--confirm-tenant', '10'], { NODE_OPTIONS: `--require ${DENY}` });
      assert.equal(await snap(), rows, `tick on unadmitted root (${at}) changed a task row; out=${tick.out.slice(-400)} err=${tick.err.slice(0, 300)}`);
    }
    const after = await w.state();
    assert.deepEqual(after, before, `${at}: state unchanged by any drive attempt`);
    assert.equal(noExec(after), 0);
    assert.equal(await w.n("SELECT count(*)::int n FROM max_durable_execution_tasks WHERE state NOT IN ('queued')"), 0);
  }
});

test('RECOVERY REVALIDATES: a resume re-checks authorization, grant validity, revision and containment; each failure writes nothing', { timeout: 900000 }, async t => {
  const w = await world(t, { legacyGrant: true });
  await w.create(crash('root'));
  const partial = await w.state(); assert.deepEqual(pick(partial), { objectives: 1, tasks: 1, events: 1, deps: 0, delegations: 0 });
  const refused = async (label, over, expectCheck) => {
    const r = await w.create(over);
    assert.equal(r.code, 3, `${label}: exit ${r.code} ${r.out}${r.err}`); assert.equal(r.json.created, false);
    if (expectCheck) assert.equal(r.json.checks.find(c => c.name === expectCheck).ok, false, label);
    assert.deepEqual(await w.state(), partial, `${label}: no write`);
  };
  await refused('revision drift', { RAILWAY_GIT_COMMIT_SHA: 'e'.repeat(40) }, 'grant_and_research_mission_bindings_current');
  await refused('outbound enabled', { ANCHOR_GOVERNED_OUTBOUND_ENABLED: 'true' }, 'governed_outbound_disabled');
  await refused('providers pin removed', { ANCHOR_RESEARCH_PROVIDERS_PAUSED: undefined }, 'providers_pin_present');
  await refused('objective flag off', { MAX_AUTONOMOUS_OBJECTIVES: 'false' }, 'flag:MAX_AUTONOMOUS_OBJECTIVES');
  await refused('driver flag off', { MAX_OBJECTIVE_DRIVER: 'false' }, 'flag:MAX_OBJECTIVE_DRIVER');
  await refused('allowlist excludes operator', { MAX_OBJECTIVE_AUTHORITY_USER_IDS: '34' }, 'operator_authorized');
  await refused('allowlist malformed', { MAX_OBJECTIVE_AUTHORITY_USER_IDS: '33,abc' }, 'allowlist_valid');
  await w.pool.query("UPDATE users SET active=false WHERE id::text='33'");
  await refused('operator 33 deactivated', {}, 'operator_authorized');
  await w.pool.query("UPDATE users SET active=true, role='viewer' WHERE id::text='33'");
  await refused('operator 33 lost manager/admin role', {}, 'operator_authorized');
  await w.pool.query("UPDATE users SET role='manager', client_id=21 WHERE id::text='33'");
  await refused('operator 33 moved to another tenant', {}, 'operator_authorized');
  await w.pool.query("UPDATE users SET client_id=10 WHERE id::text='33'");
  await w.pool.query("UPDATE users SET active=false WHERE id::text='3'"); // grant approver deactivated
  await refused('grant approver (admin 3) deactivated', {}, 'grant_and_research_mission_bindings_current');
  await w.pool.query("UPDATE users SET active=true WHERE id::text='3'");
  const g = require('../services/scoutResearchOnlyGrant');
  await g.revokeResearchOnlyGrant(w.pool, { grantId: await grantId(w.pool), approvalReference: 'accept-revoke' }, { kind: 'operator_cli' });
  await refused('grant revoked', {}, 'grant_and_research_mission_bindings_current');
  assert.deepEqual(await w.state(), partial);
});

test('RECOVERY REVALIDATES: an expired grant window blocks the resume', { timeout: 300000 }, async t => {
  const w = await world(t, { expiresInMs: 6000 });
  await w.create(crash('root'));
  const partial = await w.state();
  await new Promise(r => setTimeout(r, 7000));
  const r = await w.create(); assert.equal(r.code, 3, r.out + r.err);
  assert.equal(r.json.checks.find(c => c.name === 'grant_and_research_mission_bindings_current').detail, 'research_only_grant_window_inactive');
  assert.deepEqual(await w.state(), partial);
});

test('ROTATION: successor keeps the ORIGINAL expiry and limits; installer (global admin 3) and authority (manager 33) are independent', { timeout: 300000 }, async t => {
  const w = await world(t, { expiresInMs: 7 * 86400000 });
  const grants = require('../services/scoutResearchOnlyGrant');
  const oldId = await grantId(w.pool);
  const oldRow = (await w.pool.query('SELECT * FROM scout_research_only_grants WHERE grant_id=$1', [oldId])).rows[0];
  const NEW = 'c'.repeat(40), newEnv = { ...ENV, RAILWAY_GIT_COMMIT_SHA: NEW };
  assert.equal(oldRow.operator_id, '3'); assert.equal(oldRow.manifest.operator.accountClientId, null);
  await grants.revokeResearchOnlyGrant(w.pool, { grantId: oldId, approvalReference: 'rotation-1' }, { kind: 'operator_cli' });
  const preview = await grants.previewResearchOnlyGrant(w.pool, { approvalRef: 'anchor-research-grant-20261201-2', expiresAt: oldRow.manifest.expiresAt,
    statement: 'Successor on the reviewed revision; original expiry preserved.', researchMissionId: w.mission.missionId }, w.h.actor, { env: newEnv });
  assert.deepEqual(preview.blockers, []);
  const m = preview.manifest;
  assert.equal(m.expiresAt, oldRow.manifest.expiresAt, 'expiry preserved exactly');
  assert.equal(m.maxCycles, oldRow.max_cycles); assert.equal(m.dailyGoogleUsdMicros, oldRow.daily_google_usd_micros);
  assert.equal(m.authorizationPolicyVersion, grants.RESEARCH_AUTHORIZATION_POLICY_VERSION); assert.equal(m.operator.id, '3'); assert.deepEqual(m.permissions, oldRow.manifest.permissions); assert.deepEqual(m.providers, oldRow.manifest.providers);
  assert.ok(Date.parse(m.notBefore) >= Date.parse(oldRow.manifest.notBefore));
  const next = await grants.installResearchOnlyGrant(w.pool, { manifest: m, manifestHash: preview.manifestHash }, w.h.actor, { env: newEnv });
  assert.equal(next.installed, true); assert.equal(next.releasedCycles, 1);
  const rel = (await w.pool.query('SELECT * FROM scout_research_cycle_releases WHERE grant_id=$1', [next.grantId])).rows;
  assert.equal(rel.length, 1); assert.equal(rel[0].administrator_id, '3'); assert.equal(rel[0].released_cycles, 1);
  const created = await w.create({ RAILWAY_GIT_COMMIT_SHA: NEW }); assert.equal(created.code, 0, created.out + created.err);
  const ev = (await w.pool.query("SELECT detail FROM max_durable_execution_task_events WHERE event='objective_plan_admitted'")).rows[0].detail;
  assert.equal(ev.actor.id, '33'); assert.equal(ev.authorization.actorId, '33'); assert.equal(ev.authorization.verified, true);
  assert.notEqual(ev.actor.id, m.operator.id, 'grant signer and admission authority are different identities');
});

test('ROTATION ORDER: an objective created under the OLD grant blocks a second objective under the successor (exit 5), nothing added', { timeout: 300000 }, async t => {
  const w = await world(t);
  const grants = require('../services/scoutResearchOnlyGrant');
  const first = await w.create(); assert.equal(first.code, 0);
  const NEW = 'c'.repeat(40), newEnv = { ...ENV, RAILWAY_GIT_COMMIT_SHA: NEW };
  const old = await grantId(w.pool), oldRow = (await w.pool.query('SELECT manifest FROM scout_research_only_grants WHERE grant_id=$1', [old])).rows[0];
  await grants.revokeResearchOnlyGrant(w.pool, { grantId: old, approvalReference: 'late-rotation' }, { kind: 'operator_cli' });
  const pv = await grants.previewResearchOnlyGrant(w.pool, { approvalRef: 'anchor-research-grant-20261201-2', expiresAt: oldRow.manifest.expiresAt, statement: 's', researchMissionId: w.mission.missionId }, w.h.actor, { env: newEnv });
  await grants.installResearchOnlyGrant(w.pool, { manifest: pv.manifest, manifestHash: pv.manifestHash }, w.h.actor, { env: newEnv });
  const before = await w.state();
  const r = await w.create({ RAILWAY_GIT_COMMIT_SHA: NEW });
  assert.equal(r.code, 5, r.out + r.err); assert.equal(r.json.reason, 'another_research_objective_exists'); assert.equal(r.json.created, false);
  assert.deepEqual(await w.state(), before);
});
