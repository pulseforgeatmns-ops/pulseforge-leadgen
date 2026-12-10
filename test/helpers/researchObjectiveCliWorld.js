'use strict';
// MAX-P0-006: the REAL scripts/max-reliability/researchObjective.cjs run as a child process against disposable PostgreSQL with the real
// migrations, a REAL installed research-only grant + approved research mission (full fixture), and the real operator authorization.
const test = require('node:test'), assert = require('node:assert/strict');
const fs = require('node:fs'), path = require('node:path');
const { spawn } = require('node:child_process');
const { startResearchOnlyHarness, ENV, REVISION } = require('./scoutResearchOnlyFixture');
const { hash } = require('../../services/scoutBoundedAcquisitionBudget');

const CLI = path.join(__dirname, '../../scripts/max-reliability/researchObjective.cjs');
const MIG = ['2026-08-13-operator-objectives.sql', '2026-08-16-specialist-delegation.sql', '2026-08-17-specialist-result-payload.sql',
  '2026-11-25-max-p0-003-reliability-core.sql', '2026-11-25-max-p0-004-durable-execution-ownership.sql', '2026-11-27-max-p0-005-package-a-contract-roots.sql',
  '2026-11-29-max-p0-005-package-b-durable-admission.sql', '2026-12-02-max-p0-005-package-c-graph-progression.sql',
  '2026-12-03-max-p0-005-package-c-corrections.sql', '2026-12-05-max-p0-005-package-d-verification.sql'];
const OPERATOR = '33';
const iso = ms => new Date(Math.floor((Date.now() + ms) / 1000) * 1000).toISOString();

async function world(t, { expiresInMs = 86400000, legacyGrant = false } = {}) {
  const h = await startResearchOnlyHarness(); t.after(() => h.close());
  const { pool } = h;
  for (const f of MIG) await pool.query(fs.readFileSync(path.join(__dirname, '../../migrations', f), 'utf8'));
  // Production roles: grant approval = GLOBAL admin user 3 (no tenant client); objective authority = tenant-scoped MANAGER user 33.
  await pool.query("INSERT INTO users(id,client_id,role,active) VALUES(3,NULL,'admin',true)");
  await pool.query("INSERT INTO users(id,client_id,role,active) VALUES($1,10,'manager',true)", [OPERATOR]);
  await pool.query('INSERT INTO "session"(sid,sess,expire) VALUES($1,$2,$3)', ['synthetic-research-admin-session-3',
    { authenticated: true, active_client_id: 10, user: { id: '3', role: 'admin', client_id: null, active: true, email_verified: true, password_change_required: false } }, '2099-01-01']);
  h.actor = { id: '3', role: 'admin', sessionId: 'synthetic-research-admin-session-3' };
  const grants = require('../../services/scoutResearchOnlyGrant'), missions = require('../../services/scoutResearchMission');
  const preview = await missions.previewResearchMission(pool, { approvalRef: 'cli-research-mission-1' }, h.actor);
  assert.deepEqual(preview.blockers, []);
  const mission = await missions.installResearchMission(pool, { approvalRef: 'cli-research-mission-1', mission: preview.mission, missionHash: preview.missionHash }, h.actor);
  const gp = await grants.previewResearchOnlyGrant(pool, { approvalRef: 'cli-research-only-1', expiresAt: iso(expiresInMs),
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
    const child = spawn(process.execPath, [CLI, ...args], { env: Object.fromEntries(Object.entries({ ...env, ...over }).filter(([, v]) => v !== undefined)), stdio: ['ignore', 'pipe', 'pipe'] });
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


module.exports = { world, ZERO, CLI, OPERATOR, iso, grantId };
async function grantId(pool) { return (await pool.query('SELECT grant_id FROM scout_research_only_grants WHERE revoked_at IS NULL')).rows[0].grant_id; }
