'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');
const net = require('node:net');
const { spawn, execFileSync } = require('node:child_process');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { requireColumns } = require('../utils/preparedRuntimeSchema');

const root = path.join(__dirname, '..');
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
async function freePort() {
  const server = net.createServer();
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  await new Promise(resolve => server.close(resolve));
  return port;
}
function request(port, route, method = 'GET', body = '', cookie = '') {
  return new Promise((resolve, reject) => {
    const req = http.request({ hostname: '127.0.0.1', port, path: route, method,
      timeout: 3000, headers: {
        ...(body ? { 'content-type': 'application/x-www-form-urlencoded',
          'content-length': Buffer.byteLength(body) } : {}),
        ...(cookie ? { cookie } : {}),
      } }, res => {
      let response = '';
      res.on('data', chunk => { response += chunk; });
      res.on('end', () => resolve({ status: res.statusCode,
        cookie: res.headers['set-cookie']?.[0]?.split(';')[0], body: response }));
    });
    req.on('error', reject);
    req.on('timeout', () => req.destroy(new Error('request_timeout')));
    req.end(body);
  });
}

test('005D prepared auth and tenant schema permits restricted login but exposes remaining startup DDL',
  { timeout: 45000 }, async t => {
    assert.equal(fs.existsSync(path.join(root, '.env')), false);
    const pg = await startDisposablePostgres('005d-prepared-');
    const owner = new Pool({ connectionString: pg.connectionString });
    let runtime;
    let child;
    t.after(async () => {
      if (child && child.exitCode === null) {
        child.kill('SIGTERM');
        await Promise.race([new Promise(resolve => child.once('exit', resolve)), sleep(2500)]);
        if (child.exitCode === null) child.kill('SIGKILL');
      }
      if (runtime) await runtime.end();
      await owner.end();
      await pg.stop();
    });
    await owner.query(fs.readFileSync(path.join(root, 'test/fixtures/revenueBaseSchema.sql'), 'utf8'));
    // The revenue fixture intentionally has older key/type shapes. Supply
    // the current client shape and the unrelated scoped tables synthetically.
    await owner.query(`
      ALTER TABLE clients DROP COLUMN enabled_agents;
      CREATE SEQUENCE clients_id_seq OWNED BY clients.id;
      ALTER TABLE clients ALTER COLUMN id SET DEFAULT nextval('clients_id_seq');
      ALTER TABLE prospects ADD COLUMN status text;
      CREATE TABLE agent_actions(id serial PRIMARY KEY);
      CREATE TABLE pending_comments(id serial PRIMARY KEY);
      CREATE TABLE post_analytics(id serial PRIMARY KEY);
      CREATE TABLE activity_log(id serial PRIMARY KEY);
      CREATE TABLE session(sid varchar PRIMARY KEY,sess json NOT NULL,expire timestamp NOT NULL);
    `);
    const ownerEnv = { PATH: process.env.PATH, LD_LIBRARY_PATH: process.env.LD_LIBRARY_PATH,
      DATABASE_URL: pg.connectionString, DATABASE_SSL: 'false', NODE_ENV: 'test',
      PF_SCHEMA_PREPARATION_APPROVED: '1',
      PF_SCHEMA_PREPARATION_EXPECTED_ROLE: 'postgres' };
    const prepared = JSON.parse(execFileSync(process.execPath,
      [path.join(root, 'scripts/prepareRuntimeSchema005d.js')],
      { cwd: root, env: ownerEnv, encoding: 'utf8' }).trim().split('\n').at(-1));
    assert.equal(prepared.outcome, 'prepared');
    assert.deepEqual(prepared.components, ['users', 'client_architecture']);
    await owner.query('ALTER TABLE users DROP COLUMN phone');
    await assert.rejects(requireColumns(owner, 'users', ['phone']),
      /prepared_schema_missing: users.phone/);
    await owner.query('ALTER TABLE users ADD COLUMN phone text');
    await owner.query(`
      CREATE ROLE lw_005d_runtime LOGIN;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT USAGE ON SCHEMA public TO lw_005d_runtime;
      GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA public TO lw_005d_runtime;
      GRANT USAGE,SELECT,UPDATE ON ALL SEQUENCES IN SCHEMA public TO lw_005d_runtime;
    `);
    const runtimeUrl = pg.connectionString.replace('postgres@', 'lw_005d_runtime@');
    runtime = new Pool({ connectionString: runtimeUrl });
    assert.equal((await runtime.query("SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed")).rows[0].allowed, false);
    await assert.rejects(runtime.query('CREATE TABLE forbidden_005d(id int)'), { code: '42501' });
    await assert.rejects(runtime.query('ALTER TABLE users ADD COLUMN forbidden_005d text'), { code: '42501' });
    const port = await freePort();
    child = spawn(process.execPath, [path.join(root, 'server.js')], { cwd: root,
      env: { ...ownerEnv, DATABASE_URL: runtimeUrl, PF_SCHEMA_PREPARATION_APPROVED: '0',
        PF_PREPARED_RUNTIME_SCHEMA: '1', PORT: String(port), PF_DISABLE_BACKGROUND_WORKERS: '1',
        SCOUT_LEVI_RESEARCH_ONLY_ENABLED: '0', MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED: '0',
        SESSION_SECRET: 'synthetic-005d-session', ADMIN_EMAIL: 'admin@synthetic.invalid',
        ADMIN_PASSWORD: 'Synthetic-Pass-005d!', STRIPE_WEBHOOK_SECRET: 'whsec_synthetic_005d',
        STRIPE_SECRET_KEY: 'sk_test_synthetic005d' }, stdio: ['ignore', 'pipe', 'pipe'] });
    let output = '';
    for (const stream of [child.stdout, child.stderr]) {
      stream.on('data', chunk => { output = (output + chunk.toString()).slice(-16000); });
    }
    for (let i = 0; i < 40; i++) {
      try { if ((await request(port, '/healthz')).status === 200) break; } catch { /* starting */ }
      await sleep(250);
    }
    assert.equal((await request(port, '/healthz')).status, 200);
    assert.equal((await request(port, '/login')).status, 200);
    const login = await request(port, '/login', 'POST',
      'email=admin%40synthetic.invalid&password=Synthetic-Pass-005d%21');
    assert.equal(login.status, 302);
    assert.ok(login.cookie);
    assert.equal((await owner.query('SELECT count(*)::int AS n FROM session')).rows[0].n, 1);
    assert.equal((await request(port, '/command-deck', 'GET', '', login.cookie)).status, 200);
    assert.match(output, /permission denied for schema public|must be owner/,
      'unconverted startup paths remain a blocker');
    assert.doesNotMatch(output, /prepared_schema_missing|\[clients\] startup.*ensureClientArchitecture.*failed/);
    assert.equal((await owner.query("SELECT count(*)::int AS n FROM pg_tables WHERE tablename LIKE 'living_workspace_%'")).rows[0].n, 0);
  });
