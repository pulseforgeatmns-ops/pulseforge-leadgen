'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');
const net = require('node:net');
const { spawn } = require('node:child_process');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');

const root = path.join(__dirname, '..');

async function freePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const port = server.address().port;
      server.close(() => resolve(port));
    });
  });
}

async function request(port, method, route, { cookie, body } = {}) {
  const payload = body || '';
  return new Promise((resolve, reject) => {
    const req = http.request({
      hostname: '127.0.0.1', port, path: route, method, timeout: 5000,
      headers: {
        ...(cookie ? { cookie } : {}),
        ...(body ? { 'content-type': 'application/x-www-form-urlencoded',
          'content-length': Buffer.byteLength(payload) } : {}),
      },
    }, res => {
      let text = '';
      res.on('data', chunk => { text += chunk; });
      res.on('end', () => resolve({
        status: res.statusCode, body: text, location: res.headers.location,
        cookie: res.headers['set-cookie']?.[0]?.split(';')[0],
      }));
    });
    req.once('error', reject);
    req.once('timeout', () => req.destroy(new Error('request_timeout')));
    req.end(payload);
  });
}

async function waitForHealth(child, port, output) {
  for (let attempt = 0; attempt < 60; attempt += 1) {
    if (child.exitCode !== null) throw new Error(`server_exited: ${output()}`);
    try {
      const health = await request(port, 'GET', '/healthz');
      if (health.status === 200) return;
    } catch { /* wait for startup */ }
    await new Promise(resolve => setTimeout(resolve, 250));
  }
  throw new Error(`server_health_timeout: ${output()}`);
}

test('004Z real Express entrypoint is authenticated and governed drafts default off',
  { timeout: 45000 }, async t => {
    // dotenv reads the child cwd; refuse a local credential file rather than
    // allowing test startup to inherit any non-synthetic provider credential.
    assert.equal(fs.existsSync(path.join(root, '.env')), false);
    const pg = await startDisposablePostgres('004z-express-');
    const db = new Pool({ connectionString: pg.connectionString });
    let child;
    t.after(async () => {
      if (child && child.exitCode === null) {
        const exited = new Promise(resolve => child.once('exit', resolve));
        child.kill('SIGTERM');
        await Promise.race([exited, new Promise(resolve => setTimeout(resolve, 3000))]);
        if (child.exitCode === null) { child.kill('SIGKILL'); await exited; }
      }
      let active;
      try {
        if (child) active = await db.query(`SELECT count(*)::int AS n FROM pg_stat_activity
          WHERE datname=current_database() AND backend_type='client backend'
            AND pid<>pg_backend_pid()`);
      } finally {
        await db.end();
        await pg.stop();
      }
      if (active) assert.equal(active.rows[0].n, 0, 'shutdown must release application connections');
    });
    await db.query(fs.readFileSync(path.join(root, 'test/fixtures/revenueBaseSchema.sql'), 'utf8'));
    await db.query("INSERT INTO clients(id,name) VALUES (1,'Synthetic Operator'),(10,'Synthetic Tenant')");
    await db.query('CREATE TABLE session(sid varchar PRIMARY KEY,sess json NOT NULL,expire timestamp NOT NULL)');
    const port = await freePort();
    child = spawn(process.execPath, [path.join(root, 'server.js')], {
      cwd: root,
      env: {
        PATH: process.env.PATH,
        LD_LIBRARY_PATH: process.env.LD_LIBRARY_PATH,
        DATABASE_URL: pg.connectionString,
        DATABASE_SSL: 'false',
        PORT: String(port),
        NODE_ENV: 'test',
        PF_DISABLE_BACKGROUND_WORKERS: '1',
        SCOUT_LEVI_RESEARCH_ONLY_ENABLED: '0',
        MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED: '0',
        SESSION_SECRET: 'synthetic-004z-session-only',
        ADMIN_EMAIL: 'admin@synthetic.invalid',
        ADMIN_PASSWORD: 'Synthetic-Pass-004z!',
        STRIPE_WEBHOOK_SECRET: 'whsec_synthetic_004z',
        STRIPE_SECRET_KEY: 'sk_test_synthetic004z',
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let output = '';
    for (const stream of [child.stdout, child.stderr]) {
      stream.on('data', chunk => { output = (output + chunk.toString()).slice(-8000); });
    }
    await waitForHealth(child, port, () => output);
    assert.equal((await request(port, 'GET', '/login')).status, 200);
    assert.equal((await request(port, 'GET', '/command-deck')).status, 302);
    const signIn = await request(port, 'POST', '/login', {
      body: 'email=admin%40synthetic.invalid&password=Synthetic-Pass-004z%21',
    });
    assert.equal(signIn.status, 302);
    assert.equal(signIn.location, '/command-deck');
    assert.ok(signIn.cookie);
    assert.equal((await db.query('SELECT count(*)::int AS n FROM session')).rows[0].n, 1);
    assert.equal((await request(port, 'GET', '/command-deck', { cookie: signIn.cookie })).status, 200);
    const model = await request(port, 'GET', '/api/v1/command-deck', { cookie: signIn.cookie });
    assert.equal(model.status, 200, model.body.slice(0, 300));
    const deck = JSON.parse(model.body);
    assert.equal(deck.livingWorkspace?.tenantId, '1');
    assert.deepEqual(deck.livingWorkspace?.objects, []);
    assert.equal(deck.livingWorkspace?.sources?.objectives?.status, 'unavailable');
    assert.equal((await request(port, 'POST', '/api/v1/living-workspace/drafts', {
      cookie: signIn.cookie, body: 'subject=forbidden',
    })).status, 404);
    assert.deepEqual((await db.query("SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename LIKE 'living_workspace%'")).rows, []);
    assert.doesNotMatch(output, /Living Workspace gateway.*started|issuer.*started/i);
  });
