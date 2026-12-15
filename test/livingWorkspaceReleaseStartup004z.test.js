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
    // Reproduce the established tenant, CRM, objective and AMO read contracts
    // before starting the full app. These records are synthetic and disposable.
    await db.query(`
      ALTER TABLE clients ADD COLUMN active boolean DEFAULT true,
        ADD COLUMN operator_switchable boolean DEFAULT true;
      ALTER TABLE companies ADD COLUMN location text;
      ALTER TABLE prospects ADD COLUMN setter_status text, ADD COLUMN status text,
        ADD COLUMN created_at timestamptz DEFAULT now(), ADD COLUMN vertical text,
        ADD COLUMN icp_score integer, ADD COLUMN do_not_contact boolean DEFAULT false,
        ADD COLUMN notes text, ADD COLUMN last_contacted_at timestamptz,
        ADD COLUMN assigned_setter_id integer;
      INSERT INTO companies(id,client_id,name) VALUES
        ('10000000-0000-4000-8000-000000000001',1,'Synthetic Company One'),
        ('10000000-0000-4000-8000-000000000010',10,'Synthetic Company Ten');
      INSERT INTO prospects(id,client_id,company_id,first_name,last_name,email,status,setter_status)
        VALUES
        ('20000000-0000-4000-8000-000000000001',1,
          '10000000-0000-4000-8000-000000000001','Ada','One',
          'ada@synthetic.invalid','warm','follow_up'),
        ('20000000-0000-4000-8000-000000000010',10,
          '10000000-0000-4000-8000-000000000010','Ben','Ten',
          'ben@synthetic.invalid','warm','follow_up');
    `);
    await db.query(fs.readFileSync(path.join(root,
      'migrations/2026-08-19-acquisition-mission-orchestration.sql'), 'utf8'));
    await db.query(`
      INSERT INTO acquisition_missions(id,tenant_id,client_id,stage,status,objective,title)
        VALUES ('synthetic-mission-1','1',1,'discover','running',
          'Synthetic mission one','Synthetic mission one'),
        ('synthetic-mission-10','10',10,'discover','running',
          'Synthetic mission ten','Synthetic mission ten');
      CREATE TABLE operator_objectives(
        id uuid PRIMARY KEY, tenant_id text, scope text, client_id integer,
        title text, objective_text text, status text, current_phase text,
        created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now());
      INSERT INTO operator_objectives(id,tenant_id,scope,client_id,title,objective_text,status)
        VALUES ('30000000-0000-4000-8000-000000000001','1','client',1,
          'Synthetic Objective One','Synthetic objective one','active'),
        ('30000000-0000-4000-8000-000000000010','10','client',10,
          'Synthetic Objective Ten','Synthetic objective ten','active');
    `);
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
    assert.deepEqual(deck.livingWorkspace?.objects.map(object => object.type), [
      'prospect', 'strategic_objective', 'executable_mission',
    ]);
    assert.ok(deck.livingWorkspace.objects.every(object => object.tenantId === '1'));
    assert.equal(deck.livingWorkspace.sources.prospects.status, 'available');
    assert.equal(deck.livingWorkspace.sources.objectives.status, 'available');
    assert.equal(deck.livingWorkspace.sources.missions.status, 'available');
    assert.equal(deck.livingWorkspace.objects[2].id, '1:executable_mission:synthetic-mission-1');
    const prospects = await request(port, 'GET', '/api/prospects', { cookie: signIn.cookie });
    assert.equal(prospects.status, 200);
    assert.deepEqual(JSON.parse(prospects.body).map(row => row.id), [
      '20000000-0000-4000-8000-000000000001',
    ]);
    const missions = await request(port, 'GET', '/api/v1/amo/missions', { cookie: signIn.cookie });
    assert.equal(missions.status, 200);
    assert.deepEqual(JSON.parse(missions.body).missions.map(row => row.id), ['synthetic-mission-1']);
    const switched = await request(port, 'POST', '/api/clients/active', {
      cookie: signIn.cookie, body: 'client_id=10',
    });
    assert.equal(switched.status, 200);
    assert.equal(JSON.parse(switched.body).active_client_id, 10);
    const nextModel = await request(port, 'GET', '/api/v1/command-deck', {
      cookie: signIn.cookie,
    });
    assert.equal(nextModel.status, 200);
    const next = JSON.parse(nextModel.body).livingWorkspace;
    assert.equal(next.tenantId, '10');
    assert.deepEqual(next.objects.map(object => object.type), [
      'prospect', 'strategic_objective', 'executable_mission',
    ]);
    assert.ok(next.objects.every(object => object.tenantId === '10'));
    assert.ok(next.objects.every(object => !object.id.endsWith('synthetic-mission-1')));
    assert.equal(next.objects[2].id, '10:executable_mission:synthetic-mission-10');
    const nextProspects = await request(port, 'GET', '/api/prospects', { cookie: signIn.cookie });
    assert.equal(nextProspects.status, 200);
    assert.deepEqual(JSON.parse(nextProspects.body).map(row => row.id), [
      '20000000-0000-4000-8000-000000000010',
    ]);
    const nextMissions = await request(port, 'GET', '/api/v1/amo/missions', {
      cookie: signIn.cookie,
    });
    assert.equal(nextMissions.status, 200);
    assert.deepEqual(JSON.parse(nextMissions.body).missions.map(row => row.id), [
      'synthetic-mission-10',
    ]);
    // Existing Max routes remain protected by the established session guard.
    assert.equal((await request(port, 'POST', '/api/v1/max/workspace/open', {
      body: 'objectId=synthetic-mission-10',
    })).status, 401);
    assert.equal((await request(port, 'POST', '/api/v1/living-workspace/drafts', {
      cookie: signIn.cookie, body: 'subject=forbidden',
    })).status, 404);
    assert.deepEqual((await db.query("SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename LIKE 'living_workspace%'")).rows, []);
    assert.doesNotMatch(output, /Living Workspace gateway.*started|issuer.*started/i);
  });
