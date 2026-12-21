'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { once } = require('node:events');
const { spawn, fork } = require('node:child_process');
const { createHash } = require('node:crypto');
const hash = data => createHash('sha256').update(data).digest('hex');

module.exports = async ({ read, runtime, config, report }) => {
  const evidence = path.join(__dirname, 'evidence');
  const root = path.join(__dirname, 'C');
  const inventory = await read("SELECT tablename FROM pg_tables WHERE schemaname='public' ORDER BY tablename");
  const phase = path.join(evidence, 'stage');
  const env = { ...config, NODE_OPTIONS: '--require=' + path.join(__dirname, 'trace006z.cjs'),
    PF_006Z_STAGE: phase, PF_006Z_TRACE: path.join(evidence, 'writes.jsonl') };
  const source = fs.readFileSync(path.join(root, 'test/databaseRuntimePostgres.test.js'), 'utf8');
  const start = new Function('root', 'spawn', 'once', 'assert', 'require',
    source.slice(source.indexOf('async function start('), source.indexOf('async function loginAcrossRestart('))
      + ';return start')(root, spawn, once, assert, require);
  const snapshot = async () => {
    const tables = {};
    for (const { tablename } of inventory) {
      assert.match(tablename, /^[a-z_0-9]+$/);
      tables[tablename] = (await read(`SELECT count(*)::int n, encode(sha256(convert_to(
        coalesce(string_agg(to_jsonb(t)::text,chr(10) ORDER BY to_jsonb(t)::text),''),'UTF8')),'hex') digest
        FROM public."${tablename}" t`))[0];
    }
    const sessions = (await read('SELECT sid, sess, expire FROM session ORDER BY sid')).map(row => {
      const fields = Object.fromEntries(Object.entries(row.sess).map(([key, value]) => [
        key, key === 'commandDeckLastVisit' || key === 'active_client_id' ? value : hash(JSON.stringify(value)),
      ]));
      return { identity: hash(row.sid), fields, expire: row.expire };
    });
    return { tables, sessions,
      clientVersions: await read('SELECT id,xmin::text AS version FROM clients ORDER BY id'),
      users: await read("SELECT id,last_login_at, md5((to_jsonb(u)-'last_login_at')::text) AS other FROM users u ORDER BY id"),
      priority: await read('SELECT * FROM command_deck_domain_priority ORDER BY tenant_id,domain_id'),
      discovery: await read('SELECT * FROM discovery_profiles ORDER BY id,version'),
      sequences: await read("SELECT sequencename,last_value::text FROM pg_sequences WHERE schemaname='public' ORDER BY sequencename"),
    };
  };
  const save = async name => {
    const state = await snapshot();
    fs.appendFileSync(path.join(evidence, 'stages.jsonl'), JSON.stringify({ name, ...state }) + '\n');
    return state;
  };
  const set = name => fs.writeFileSync(phase, name);
  const before = await save('before');
  assert.equal(before.priority.length, 0);
  assert.equal(before.discovery.length, 0);
  const projection = require('./C/services/livingWorkspaceProjection');
  const client = await runtime.connect();
  try {
    await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    for (const id of [10, 1]) {
      const model = await projection.buildLivingWorkspaceProjection({
        req: { authenticatedUser: { role: 'admin', active: true, client_id: 10 }, query: { client_id: String(id) } },
        pool: client,
      });
      assert.equal(model.tenantId, String(id));
      assert.equal(model.sources.missions.status, 'available');
    }
    await client.query('COMMIT');
  } finally { client.release(); }
  assert.deepEqual(await save('projection'), before);

  if (fs.existsSync(path.join(__dirname, 'boot-only'))) {
    set('mission-engine-only');
    function launch() {
      const child = fork(path.join(__dirname, 'worker006z.cjs'), [root, 'boot-race'], {
        cwd: root, env, stdio: ['ignore','pipe','pipe','ipc'],
      });
      let output = '';
      for (const stream of [child.stdout, child.stderr]) stream.on('data', chunk => { output += chunk; });
      const messages = [];
      child.on('message', m => messages.push(m));
      const exited = once(child,'exit').then(([code]) => ({
        code, ...messages.findLast(m=>!m.barrier),
        fallback: /Discovery profile store failed.*using in-memory/.test(output),
        duplicate: /duplicate key value/.test(output),
      }));
      return { child, exited, ready: Promise.race([once(child,'message').then(([m])=>m),exited]) };
    }
    const workers = [launch(),launch()];
    try {
      assert.deepEqual(await Promise.all(workers.map(w=>w.ready)),[{barrier:true},{barrier:true}]);
      workers.forEach(w=>w.child.send('continue'));
      const outcomes = await Promise.all(workers.map(w=>w.exited));
      fs.writeFileSync(path.join(evidence,'boot.json'),JSON.stringify(outcomes));
      assert(outcomes.every(w=>w.code===0));
      assert.equal(outcomes.filter(w=>w.fallback && w.duplicate).length,1);
      const state = await save('mission-engine-only');
      assert.equal(state.discovery.length,8);
      assert.deepEqual(state.priority,before.priority);
      assert.deepEqual(state.users,before.users);
      assert.deepEqual(state.sessions,before.sessions);
    } finally {
      workers.forEach(w=>{if(w.child.exitCode===null)w.child.kill();});
      await Promise.all(workers.map(w=>w.exited));
    }
    return;
  }

  const order = process.env.PF_006Z_REVERSE === '1' ? [1,10] : [10,1];
  set('startup');
  let app = await start(env), cookie;
  const request = async (stage, resource, body) => {
    set(stage);
    const response = await app.request(resource, {
      ...(cookie ? { cookie } : {}), ...(body ? { 'content-type': body.type } : {}),
    }, body?.data);
    return response;
  };
  const visit = async (stage, tenant) => {
    const response = await request(stage, '/api/v1/command-deck?client_id=' + tenant);
    assert.equal(response.status, 200);
    assert.equal(JSON.parse(response.text).livingWorkspace.tenantId, String(tenant));
    return save(stage);
  };
  try {
    await save('startup');
    const login = await request('login', '/login', { type: 'application/x-www-form-urlencoded',
      data: new URLSearchParams({ email: 'runtime@example.test', password: config.SESSION_SECRET }).toString() });
    assert.equal(login.status, 302);
    cookie = login.headers['set-cookie'][0].split(';')[0];
    await save('login');
    for (const [index, tenant] of order.entries()) {
      if (index) {
        const response = await request('switch', '/api/clients/active', {
          type: 'application/json', data: JSON.stringify({ client_id: tenant }),
        });
        assert.equal(response.status, 200);
        await save('switch');
      }
      await visit('first-' + tenant, tenant);
      await visit('refresh-' + tenant, tenant);
    }
    await visit('return', order[0]);
    set('restart');
    await app.stop();
    app = null;
    app = await start(env);
    await save('restart');
    await visit('after-restart', order[0]);
    await request('logout', '/logout');
    assert.equal((await app.request('/api/me', { cookie })).status, 401);
    await save('logout');
    assert.deepEqual(await report.recheck(), report.history);
  } finally { if (app) await app.stop(); }
};
