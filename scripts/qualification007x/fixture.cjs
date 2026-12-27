'use strict';
const assert = require('node:assert/strict');
const path = require('node:path');
const fs = require('node:fs');
const { createHash } = require('node:crypto');
const Module = require('node:module');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const { setTimeout: delay } = require('node:timers/promises');
const root = process.cwd();
const target = Module.createRequire(path.join(root, 'package.json'));
const out = process.env.PF_007S_EVIDENCE;
const { startDisposablePostgres, processAlive } = target('./test/helpers/disposablePostgres');
const { closePostgresPool } = target('./test/helpers/closePostgresPool');
const { fingerprint } = target('./test/helpers/workspaceSpatial007r.cjs');
const policy = target('./scripts/database/runtime-policy.cjs');
const save = (file, value) => fs.writeFileSync(path.join(out, file + '.json'), JSON.stringify(value, null, 2));
const sha = data => createHash('sha256').update(data).digest('hex');

// S owns the entire fixture recipe. Extract exactly its declarations, owner
// work, config and preflight. Supply our own resource lifecycle for restarts.
// Attribute new owner receipts to W, never to the earlier R control.
function preparation() {
  const file = path.join(process.env.PF_X_S, 'restricted-fixture.cjs');
  const source = fs.readFileSync(file, 'utf8');
  assert.equal(sha(source), '3f8a113089b56bbd91e1d8d8e1e429bca232a869aa237aba7790bc40a994a97c');
  const code = source.slice(0, source.indexOf('async function create(t)')) +
    'module.exports = async function prepare(pg, pools) { let db, runtime, config, protectedTables;\n' +
    'try {\n' + source.slice(source.indexOf('  const bootstrap ='), source.indexOf('  child = spawn('))
      .replace('14647b93246c087cde707082ebe0621ed077a1f2', '7ed192125a6c878a4f9fd431b6c53229bf823ee0') +
    'return {db,runtime,config,protectedTables}; } finally {Object.assign(pools,{db,runtime});} };';
  const fixture = new Module(file, module);
  fixture.filename = file;
  fixture.paths = Module._nodeModulePaths(path.dirname(file));
  fixture._compile(code, file);
  return fixture.exports;
}
async function seed(db) {
  await db.query(`INSERT INTO users(id,name,email,password_hash,role,active,client_id,email_verified,password_change_required)
    VALUES (74,'Synthetic client','limited@synthetic.invalid',$1,'client',true,1,true,false)`,
    [await target('bcryptjs').hash('Synthetic-Limited-007x!', 4)]);
  // Two distinct IDs with the same display title per tenant, for ambiguity checks.
  await db.query(`INSERT INTO prospects(id,client_id,company_id,first_name,last_name,email,status,setter_status)
    VALUES ('20000000-0000-4000-8000-000000000002',1,NULL,'Ada','One','two@synthetic.invalid','warm','follow_up'),
           ('20000000-0000-4000-8000-000000000011',10,NULL,'Ben','Ten','eleven@synthetic.invalid','warm','follow_up')`);
}
async function fixture(t) {
  assert.equal(root, process.env.PF_007S_TARGET);
  assert.equal(process.env.NODE_ENV, 'test');
  assert(!process.env.DATABASE_URL && !fs.existsSync(path.join(root, '.env')));
  const pools = {}, starts = [], stops = [], checks = [], snapshots = [];
  const pg = await startDisposablePostgres('workspace007x-');
  let app;
  async function stop() {
    if (!app) return;
    const { child, closed } = app;
    app = null;
    const sent = child.kill('SIGTERM');
    const [exit, signal] = await closed;
    stops.push({ exit, signal });
    assert(sent && signal === 'SIGTERM' && exit === null, 'unexpected application exit');
  }
  t.after(async () => {
    const errors = [];
    for (const cleanup of [stop, ...[pools.runtime, pools.db].filter(Boolean).map(p => () => closePostgresPool(p)), () => pg.stop()]) {
      try { await cleanup(); } catch (e) { errors.push(e); }
    }
    const cleanup = { stops, ownerClosed: pools.db?.ended, runtimeClosed: pools.runtime?.ended,
      postmasterActive: processAlive(pg.postmasterPid), clusterRemoved: !fs.existsSync(pg.rootDirectory),
      lockReleased: !fs.existsSync(pg.portLockPath), errors: errors.map(e => e.name) };
    save('cleanup', cleanup);
    if (errors.length) throw new AggregateError(errors, 'cleanup failed');
    assert(!cleanup.postmasterActive && cleanup.clusterRemoved && cleanup.lockReleased);
    if (pools.db) assert(cleanup.ownerClosed);
    if (pools.runtime) assert(cleanup.runtimeClosed);
  });
  assert.match(pg.serverVersion, /^18\.7\b/);
  assert.equal(new URL(pg.connectionString).hostname, '127.0.0.1');
  const { db, runtime, config, protectedTables } = await preparation()(pg, pools);
  await seed(db);
  const prepared = JSON.parse(fs.readFileSync(path.join(out, 'owner-preparation.jsonl'), 'utf8').trim().split('\n').at(-1));
  assert.equal(prepared.outcome, 'prepared');
  assert.equal(prepared.components.length, 74);
  const origin = 'http://127.0.0.1:' + config.PORT;
  const trace = path.join(out, 'runtime-queries.jsonl');
  const readTrace = () => fs.readFileSync(trace, 'utf8').trim().split('\n').filter(Boolean).map(line => JSON.parse(line));
  async function start() {
    assert(!app);
    const attempt = starts.length + 1;
    const child = spawn(process.execPath, ['--require', './scripts/qualification007e/loopback.cjs',
      '--require', path.join(__dirname, 'observe.cjs'), 'scripts/database/start-runtime.cjs'], {
      cwd: root, env: { ...config, PF_X_TRACE: trace }, stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
    });
    app = { child, closed: once(child, 'close') };
    let output = '';
    for (const stream of [child.stdout, child.stderr]) stream.on('data', chunk => {
      fs.appendFileSync(path.join(out, 'startup-' + attempt + '.log'), chunk);
      output += chunk;
    });
    let ready = false;
    for (let i = 0; i < 150; i++) {
      assert.equal(child.exitCode, null, 'startup exited, see startup log');
      try { ready = (await fetch(origin + '/healthz')).status === 200; }
      catch (error) { if (error.cause?.code !== 'ECONNREFUSED') throw error; }
      if (ready) break;
      await delay(100);
    }
    const phases = [...output.matchAll(/phase: '([^']+)',\s*outcome: '([^']+)'/g)].map(m => [m[1], m[2]]);
    starts.push({ pid: child.pid, ready, phases });
    save('starts', starts);
    assert(ready, 'six-phase startup did not pass health');
    assert.deepEqual(phases, [...target('./utils/clientsStartup').PHASES, 'complete'].map(p => [p, 'succeeded']));
    assert.match(output, /background workers disabled/);
    assert.doesNotMatch(output, /Unexpected external transport|research objective worker started/);
  }
  async function verify(label) {
    const message = once(app.child, 'message');
    app.child.send(label);
    const [check] = await message;
    assert.deepEqual(check, { label, database: 'runtime_fixture', readOnly: 'on', transports: 0,
      role: { role: 'pulseforge_runtime', login: 'pulseforge_runtime', can_create: false, any_create: false } });
    await policy.verifyRuntime(runtime, config);
    const denials = {};
    for (const name of protectedTables) {
      await assert.rejects(runtime.query('SELECT * FROM "' + name + '"'), { code: '42501' });
      denials[name] = '42501';
    }
    checks.push({ check, denials });
    save('checks', checks);
  }
  async function snapshot(label, baseline) {
    const fp = await fingerprint(db);
    assert('users' in fp && 'prospects' in fp && 'operator_objectives' in fp && !('session' in fp));
    const delta = baseline && Object.keys(fp).filter(k => JSON.stringify(fp[k]) !== JSON.stringify(baseline[k]));
    const outbound = Object.fromEntries(Object.entries(fp).filter(([k]) => /outbound|email_events|provider_events|touchpoints/.test(k)).map(([k,v]) => [k,v.rows]));
    assert('acquisition_mission_outbound_executions' in outbound);
    snapshots.push({ label, count: Object.keys(fp).length, digest: sha(JSON.stringify(fp)), delta, outbound, offset: readTrace().length });
    save('fingerprints', snapshots);
    return fp;
  }
  const offset = label => snapshots.find(s => s.label === label).offset;
  return { start, stop, verify, snapshot, offset, origin, readTrace, starts, stops, save, protectedTables, pgVersion: pg.serverVersion };
}
module.exports = { fixture, target };
