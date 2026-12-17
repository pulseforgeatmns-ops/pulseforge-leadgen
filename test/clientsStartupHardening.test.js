'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const { runClientsStartup, PHASES } = require('../utils/clientsStartup');
function loadContext(query, { prepared = false } = {}) {
  const module = { exports: {} };
  const context = vm.createContext({
    process: { env: Object.freeze({ PF_PREPARED_RUNTIME_SCHEMA: prepared ? '1' : '0' }) },
    module, exports: module.exports,
    require(name) {
      if (name === '../db') return { query };
      if (name === './runtimeSchema') return { managedSchema: () => false };
      if (name === './preparedRuntimeSchema') return require('../utils/preparedRuntimeSchema');
      if (name === './canonicalVerticals') return { ensureCanonicalVerticalConstraint: async () => {} };
      throw new Error('Unexpected import');
    },
  });
  vm.runInContext(fs.readFileSync(require.resolve('../utils/clientContext'), 'utf8'), context);
  const ensure = module.exports.ensureClientArchitecture;
  ensure.fixtureColumns = vm.runInContext("['id', ...CLIENT_COLUMNS.map(([name]) => name)]", context);
  return ensure;
}
function deferred() {
  let resolve, reject;
  const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}
test('concurrent callers share one execution; later calls recheck', async () => {
  const gate = deferred(); let starts = 0;
  const ensure = loadContext(async sql => {
    if (/CREATE TABLE IF NOT EXISTS clients/.test(sql)) { starts++; await gate.promise; }
    return { rows: [] };
  });
  const calls = Array.from({ length: 16 }, () => ensure());
  assert.ok(calls.every(p => p === calls[0]));
  await Promise.resolve(); assert.equal(starts, 1);
  gate.resolve(); await Promise.all(calls);
  await ensure(); assert.equal(starts, 2);
});
test('failure clears shared state without automatic retry', async () => {
  const gate = deferred(); let starts = 0;
  const failure = Object.assign(new Error('private database detail'), { code: '40P01' });
  const ensure = loadContext(async sql => {
    if (/CREATE TABLE IF NOT EXISTS clients/.test(sql) && ++starts === 1) await gate.promise;
    return { rows: [] };
  });
  const results = Promise.allSettled([ensure(), ensure()]); gate.reject(failure);
  assert.ok((await results).every(r => r.status === 'rejected' && r.reason === failure));
  assert.equal(starts, 1); await ensure(); assert.equal(starts, 2);
});
test('prepared clients perform read-only checks and refuse a missing prerequisite', async () => {
  let missing = false;
  const checked = [];
  const ensure = loadContext(async (sql, args) => {
    assert.match(sql, /^\s*SELECT\b/i);
    if (sql.includes('pg_attribute')) {
      const [table] = args;
      checked.push(table);
      const names = table === 'public.clients' ? ensure.fixtureColumns : ['client_id'];
      return { rows: names.filter(name => !missing || name !== 'slug').map(attname => ({ attname })) };
    }
    assert.match(sql, /pg_constraint|FROM clients WHERE id = 1/);
    return { rows: [{}] };
  }, { prepared: true });
  await ensure();
  assert.ok(checked.includes('public.prospects'));
  missing = true;
  await assert.rejects(ensure(), /prepared_schema_missing: clients.slug/);
});

function recorder() {
  const events = [];
  return { events, logger: { log: (...args) => events.push(args), error: (...args) => events.push(args) } };
}
test('records ordered phase success and completion', async () => {
  const { events, logger } = recorder(); const calls = [];
  const steps = Object.fromEntries(PHASES.map(phase => [phase, async () => calls.push(phase)]));
  assert.equal(await runClientsStartup(steps, logger), true);
  assert.deepEqual(calls, [...PHASES]);
  assert.deepEqual(events.map(e => e[1]), [...PHASES, 'complete'].map(phase => ({ phase, outcome: 'succeeded' })));
});
for (const code of ['40P01', '40001', 'secret-credential', undefined]) {
  test(`failure stops later phases and sanitizes logs (${code ?? 'no code'})`, async () => {
    const { events, logger } = recorder(); const calls = [];
    const error = Object.assign(new Error('postgres://user:secret@host SQL parameter=private'), {
      code, detail: 'private detail', query: 'private SQL', parameters: ['private value'],
    });
    const steps = Object.fromEntries(PHASES.map(phase => [phase, async () => {
      calls.push(phase); if (phase === PHASES[2]) throw error;
    }]));
    assert.equal(await runClientsStartup(steps, logger), false);
    assert.deepEqual(calls, PHASES.slice(0, 3));
    assert.deepEqual(events.at(-1)[1], { phase: PHASES[2], outcome: 'failed', sqlstate: ['40P01', '40001'].includes(code) ? code : 'unknown' });
    assert.doesNotMatch(JSON.stringify(events), /private|secret|postgres|parameters|detail/);
  });
}

test('actual server startup uses the named chain without starting live dependencies', async () => {
  const { events, logger } = recorder();
  const noop = () => Promise.resolve();
  const stub = new Proxy(noop, { get: () => noop });
  let completion;
  let middlewareCount = 0;
  const routes = [];
  const startup = fs.readFileSync(require.resolve('../server'), 'utf8').split('app.use(session(')[0];
  vm.runInNewContext(startup, {
    process: { env: {}, on() {} }, console: logger,
    require(name) {
      if (name === 'express') return () => ({
        use(fn) { assert.equal(typeof fn, 'function'); middlewareCount++; },
        // Pre-session routes (e.g. the Render /healthz readiness probe) are registered, never invoked here.
        get(path, handler) { assert.equal(typeof handler, 'function'); routes.push(path); },
      });
      if (name === './utils/anchorPortalReadiness') return require('../utils/anchorPortalReadiness');
      if (name === './utils/clientsStartup') return {
        runClientsStartup(steps) {
          assert.deepEqual(Object.keys(steps), [...PHASES]);
          completion = runClientsStartup(steps, logger);
          return completion;
        },
      };
      if (name === './services/governedOutboundTenant') return { parseGovernedOutboundTenantIds: () => [] };
      return stub;
    },
  });
  assert.equal(middlewareCount, 1);
  assert.deepEqual(routes, ['/healthz']);
  assert.ok(completion);
  assert.equal(await completion, true);
  assert.equal(events.length, PHASES.length + 1);
});
