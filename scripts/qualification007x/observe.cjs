'use strict';
// Loaded in the test child before start-runtime.cjs and the first pool query.
// No request, query result, credential, SQL value or session token is recorded.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { createHash } = require('node:crypto');
const { AsyncLocalStorage } = require('node:async_hooks');
const fromApp = require('node:module').createRequire(process.cwd() + '/package.json');
const env = process.env;
const url = new URL(env.DATABASE_URL);
assert.equal(env.NODE_ENV, 'test');
assert.equal(url.hostname, '127.0.0.1');
assert.equal(url.pathname, '/runtime_fixture');
assert.equal(url.username, 'pulseforge_runtime');
assert.equal(env.PF_PREPARED_RUNTIME_SCHEMA, '1');
assert.equal(env.PF_DISABLE_BACKGROUND_WORKERS, '1');
assert.equal(env.SCOUT_LEVI_RESEARCH_ONLY_ENABLED, '0');
assert.equal(env.MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED, '0');
assert.equal(env.SCOUT_P0_QUEUE_ENABLED, 'false');
assert.equal(env.SCOUT_P0_AUTONOMOUS_ENABLED, 'false');
assert(process.send && env.PF_X_TRACE);
const log = item => fs.appendFileSync(env.PF_X_TRACE, JSON.stringify(item) + '\n');
const requests = new AsyncLocalStorage();
const app = fromApp('express').application;
const handle = app.handle;
app.handle = function (req, res, next) {
  const route = req.method + ' ' + req.url.split('?')[0];
  return requests.run(route, () => {
    res.once('finish', () => log({ route, status: res.statusCode }));
    return handle.call(this, req, res, next);
  });
};

const { Client, Query } = fromApp('pg');
const digest = text => createHash('sha256').update(text).digest('hex');
const sources = new WeakMap();
let sequence = 0;
const query = Client.prototype.query;
Client.prototype.query = function (statement, ...rest) {
  const text = typeof statement === 'string' ? statement : statement?.text;
  assert.equal(typeof text, 'string', 'unclassified SQL');
  const sql = text.replace(/'(?:[^']|'')*'/g, "''").replace(/--[^\n]*|\/\*[\s\S]*?\*\//g, ' ').trim();
  const writes = [...sql.matchAll(/\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM|MERGE\s+INTO|COPY)\s+(?:ONLY\s+)?(?:public\.)?"?(\w+)/gi)]
    .map(m => m[1]).filter(table => !/^(SET|OF|SKIP|NOWAIT)$/i.test(table));
  const item = { seq: ++sequence, route: requests.getStore() || 'startup', digest: digest(text),
    verb: sql.split(/\s/, 1)[0].toUpperCase(), writes,
    ddl: /\b(?:CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE|REINDEX|VACUUM|CLUSTER|COMMENT ON|SECURITY LABEL|REFRESH MATERIALIZED|DO\s+\$)\b/i.test(sql) };
  log(item);
  const result = query.call(this, statement, ...rest);
  // Match by physical Query instance rather than grouping concurrent equal SQL.
  const submitted = this._queryQueue.at(-1) || this._getActiveQuery();
  assert(submitted && submitted.text === text);
  sources.set(submitted, item);
  return result;
};
// PostgreSQL command tags independently check statement classification and
// distinguish attempted DML from affected rows, including conflict no-ops.
const complete = Query.prototype.handleCommandComplete;
Query.prototype.handleCommandComplete = function (message, connection) {
  const command = message.text.split(' ')[0];
  const info = sources.get(this);
  log({ seq: info.seq, command, route: info.route, targets: info.writes, affected: Number(message.text.split(' ').at(-1)) });
  return complete.call(this, message, connection);
};
const originalError = Client.prototype._handleErrorMessage;
Client.prototype._handleErrorMessage = function (error) {
  const hash = digest(this._getActiveQuery()?.text || '');
  const info = sources.get(this._getActiveQuery());
  const object = error.message.match(/(?:column|table|relation|function|schema|sequence) ["\w.]+/i)?.[0];
  const tables = [...(this._getActiveQuery()?.text || '').matchAll(/\b(?:FROM|JOIN)\s+"?([a-z_][\w.]*)/ig)].map(m => m[1]);
  log({ seq: info?.seq, sqlstate: error.code, route: info?.route, hash, object, tables });
  return originalError.call(this, error);
};

// server.js schedules a weekly clock even with its authority off. Exercise
// the real disabled check with its existing inert timer seam, never arm it.
const levi = fromApp('./services/leviScoutSchedule');
const start = levi.startLeviScoutWeeklyClock;
levi.startLeviScoutWeeklyClock = async options => {
  const result = await start({ ...options, timers: null });
  assert.equal(result.armed, false);
  assert.equal(result.catchUpRan, false);
  log({ clock: 'disabled-no-timer' });
  return result;
};

// Private parent IPC only. No HTTP endpoint, startup bypass or response adapter.
// These extra probes use the exact already validated application pool.
process.on('message', label => {
  requests.run('policy:' + label, async () => {
    try {
      const pool = fromApp('./db');
      fromApp('./utils/runtimeSchema').assertReady(pool);
      const policy = await fromApp('./scripts/database/runtime-policy.cjs').verifyRuntime(pool);
      const { rows: [role] } = await pool.query(`SELECT current_user AS role, session_user AS login,
        has_schema_privilege(current_user,'public','CREATE') AS can_create,
        EXISTS(SELECT FROM pg_namespace WHERE nspname !~ '^pg_' AND has_schema_privilege(current_user,oid,'CREATE')) AS any_create`);
      process.send({ label, role, database: policy.database, readOnly: policy.read_only,
        transports: fromApp('./test/helpers/denyExternalProviders.cjs').attempts() });
    } catch (error) { process.send({ label, failure: error.code || error.name }); }
  });
});
