'use strict';
const fs = require('node:fs');
const { Client, Pool } = require('pg');
const { AsyncLocalStorage } = require('node:async_hooks');
const { createHash } = require('node:crypto');
const calls = new AsyncLocalStorage();
const poolQuery = Pool.prototype.query;
function caller() {
  return new Error().stack.split('\n').slice(2, 18)
    .filter(line => /\/(services|routes|utils|packages|middleware|node_modules\/connect-pg-simple)\/|\/server\.js:/.test(line))
    .map(line => line.replace(/^.*?\/(services|routes|utils|packages|middleware|node_modules)\//, '$1/'));
}
const query = Client.prototype.query;
const trace = process.env.PF_006Z_TRACE;
const stageFile = process.env.PF_006Z_STAGE;
let connection = 0;
const connections = new WeakMap();
if (trace) Pool.prototype.query = function (...args) {
  return calls.run(caller(), () => poolQuery.apply(this,args));
};
if (trace) Client.prototype.query = function (statement, ...args) {
  const sql = typeof statement === 'string' ? statement : statement.text;
  const match = sql.match(/\b(INSERT INTO|UPDATE|DELETE FROM|TRUNCATE|CREATE|ALTER|DROP)\s+([\w."]+)/i);
  const boundary = sql.trim().match(/^(BEGIN|COMMIT|ROLLBACK)\b/i);
  if (!match && !boundary) return query.call(this, statement, ...args);
  if (!connections.has(this)) connections.set(this, ++connection);
  const stack = [...new Set([...(calls.getStore() || []), ...caller()])];
  const entry = {
    stage: fs.readFileSync(stageFile, 'utf8'), pid: process.pid, connection: connections.get(this),
    verb: (match || boundary)[1].toUpperCase(), statementDigest: createHash('sha256').update(sql).digest('hex'),
    relation: match?.[2].replaceAll('"', '') || null, stack,
  };
  if (entry.relation === 'command_deck_domain_priority' && entry.verb === 'INSERT INTO') {
    entry.tenant = args[0]?.[0];
    entry.domain = args[0]?.[1];
  }
  const record = (error, result) => fs.appendFileSync(trace, JSON.stringify({
    ...entry, outcome: error ? error.code || 'error' : 'ok', rows: result?.rowCount ?? null,
  }) + '\n');
  if (typeof args.at(-1) === 'function') {
    const callback = args.pop();
    return query.call(this, statement, ...args, (err, res) => {
      record(err, res);
      callback(err, res);
    });
  }
  return query.call(this, statement, ...args).then(result => (record(null, result), result),
    error => { record(error); throw error; });
};
