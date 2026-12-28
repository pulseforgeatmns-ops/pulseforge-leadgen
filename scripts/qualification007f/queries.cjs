'use strict';

const { Client, Pool } = require('pg');
const http = require('node:http');
const { AsyncLocalStorage } = require('node:async_hooks');
const fs = require('node:fs');
const { createHash } = require('node:crypto');
const hash = input => createHash('sha256').update(String(input)).digest('hex');
const context = new AsyncLocalStorage();
const trace = process.env.PF_007F_SQL;
const tag = JSON.parse(process.env.PF_007F_TAG);
let nextRequest = 0;
let nextQuery = 0;
let nextConnection = 0;
const connections = new WeakMap();
const write = row => fs.appendFileSync(trace, JSON.stringify({
  ...tag, pid: process.pid, time: Date.now(), ...row,
}) + '\n');
const emit = http.Server.prototype.emit;
http.Server.prototype.emit = function (event, ...args) {
  if (event !== 'request') return emit.call(this, event, ...args);
  const [req, res] = args;
  const url = new URL(req.url, 'http://127.0.0.1');
  const request = { id: ++nextRequest, path: url.pathname, method: req.method,
    requestedTenant: url.searchParams.get('client_id') };
  write({ kind: 'request', request });
  const observe = completed => write({ kind:'response', request, completed, status:res.statusCode,
    actor:req.session?.user?.id ?? req.authenticatedUser?.id ?? null,
    tenant:req.session?.active_client_id ?? null, sid:req.sessionID ? hash(req.sessionID) : null });
  res.once('finish', () => observe(true));
  res.once('close', () => { if (!res.writableFinished) observe(false); });
  return context.run(request, () => emit.call(this, event, ...args));
};

const submissions = new WeakMap();
const poolQuery = Pool.prototype.query;
Pool.prototype.query = function (input, ...args) {
  const params = typeof input === 'object' ? input?.values : args[0];
  if (Array.isArray(params)) submissions.set(params, context.getStore() ?? null);
  return poolQuery.call(this,input,...args);
};
const query = Client.prototype.query;
Client.prototype.query = function (input, ...args) {
  const sql = typeof input === 'string' ? input : input?.text;
  if (!sql) return query.call(this, input, ...args);
  const params = typeof input === 'object' ? input.values : args[0];
  const first = sql.trim().replace(/\s+/g, ' ');
  const match = first.match(/^([A-Z]+)(?: INTO| FROM)?\s+((?:public\.)?[\w".]+)/i);
  const verb = match?.[1].toUpperCase();
  const ddl = /\b(?:CREATE|ALTER|DROP|GRANT|REVOKE|TRUNCATE)\s+(?:TABLE|INDEX|SCHEMA|SEQUENCE|ROLE|FUNCTION|TRIGGER|EXTENSION|TEMP)\b/i.test(first);
  const relation = match?.[2].replaceAll('"', '').replace(/^public\./, '') ?? null;
  const boundary = /^(BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE)\b/i.exec(first)?.[1].toUpperCase();
  if (!ddl && !boundary && !['INSERT','UPDATE','DELETE','TRUNCATE','MERGE'].includes(verb) &&
      first !== 'SELECT 1' && !/\b(?:nextval|setval)\s*\(/i.test(first)) {
    return query.call(this, input, ...args);
  }
  if (!connections.has(this)) connections.set(this, ++nextConnection);
  const request = Array.isArray(params) && submissions.has(params) ? submissions.get(params) : context.getStore() ?? null;
  const row = { kind:'sql', query: ++nextQuery, connection: connections.get(this),
    statement:hash(sql), backend:this.processID, verb:boundary || verb, relation:boundary ? null : relation,
    ddl, request, started:Date.now(), sequenceFunction:/\b(?:nextval|setval)\s*\(/i.test(first) };
  if (relation === 'session') {
    if (verb === 'INSERT') Object.assign(row, { sid:hash(params?.[2]), expires:params?.[1],
      actor:params?.[0]?.user?.id, tenant:params?.[0]?.active_client_id,
      sessionFields:Object.fromEntries(Object.entries(params?.[0] || {}).map(([key,value])=>[key,hash(JSON.stringify(value))])) });
    else if (verb === 'UPDATE') Object.assign(row, { sid:hash(params?.[1]), expires:params?.[0] });
    else if (verb === 'DELETE' && first.includes('WHERE sid = $1')) row.sid=hash(params?.[0]);
  }
  if (relation === 'users' && /SET last_login_at/i.test(first)) row.loginUser=params?.[0];
  if (relation === 'command_deck_domain_priority' && verb === 'INSERT') {
    row.tenant=params?.[0]; row.domain=params?.[1];
  }
  if (relation === 'discovery_profiles' && verb === 'INSERT') {
    row.seed=params?.[0];
  }
  const record = (error, result) => write({ ...row,
    rows: result?.rowCount ?? null, outcome: error?.code || (error ? 'error' : 'ok') });
  if (typeof args.at(-1) === 'function') {
    const callback=args.pop();
    return query.call(this, input, ...args, (error,result)=>{
      record(error,result); callback(error,result);
    });
  }
  const result=query.call(this,input,...args);
  if (result?.then) result.then(value=>record(null,value),error=>record(error));
  return result;
};
for (const method of ['log','error']) {
  const logger=console[method];
  console[method]=function(message, entry, ...rest) {
    if(message==='[clients] startup') write({kind:'phase', ...entry});
    if(String(message).includes('using in-memory')) write({kind:'fallback'});
    return logger.call(this,message,entry,...rest);
  };
}
