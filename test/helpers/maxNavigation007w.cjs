'use strict';
require('./maxInvestigations007v.cjs');
const fs = require('node:fs');
const { Pool, Client } = require('pg');
const { AsyncLocalStorage } = require('node:async_hooks');
const requests = new AsyncLocalStorage();
const application = require('express').application;
const handle = application.handle;
application.handle = function (req, res, next) {
  return requests.run({ path: req.url.split('?')[0] }, () => handle.call(this, req, res, next));
};
const trace = process.env.PF_007W_SQL_TRACE;
if (!trace) throw new Error('Synthetic navigation SQL trace is required');
for (const type of [Pool, Client]) {
  const query = type.prototype.query;
  type.prototype.query = function (...args) {
    fs.appendFileSync(trace, JSON.stringify({ sql: String(args[0]?.text || args[0]),
      path: requests.getStore()?.path || null }) + '\n');
    return query.apply(this, args);
  };
}
