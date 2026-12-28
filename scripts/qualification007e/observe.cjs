'use strict';

const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
const root = process.cwd();
const output = process.env.PF_007E_EVIDENCE;

function record(entry) {
  fs.appendFileSync(output, JSON.stringify(entry) + '\n');
}

if (process.argv[1] === path.join(root, 'server.js')) {
  const startup = require(path.join(root, 'utils/clientsStartup'));
  const run = startup.runClientsStartup;
  startup.runClientsStartup = async (steps) => {
    const observe = method => (message, entry) => {
      record({ phase: entry.phase, outcome: entry.outcome, sqlstate: entry.sqlstate });
      console[method](message, entry);
    };
    const result = await run(steps, { log: observe('log'), error: observe('error') });
    record({ startup: result });
    return result;
  };
  const pool = require(path.join(root, 'db'));
  const query = pool.query;
  pool.query = function (statement, ...args) {
    const stack = new Error().stack;
    const clientArchitecture = stack.includes('/utils/clientContext.js:');
    if (statement === 'SELECT 1' && stack.includes('/server.js:')) {
      record({ healthQuery: true });
    }
    const pending = query.call(this, statement, ...args);
    if (!pending) return pending;
    return pending.catch(error => {
      if (clientArchitecture || stack.includes('/utils/ao')) record({
        failedStatement: typeof statement === 'string' ? statement.trim() : statement.text,
        sqlstate: error.code,
        message: error.message,
      });
      throw error;
    });
  };
} else {
  const childProcess = require('node:child_process');
  const spawn = childProcess.spawn;
  childProcess.spawn = function (command, args, options) {
    if (args?.at(-1) !== path.join(root, 'server.js')) return spawn.apply(this, arguments);
    return spawn.call(this, command, [
      '--require', path.join(__dirname, 'loopback.cjs'), '--require', __filename, args.at(-1),
    ], {
      ...options,
      env: { ...options.env, PF_007E_EVIDENCE: output },
    });
  };

  const http = require('node:http');
  const request = http.request;
  http.request = function (options, callback) {
    if (options?.path !== '/healthz') return request.apply(this, arguments);
    return request.call(this, options, response => {
      let body = '';
      response.on('data', chunk => { body += chunk; });
      response.on('end', () => record({ status: response.statusCode, body }));
      callback(response);
    });
  };

  const pg = require(path.join(root, 'node_modules/pg'));
  const query = pg.Pool.prototype.query;
  pg.Pool.prototype.query = function (statement, ...args) {
    const pending = query.call(this, statement, ...args);
    if (typeof statement !== 'string' || !statement.includes('CREATE TABLE operator_objectives')) return pending;
    return pending.then(result => inspectFixture.call(this, result));
  };

  async function inspectFixture(result) {
    const database = new URL(this.options.connectionString);
    assert.equal(database.hostname, '127.0.0.1');
    const fault = process.env.PF_007E_FAULT;
    if (fault) await require('./prerequisites.cjs')(this, query, fault, record);
    const { rows } = await query.call(this, `SELECT format_type(atttypid,atttypmod) AS type
      FROM pg_attribute WHERE attrelid='clients'::regclass AND attname='enabled_agents'`);
    record({ enabledAgentsType: rows[0].type });
    return result;
  }
}
