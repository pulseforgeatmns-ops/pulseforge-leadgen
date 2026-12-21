'use strict';

const fs = require('node:fs');
const path = require('node:path');
const root = process.cwd();
const pool = require(path.join(root,'db'));
const query = pool.query;
pool.query = async function (statement,...args) {
  if(statement!=='SELECT 1' || !new Error().stack.includes('/server.js:')) {
    return query.call(this,statement,...args);
  }
  const trace = process.env.PF_007D_SQL_TRACE;
  const fault = fs.existsSync(process.env.PF_007D_HEALTH_FAULT);
  try {
    const result = await query.call(this,fault?'SELECT 1/0':statement,...args);
    fs.appendFileSync(trace,JSON.stringify({stage:process.env.PF_007D_STAGE, outcome:'ok'})+'\n');
    return result;
  } catch (error) {
    fs.appendFileSync(trace,JSON.stringify({stage:process.env.PF_007D_STAGE, outcome:error.code||'error'})+'\n');
    throw error;
  }
};
