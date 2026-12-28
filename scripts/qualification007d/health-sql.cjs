'use strict';

const fs = require('node:fs');
const path = require('node:path');
const root = process.cwd();
const pool = require(path.join(root,'db'));
const query = pool.query;
pool.query = async function (statement,...args) {
  const stack = new Error().stack;
  const trace = process.env.PF_007D_SQL_TRACE;
  if (typeof statement === 'string' && /^\s*UPDATE clients\s/.test(statement) &&
      stack.includes('/utils/miraClientState.js:')) {
    const result = await query.call(this,statement,...args);
    fs.appendFileSync(trace+'.mira',JSON.stringify({
      stage:process.env.PF_007D_STAGE, rows:result.rowCount,
    })+'\n');
    return result;
  }
  if(statement!=='SELECT 1' || !stack.includes('/server.js:')) {
    return query.call(this,statement,...args);
  }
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
