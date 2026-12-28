'use strict';

const assert = require('node:assert/strict');
const path = require('node:path');
const root = process.argv[2];
assert.equal(new URL(process.env.DATABASE_URL).hostname, '127.0.0.1');
const pool = require(path.join(root,'db'));
const { prepareRuntime } = require(path.join(root,'utils/runtimeSchema'));
const { ensureClientArchitecture } = require(path.join(root,'utils/clientContext'));
(async () => {
  await prepareRuntime(pool);
  const client = await pool.connect();
  const statements = [];
  try {
    await client.query('BEGIN READ ONLY');
    assert.equal((await client.query('SHOW transaction_read_only')).rows[0].transaction_read_only,'on');
    pool.query = (sql, ...args) => {
      statements.push(sql.trim().split(/\s+/,1)[0].toUpperCase());
      return client.query(sql,...args);
    };
    try {
      await ensureClientArchitecture(pool);
      console.log(JSON.stringify({outcome:'ok',statements}));
    } catch (error) {
      console.log(JSON.stringify({outcome:error.code || 'prerequisite_failed',statements}));
    }
  } finally {
    try { await client.query('ROLLBACK'); } finally { client.release(); }
  }
})().catch(error => {
  console.error(error.code || error.message);
  process.exitCode=1;
}).finally(()=>pool.end());
