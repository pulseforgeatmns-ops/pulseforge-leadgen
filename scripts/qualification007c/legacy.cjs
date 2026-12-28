'use strict';
const assert = require('node:assert/strict');
const path = require('node:path');
const root = process.cwd();
const url = new URL(process.env.DATABASE_URL);
assert.equal(url.hostname,'127.0.0.1');
assert.equal(url.username,'fixture_owner');
const pool = require(path.join(root,'db'));
const { ensureClientArchitecture } = require(path.join(root,'utils/clientContext'));
const { enforceMiraClientState } = require(path.join(root,'utils/miraClientState'));
const read = async () => (await pool.query('SELECT id,active,enabled_agents,xmin::text AS version FROM clients WHERE id=2')).rows[0];
(async()=>{
  const before=await read();
  await ensureClientArchitecture();
  const afterBackfill=await read();
  assert(afterBackfill.enabled_agents.length>0);
  await enforceMiraClientState();
  const afterRetirement=await read();
  assert.equal(afterRetirement.active,false);
  assert.deepEqual(afterRetirement.enabled_agents,[]);
  assert.notEqual(afterBackfill.version,afterRetirement.version);
  console.log(JSON.stringify({before,afterBackfill,afterRetirement}));
})().catch(error=>{
  console.error(error.code||error.message);
  process.exitCode=1;
}).finally(()=>pool.end());
