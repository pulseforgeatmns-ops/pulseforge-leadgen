'use strict';

// No authority creation, row locks, schema initialization or transport.
const { inspect } = require('../services/scoutQueueRecoveryPolicy');
async function plan(pool) {
  const c = await pool.connect();
  try {
    await c.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await c.query("SET LOCAL statement_timeout='15s'; SET LOCAL lock_timeout='2s'; SET LOCAL transaction_timeout='90s'");
    const {rows:[r]} = await c.query(`SELECT now() observed, current_database() AS database,
      current_user AS login, current_setting('transaction_read_only') AS read_only`);
    if (r.database !== 'pulseforge_production' || r.login !== 'pulseforge_runtime' || r.read_only !== 'on' ||
      process.env.RENDER_SERVICE_ID !== 'srv-dbtgtp3bc2fs73f5ukr0' ||
      !/^[a-f0-9]{40}$/.test(process.env.RENDER_GIT_COMMIT || '')) throw Error('scope');
    return { ...r, release:process.env.RENDER_GIT_COMMIT, applied:false, ...await inspect(c) };
  } finally {
    try { await c.query('ROLLBACK'); } finally { c.release(); }
  }
}
if (require.main === module) {
  const pool = require('../db');
  plan(pool).then(r => console.log(JSON.stringify(r))).catch(e => {
    console.log(JSON.stringify({blocked:e.code?.startsWith('scout_queue_') ? e.code : 'inspection_failed'}));
    process.exitCode = 1;
  }).finally(()=>pool.end());
}
