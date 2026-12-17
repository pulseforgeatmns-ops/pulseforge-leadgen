'use strict';

// No cron or HTTP route. Read the exact reviewed subject from standard input.
const { readFileSync } = require('node:fs');
const pool = require('../db');
const verification = require('../services/emmettContactVerification');

async function main() {
  const [mode, confirm, ...extra] = process.argv.slice(2);
  if (extra.length || !(mode === 'plan' && !confirm || mode === 'execute' && /^[a-f0-9]{64}$/.test(confirm || ''))) {
    throw Error('usage');
  }
  const { rows:[r] } = await pool.query(`SELECT current_database()='pulseforge_production'
    AND current_user='pulseforge_runtime' AND session_user=current_user AS ok`);
  if (!r.ok || process.env.PF_DB_RUNTIME_ROLE !== 'pulseforge_runtime' ||
      process.env.RENDER_SERVICE_ID !== 'srv-dbtgtp3bc2fs73f5ukr0') throw Error('scope');
  const subject = JSON.parse(readFileSync(0,'utf8'));
  const report = mode === 'plan' ? await verification.plan(pool,subject) :
    await verification.execute(pool,subject,confirm);
  console.log(JSON.stringify(report));
  if (mode === 'execute' && report.status !== 'verified') process.exitCode = 1;
}

main().catch(err => {
  const reason = /^[a-z0-9_]{1,80}$/.test(err.code || '') ? err.code : 'inspection_or_execution_failed';
  console.log(JSON.stringify({ status:'blocked', reason, retryAllowed:false }));
  process.exitCode = 1;
}).finally(() => pool.end());
