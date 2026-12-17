'use strict';

const { readFileSync } = require('node:fs');
const pool = require('../db');
const { productionService } = require('../services/governedOutbound');

async function main() {
  const [mode, release, confirmation, ...extra] = process.argv.slice(2);
  if (extra.length || !['plan','prepare','execute','receipt'].includes(mode) ||
      !/^[a-f0-9]{40}$/.test(release || '') || process.env.RENDER_GIT_COMMIT !== release ||
      process.env.RENDER_SERVICE_ID !== 'srv-dbtgtp3bc2fs73f5ukr0' ||
      process.env.PF_DB_RUNTIME_ROLE !== 'pulseforge_runtime' ||
      (['prepare','execute'].includes(mode) ? !/^[a-f0-9]{64}$/.test(confirmation || '') : !!confirmation)) {
    throw Error('scope');
  }
  const {rows:[r]}=await pool.query("SELECT current_database()='pulseforge_production' AND current_user='pulseforge_runtime' AND session_user=current_user AS ok");
  if (!r.ok) throw Error('scope');
  const request=mode==='receipt' ? null : JSON.parse(readFileSync(0,'utf8'));
  // Mission hydration needs the verified pool in this CLI process. A
  // standalone check-runtime process cannot initialize the local module.
  if (mode==='prepare' || mode==='execute') {
    const schema=require('../utils/runtimeSchema');
    await schema.prepareRuntime(pool);
    schema.assertReady(pool);
  }
  const result=await productionService(pool,{tenantId:'10'}).exactCanary(mode,request,confirmation);
  console.log(JSON.stringify(result));
  if (result?.halted || (mode==='execute' && !result?.accepted)) process.exitCode=1;
}
main().catch(error=>{
  console.log(JSON.stringify({ stopped:process.argv[2]==='execute'?'inspect_receipt':'preflight',
    code:/^[a-z0-9_]{1,75}$/i.test(error.code||'')?error.code:'unconfirmed',retryAllowed:false }));
  process.exitCode=1;
}).finally(()=>pool.end());
