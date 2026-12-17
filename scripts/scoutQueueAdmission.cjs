'use strict';

// Read-only subject lookup and preview. Approval requires an authenticated session.
const fs = require('node:fs');
const { hash, transaction } = require('../services/scoutBoundedAcquisitionBudget');
const P = require('../services/scoutQueueRecoveryPolicy');
const { operation, processAdmission } = require('../services/scoutQueueAdmission');

async function main(pool, args) {
  const [mode,key] = args;
  if (process.env.RENDER_SERVICE_ID !== 'srv-dbtgtp3bc2fs73f5ukr0' ||
      !/^[0-9a-f]{40}$/.test(process.env.RENDER_GIT_COMMIT || '') ||
      process.env.SCOUT_P0_QUEUE_ENABLED === 'true' ||
      !Object.entries(P.controls).every(([k,v])=>process.env[k]===v)) throw Error('scope');
  const result = await transaction(pool,async db=>{
    await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const {rows:[r]}=await db.query("SELECT current_database()='pulseforge_production' AND current_user='pulseforge_runtime' ok");
    if(!r.ok) throw Error('database');
    if(mode!=='--subject')return null;
    const ctx=await P.binding(db);
    const matches=(await P.candidates(db,ctx)).filter(({row})=>P.subjectKey(row.id)===key);
    if(args.length!==2 || matches.length!==1) throw Error('candidate');
    const {row}=matches[0];
    P.preliminary(row,ctx);
    return {applied:false,operation,...ctx.keys,candidateId:row.id,queueHash:hash(row),
      release:process.env.RENDER_GIT_COMMIT};
  });
  if(result)return result;
  if(args.length!==1 || mode!=='--plan')throw Error('mode');
  const packet=JSON.parse(fs.readFileSync(0,'utf8'));
  return processAdmission(pool,packet);
}
if(require.main===module) {
  const pool=require('../db');
  main(pool,process.argv.slice(2)).then(r=>console.log(JSON.stringify(r))).catch(e=>{
    console.log(JSON.stringify({blocked:e.code?.startsWith('scout_queue_') || e.code==='bounded_commit_uncertain'
      ? e.code : 'admission_failed'}));
    process.exitCode=1;
  }).finally(()=>pool.end());
}
