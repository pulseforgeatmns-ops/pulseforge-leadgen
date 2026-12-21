'use strict';
// Operator-only. No scheduler, server route, or startup imports this file.
// preview --snapshot PATH --source-plan PATH --receipt PATH --server-address ADDRESS
// execute --authority PATH --snapshot PATH --source-plan PATH --receipt PATH
const fs=require('node:fs');
const { execFileSync }=require('node:child_process');
const { Pool }=require('pg');
const importer=require('../services/scoutCandidateMaturityImport');
const { resolveDeployedRevision }=require('../services/maxReliability/platformRevision');
function releaseRevision(env=process.env, git=execFileSync){
  const deployed=resolveDeployedRevision(env);
  let checkout=null;
  try{checkout=git('git',['rev-parse','HEAD'],{encoding:'utf8'}).trim();}catch{}
  if(deployed.ok){
    if(checkout && checkout!==deployed.revision)throw Error('import_release_revision_conflict');
    return deployed.revision;
  }
  if(deployed.reason==='revision_unavailable' && /^[a-f0-9]{40}$/.test(checkout||''))return checkout;
  throw Error('import_release_revision_unavailable');
}
function args(argv){
  const [mode,...rest]=argv,values={};
  if(!['preview','execute'].includes(mode)||rest.length%2)throw Error('import_invocation_invalid');
  for(let i=0;i<rest.length;i+=2){
    if(!/^--[a-z-]+$/.test(rest[i])||values[rest[i].slice(2)])throw Error('import_invocation_invalid');
    values[rest[i].slice(2)]=rest[i+1];
  }
  const keys=mode==='preview'?['snapshot','source-plan','receipt','server-address']:
    ['authority','snapshot','source-plan','receipt'];
  if(Object.keys(values).sort().join(',')!==keys.sort().join(','))throw Error('import_invocation_invalid');
  return {mode,values};
}
async function run(argv=process.argv.slice(2)){
  const {mode,values}=args(argv);
  if(!process.env.DATABASE_URL)throw Error('import_database_required');
  const revision=releaseRevision();
  const authority=mode==='execute'?JSON.parse(fs.readFileSync(values.authority,'utf8')):null;
  const context={releaseRevision:revision,serverAddress:mode==='execute'
    ? authority?.serverAddress:values['server-address']};
  const paths={snapshotPath:values.snapshot,sourcePlanPath:values['source-plan'],receiptPath:values.receipt};
  const pool=new Pool({connectionString:process.env.DATABASE_URL,max:1,connectionTimeoutMillis:5000});
  try{return mode==='preview'?await importer.previewProductionImport(pool,paths,context):
    await importer.executeProductionImport(pool,paths,context,authority);}
  finally{await pool.end();}
}
if(require.main===module)run().then(result=>console.log(JSON.stringify(result,null,2)))
  .catch(error=>{console.error(JSON.stringify({error:error.code||error.message}));process.exitCode=1;});
module.exports={args,releaseRevision,run};
