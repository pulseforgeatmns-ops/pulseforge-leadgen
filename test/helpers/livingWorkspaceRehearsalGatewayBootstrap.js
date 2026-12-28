'use strict';

// Test-only bootstrap. It receives synthetic files and a dedicated disposable
// PostgreSQL role from the isolated harness, never from the ordinary app pool.
const fs=require('node:fs');
const {Pool}=require('pg');
const {createExpressSessionAuthority}=
  require('../../services/livingWorkspaceExpressSessionAuthority');

async function createGatewayDependencies(){
  if(!/^postgresql:\/\/lw_gateway_runtime@127\.0\.0\.1:\d+\/postgres$/.test(
    process.env.REHEARSAL_GATEWAY_DATABASE_URL||''))
    throw new Error('rehearsal_gateway_identity_required');
  const pool=new Pool({connectionString:process.env.REHEARSAL_GATEWAY_DATABASE_URL,
    max:4,connectionTimeoutMillis:5000});
  pool.on('error',()=>{}); // isolated restart rehearsal; no credential logging
  try{
    const role=(await pool.query('SELECT current_user AS role')).rows[0]?.role;
    if(role!=='lw_gateway_runtime')throw new Error('rehearsal_gateway_role_mismatch');
  }catch(error){await pool.end();throw error;}
  const authority=createExpressSessionAuthority({
    sessionStore:{get(){}},identityPool:pool});
  const read=name=>fs.readFileSync(process.env[name]);
  return {pool,sessionAuthority:authority,
    tls:{key:read('REHEARSAL_SERVER_KEY_FILE'),
      cert:read('REHEARSAL_SERVER_CERT_FILE'),ca:read('REHEARSAL_CA_FILE')},
    fingerprints:[process.env.REHEARSAL_CALLER_FINGERPRINT],
    logger:()=>{}};
}
module.exports={createGatewayDependencies};
