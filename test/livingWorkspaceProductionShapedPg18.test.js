'use strict';

const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const os=require('node:os');
const path=require('node:path');
const http=require('node:http');
const net=require('node:net');
const {fork,execFileSync}=require('node:child_process');
const {X509Certificate,randomUUID}=require('node:crypto');
const {Pool}=require('pg');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
const {emptyScope}=require('../services/livingWorkspaceAuthenticatedGateway');
const draft=require('../packages/living-workspace/GovernedDraftContract');
const {findValidExecutionApproval}=
  require('../packages/acquisition-mission/ExecutionApproval');

const root=path.join(__dirname,'..');
const migration=name=>fs.readFileSync(path.join(root,'migrations',name),'utf8');
const recipient='20000000-0000-4000-8000-000000000001';
const content={subject:'Synthetic operator introduction',greeting:'Hello Mara,',
  bodyBlocks:[{id:'one',text:'An exact authored paragraph.'}],
  signature:{closing:'Best,',senderName:'Alex'}};
const withRole=(url,role)=>url.replace('postgres@',`${role}@`);

function certs(t){
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'lw-004y-certs-'));
  t.after(()=>fs.rmSync(dir,{recursive:true,force:true}));
  const run=(...args)=>execFileSync('openssl',args,{cwd:dir,stdio:'ignore'});
  run('req','-x509','-newkey','rsa:2048','-nodes','-keyout','ca.key',
    '-out','ca.crt','-days','1','-subj','/CN=synthetic-004y-ca');
  fs.writeFileSync(path.join(dir,'server.ext'),'subjectAltName=DNS:gateway-ne5j\n');
  for(const [name,subject] of [['server','gateway-ne5j'],['caller','caller'],
    ['other','other']]){
    run('req','-newkey','rsa:2048','-nodes','-keyout',`${name}.key`,
      '-out',`${name}.csr`,'-subj',`/CN=${subject}`);
    run('x509','-req','-in',`${name}.csr`,'-CA','ca.crt','-CAkey','ca.key',
      '-CAcreateserial','-out',`${name}.crt`,'-days','1',
      ...(name==='server'?['-extfile','server.ext']:[]));
  }
  return {dir,ca:path.join(dir,'ca.crt'),serverKey:path.join(dir,'server.key'),
    serverCert:path.join(dir,'server.crt'),callerKey:path.join(dir,'caller.key'),
    callerCert:path.join(dir,'caller.crt'),otherKey:path.join(dir,'other.key'),
    otherCert:path.join(dir,'other.crt'),
    fingerprint:new X509Certificate(fs.readFileSync(path.join(dir,'caller.crt'))).fingerprint256};
}

async function freePort(){
  return new Promise((resolve,reject)=>{
    const server=net.createServer();server.on('error',reject);
    server.listen(0,'127.0.0.1',()=>{
      const port=server.address().port;server.close(()=>resolve(port));
    });
  });
}
function childMessage(child,predicate,timeout=5000){
  return new Promise((resolve,reject)=>{
    const timer=setTimeout(()=>finish(new Error('child_timeout')),timeout);
    const onMessage=value=>{if(predicate(value))finish(null,value);};
    const onExit=()=>finish(new Error('child_exited'));
    function finish(error,value){
      clearTimeout(timer);child.off('message',onMessage);child.off('exit',onExit);
      error?reject(error):resolve(value);
    }
    child.on('message',onMessage);child.once('exit',onExit);
  });
}
function child(file,env){
  const kind=file.includes('IssuerChild')?'issuer'
    :file.includes('GatewayChild')?'gateway':'app';
  const spawned=fork(path.join(__dirname,'helpers',file),[],{
    cwd:root,env:{...env,REHEARSAL_CHILD:kind},
    stdio:['ignore','pipe','pipe','ipc']});
  let output='';
  for(const stream of [spawned.stdout,spawned.stderr])
    stream.on('data',chunk=>{output=(output+chunk.toString()).slice(-2048);});
  spawned.output=()=>output;
  return spawned;
}
async function stopChild(proc){
  if(!proc || proc.exitCode!==null || proc.signalCode!==null)return;
  const exited=new Promise(resolve=>proc.once('exit',resolve));
  proc.kill('SIGTERM');
  await Promise.race([exited,new Promise(resolve=>setTimeout(resolve,3000))]);
  if(proc.exitCode===null && proc.signalCode===null){proc.kill('SIGKILL');await exited;}
}
async function post(base,route,body,cookie='',headers={}){
  const payload=JSON.stringify(body);
  return new Promise((resolve,reject)=>{
    const req=http.request(new URL(route,base),{method:'POST',timeout:5000,
      headers:{cookie,'content-type':'application/json',
        'content-length':Buffer.byteLength(payload),accept:'application/json',
        origin:'https://pulseforge.example',host:'pulseforge.example',
        'sec-fetch-site':'same-origin',...headers}},res=>{
      let data='';res.on('data',part=>data+=part);
      res.on('end',()=>{
        try{resolve({status:res.statusCode,body:JSON.parse(data),
          cookie:res.headers['set-cookie']?.[0]?.split(';')[0]});}
        catch(error){reject(error);}
      });
    });
    req.on('timeout',()=>req.destroy(new Error('request_timeout')));
    req.on('error',reject);req.end(payload);
  });
}
async function seed(db){
  await db.query(`CREATE TABLE "session"(sid varchar PRIMARY KEY,sess json NOT NULL,expire timestamp NOT NULL);
    CREATE TABLE clients(id integer PRIMARY KEY,active boolean NOT NULL,operator_switchable boolean NOT NULL);
    CREATE TABLE users(id integer PRIMARY KEY,client_id integer,role text,active boolean,
      email_verified boolean,password_change_required boolean,password_hash text);
    CREATE TABLE companies(id uuid PRIMARY KEY,client_id integer NOT NULL,domain text,website text);
    CREATE TABLE prospects(id uuid PRIMARY KEY,client_id integer NOT NULL,company_id uuid,
      email text,email_verified boolean,email_status text,do_not_contact boolean,
      is_synthetic boolean,enrichment_provenance jsonb,acquisition_metadata jsonb,
      ao_outreach_review_required boolean DEFAULT false);
    CREATE TABLE acquisition_missions(id text PRIMARY KEY,tenant_id text NOT NULL);
    INSERT INTO clients VALUES(10,true,true),(11,true,true);
    INSERT INTO users VALUES(1,null,'admin',true,true,false,'synthetic-hash'),
      (2,10,'manager',true,true,false,'synthetic-hash'),
      (3,10,'viewer',true,true,false,'synthetic-hash'),
      (4,10,'client',true,true,false,'synthetic-hash');
    INSERT INTO companies VALUES('10000000-0000-4000-8000-000000000001',10,
      'northgatebakery.com','https://northgatebakery.com');
    INSERT INTO acquisition_missions VALUES('m10','10');
    INSERT INTO prospects VALUES('${recipient}',10,
      '10000000-0000-4000-8000-000000000001',
      'mara@northgatebakery.com',true,'verified',false,false,
      '{"email":{"source":"existing_crm"}}'::jsonb,
      '{"contactResolution":{"finalState":"VERIFIED_FOUNDER_EMAIL","bestEmail":"mara@northgatebakery.com"}}'::jsonb,false);`);
}
async function applyAsOwner(db,name){
  const client=await db.connect();
  try{await client.query('SET ROLE lw_migration_owner');
    await client.query(migration(name));await client.query('RESET ROLE');}
  finally{client.release();}
}

test('004Y isolated application, issuer and gateway rehearsal on PostgreSQL 18.7',
  {timeout:120000},async t=>{
  const pg=await startDisposablePostgres('lw-004y-');
  const admin=new Pool({connectionString:pg.connectionString,max:5,
    connectionTimeoutMillis:5000});
  admin.on('error',()=>{});
  let issuer,gateway,app;
  const identities=[];
  t.after(async()=>{
    await Promise.all([stopChild(app),stopChild(gateway),stopChild(issuer)]);
    await Promise.all(identities.map(pool=>pool.end()));
    await admin.end();await pg.stop();
  });
  assert.match(pg.serverVersion,/^18\.7/);
  await seed(admin);
  await admin.query(migration('2026-12-14-living-workspace-governed-drafts.sql'));
  const early=await admin.connect();
  try{
    await assert.rejects(early.query(migration(
      '2026-12-15-living-workspace-gateway-authority.sql')),
    /living_workspace_gateway_role_missing/);
    await early.query('ROLLBACK');
  }finally{early.release();}
  await admin.query(`CREATE ROLE lw_migration_owner NOLOGIN;
    CREATE ROLE lw_gateway_runtime LOGIN;
    CREATE ROLE lw_app_runtime LOGIN;
    CREATE ROLE lw_gateway_key_admin LOGIN;
    CREATE ROLE lw_challenge_runtime LOGIN;
    GRANT lw_migration_owner TO postgres;
    GRANT CREATE ON SCHEMA public TO lw_migration_owner;
    GRANT SELECT ON clients,users,companies,prospects,acquisition_missions
      TO lw_migration_owner WITH GRANT OPTION;
    GRANT UPDATE ON companies,prospects,"session" TO lw_migration_owner;
    GRANT SELECT ON "session" TO lw_migration_owner;
    ALTER TABLE living_workspace_email_drafts OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_revisions OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_content_reviews OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_audit OWNER TO lw_migration_owner;`);
  for(const name of ['2026-12-15-living-workspace-gateway-authority.sql',
    '2026-12-16-living-workspace-gateway-session-snapshot.sql',
    '2026-12-17-living-workspace-review-challenges.sql'])
    await applyAsOwner(admin,name);
  const duplicate=await admin.connect();
  try{
    await duplicate.query('SET ROLE lw_migration_owner');
    await assert.rejects(duplicate.query(migration(
      '2026-12-17-living-workspace-review-challenges.sql')),
    /already exists/);
    await duplicate.query('ROLLBACK');
    await duplicate.query('RESET ROLE');
  }finally{duplicate.release();}
  await admin.query(`GRANT SELECT ON clients,users TO lw_app_runtime;
    GRANT SELECT,INSERT,UPDATE,DELETE ON "session" TO lw_app_runtime;`);
  const owner=(await admin.query(`SELECT DISTINCT pg_get_userbyid(relowner) AS owner
    FROM pg_class WHERE relname LIKE 'living_workspace_%' AND relkind='r'`))
    .rows.map(row=>row.owner);
  assert.deepEqual(owner,['lw_migration_owner']);
  for(const role of ['lw_app_runtime','lw_challenge_runtime','lw_gateway_runtime']){
    const pool=new Pool({connectionString:withRole(pg.connectionString,role),
      connectionTimeoutMillis:5000,max:2});identities.push(pool);
    pool.on('error',()=>{});
    assert.equal((await pool.query('SELECT current_user AS role')).rows[0].role,role);
    if(role!=='lw_gateway_runtime')
      await assert.rejects(pool.query('SELECT * FROM living_workspace_email_drafts'),
        /permission denied/);
    if(role!=='lw_challenge_runtime')
      await assert.rejects(pool.query('SELECT * FROM living_workspace_review_challenges'),
        /permission denied/);
  }
  const keyAdmin=new Pool({connectionString:withRole(pg.connectionString,
    'lw_gateway_key_admin'),connectionTimeoutMillis:5000});identities.push(keyAdmin);
  keyAdmin.on('error',()=>{});
  const c=certs(t);
  issuer=child('livingWorkspaceRehearsalIssuerChild.js',{NODE_ENV:'test'});
  const firstKey=(await childMessage(issuer,m=>m?.type==='ready')).publicKey;
  assert.equal(issuer.spawnargs.some(arg=>arg.includes('DATABASE_URL')),false);
  await keyAdmin.query(`INSERT INTO living_workspace_gateway_public_keys
    (kid,public_key_pem,state,not_before,signing_not_after,not_after)
    VALUES('rehearsal-v1',$1,'active',0,4102444800000,4102444800000)`,[firstKey]);
  const gatewayPort=await freePort();
  const gatewayEnv={NODE_ENV:'test',RENDER_SERVICE_TYPE:'pserv',
    LW_GATEWAY_ENABLED:'true',LW_GATEWAY_PRIVATE_SERVICE:'true',
    LW_GATEWAY_BIND_HOST:'0.0.0.0',LW_GATEWAY_BIND_PORT:String(gatewayPort),
    LW_GATEWAY_BOOTSTRAP_MODULE:path.join(__dirname,'helpers',
      'livingWorkspaceRehearsalGatewayBootstrap.js'),
    REHEARSAL_GATEWAY_DATABASE_URL:withRole(pg.connectionString,'lw_gateway_runtime'),
    REHEARSAL_SERVER_KEY_FILE:c.serverKey,REHEARSAL_SERVER_CERT_FILE:c.serverCert,
    REHEARSAL_CA_FILE:c.ca,REHEARSAL_CALLER_FINGERPRINT:c.fingerprint};
  const appEnv={NODE_ENV:'test',
    REHEARSAL_APP_DATABASE_URL:withRole(pg.connectionString,'lw_app_runtime'),
    REHEARSAL_CHALLENGE_DATABASE_URL:withRole(pg.connectionString,'lw_challenge_runtime'),
    REHEARSAL_GATEWAY_URL:`https://gateway-ne5j:${gatewayPort}/v1/governed-draft-operation`,
    REHEARSAL_CALLER_KEY_FILE:c.callerKey,
    REHEARSAL_CALLER_CERT_FILE:c.callerCert,
    REHEARSAL_CA_FILE:c.ca,REHEARSAL_KID:'rehearsal-v1'};
  async function startGateway(){
    gateway=child('livingWorkspaceRehearsalGatewayChild.js',gatewayEnv);
    const ready=await childMessage(gateway,m=>['ready','startup_refused'].includes(m?.type));
    assert.equal(ready.type,'ready',gateway.output());
    assert.equal(ready.port,gatewayPort);
  }
  let signId=0;
  async function relaySign(payload){
    if(!issuer || issuer.exitCode!==null || !issuer.connected)return null;
    const id=++signId;
    const reply=childMessage(issuer,m=>m?.id===id &&
      ['signature','refused'].includes(m?.type),1500);
    try{issuer.send({type:'sign',id,payload},()=>{});}
    catch{return null;}
    try{return await reply;}catch{return null;}
  }
  async function startApp(){
    app=child('livingWorkspaceRehearsalAppChild.js',appEnv);
    app.on('message',async message=>{
      if(message?.type!=='sign')return;
      const reply=await relaySign(message.payload);
      if(app?.connected)app.send(reply?.type==='signature'
        ?{type:'signature',id:message.id,value:reply.value}
        :{type:'refused',id:message.id},()=>{});
    });
    const ready=await childMessage(app,m=>m?.type==='ready');
    return `http://127.0.0.1:${ready.port}`;
  }
  const missingGateway=child('livingWorkspaceRehearsalGatewayChild.js',{
    ...gatewayEnv,REHEARSAL_GATEWAY_DATABASE_URL:''});
  assert.equal((await childMessage(missingGateway,m=>
    m?.type==='startup_refused')).type,'startup_refused');
  await stopChild(missingGateway);
  await startGateway();
  let base=await startApp();
  const login=async id=>{
    const response=await post(base,`/test-login/${id}`,{});
    assert.equal(response.status,200,JSON.stringify(response.body));
    return response.cookie;
  };
  let manager=await login(2);
  const send=(cookie,operation,scope,args)=>post(base,'/isolated-lw/operation',
    {operation,scope,...(args?{args}:{})},cookie);
  async function readyDraft(cookie,tag){
    const artifactId=`lwd:${randomUUID()}`;
    assert.equal((await send(cookie,'createDraft',emptyScope({artifactId,
      idempotencyKey:`create-${tag}`}))).body.ok,true);
    const appended=await send(cookie,'appendRevision',emptyScope({artifactId,
      contentDigest:draft.contentDigest(content),recipientRef:recipient,
      idempotencyKey:`append-${tag}`}),{content});
    assert.equal(appended.body.ok,true,JSON.stringify(appended.body));
    return {artifactId,revision:appended.body.revision};
  }
  const fresh=await readyDraft(manager,'initial');
  assert.equal((await send(manager,'getReadiness',emptyScope({
    artifactId:fresh.artifactId}))).body.readiness.state,'ready_for_content_review');
  const viewer=await login(3),client=await login(4),adminCookie=await login(1);
  for(const cookie of [viewer,client])
    assert.equal((await send(cookie,'getDraft',emptyScope({
      artifactId:fresh.artifactId}))).body.ok,false);
  assert.equal((await send(adminCookie,'getDraft',emptyScope({
    artifactId:fresh.artifactId}))).body.ok,true);
  const challenge=await post(base,'/isolated-lw/review-challenge',
    {artifactId:fresh.artifactId},manager);
  assert.equal(challenge.status,200,JSON.stringify(challenge.body));
  const approval={challengeId:challenge.body.challengeId,
    csrfToken:challenge.body.csrfToken,action:'approve_content_review'};
  assert.equal((await post(base,'/isolated-lw/review-confirm',approval,manager,
    {origin:'https://evil.example'})).body.ok,false);
  // Invalid origin consumes the challenge; a fresh explicit ceremony is needed.
  const second=await post(base,'/isolated-lw/review-challenge',
    {artifactId:fresh.artifactId},manager);
  const confirmed=await post(base,'/isolated-lw/review-confirm',{
    challengeId:second.body.challengeId,csrfToken:second.body.csrfToken,
    action:'approve_content_review'},manager);
  assert.equal(confirmed.body.ok,true,JSON.stringify(confirmed.body));
  assert.equal(confirmed.body.receipt.authorityScope,'content_review_only');
  assert.equal(confirmed.body.receipt.sendAuthority,false);
  assert.equal(findValidExecutionApproval([{
    kind:'content_review',payload:confirmed.body.receipt}],'m10'),null);
  assert.equal((await admin.query(`SELECT count(*)::int AS n FROM living_workspace_email_content_reviews
    WHERE tenant_id=10 AND artifact_id=$1`,[fresh.artifactId])).rows[0].n,1);
  assert.equal((await admin.query(`SELECT count(*)::int AS n FROM living_workspace_gateway_audit
    WHERE artifact_id=$1 AND operation='submitContentReview'`,[fresh.artifactId])).rows[0].n,1);
  assert.equal((await admin.query(`SELECT outcome FROM living_workspace_review_challenges
    WHERE challenge_id=$1`,[second.body.challengeId])).rows[0].outcome,'gateway_committed');
  assert.equal((await post(base,'/isolated-lw/review-confirm',{
    challengeId:second.body.challengeId,csrfToken:second.body.csrfToken,
    action:'approve_content_review'},manager)).body.ok,false);
  const rollbackArtifact=`lwd:${randomUUID()}`;
  await admin.query('REVOKE INSERT ON living_workspace_gateway_audit FROM lw_gateway_runtime');
  try{
    assert.equal((await send(manager,'createDraft',emptyScope({
      artifactId:rollbackArtifact,idempotencyKey:'audit-failure'}))).body.ok,false);
    assert.equal((await admin.query(`SELECT count(*)::int AS n FROM living_workspace_email_drafts
      WHERE id=$1`,[rollbackArtifact])).rows[0].n,0);
  }finally{
    await admin.query('GRANT INSERT ON living_workspace_gateway_audit TO lw_gateway_runtime');
  }
  assert.equal((await send(manager,'createDraft',emptyScope({
    artifactId:rollbackArtifact,idempotencyKey:'audit-recovery'}))).body.ok,true);
  const logoutDraft=await readyDraft(manager,'logout');
  const logoutChallenge=await post(base,'/isolated-lw/review-challenge',
    {artifactId:logoutDraft.artifactId},manager);
  assert.equal((await post(base,'/test-logout',{},manager)).body.ok,true);
  assert.equal((await admin.query(`SELECT outcome FROM living_workspace_review_challenges
    WHERE challenge_id=$1`,[logoutChallenge.body.challengeId])).rows[0].outcome,
    'invalidated_session');
  manager=await login(2);
  const switched=await readyDraft(manager,'tenant-switch');
  const switchChallenge=await post(base,'/isolated-lw/review-challenge',
    {artifactId:switched.artifactId},manager);
  assert.equal((await post(base,'/test-switch',{},manager)).body.ok,true);
  assert.equal((await admin.query(`SELECT outcome FROM living_workspace_review_challenges
    WHERE challenge_id=$1`,[switchChallenge.body.challengeId])).rows[0].outcome,
    'invalidated_tenant');
  manager=await login(2);
  const demoted=await readyDraft(manager,'role-change');
  const roleChallenge=await post(base,'/isolated-lw/review-challenge',
    {artifactId:demoted.artifactId},manager);
  await admin.query("UPDATE users SET role='viewer' WHERE id=2");
  assert.notEqual((await post(base,'/isolated-lw/review-confirm',{
    challengeId:roleChallenge.body.challengeId,
    csrfToken:roleChallenge.body.csrfToken,
    action:'approve_content_review'},manager)).body.ok,true);
  await admin.query("UPDATE users SET role='manager' WHERE id=2");
  manager=await login(2);
  const inactive=await readyDraft(manager,'deactivation');
  const inactiveChallenge=await post(base,'/isolated-lw/review-challenge',
    {artifactId:inactive.artifactId},manager);
  await admin.query('UPDATE users SET active=false WHERE id=2');
  assert.notEqual((await post(base,'/isolated-lw/review-confirm',{
    challengeId:inactiveChallenge.body.challengeId,
    csrfToken:inactiveChallenge.body.csrfToken,
    action:'approve_content_review'},manager)).body.ok,true);
  await admin.query('UPDATE users SET active=true WHERE id=2');
  manager=await login(2);
  const expiring=await readyDraft(manager,'session-expiry');
  const expiryChallenge=await post(base,'/isolated-lw/review-challenge',
    {artifactId:expiring.artifactId},manager);
  const sid=decodeURIComponent(manager.split('=')[1]).slice(2).split('.')[0];
  await admin.query(`UPDATE "session" SET expire=clock_timestamp()-interval '1 second'
    WHERE sid=$1`,[sid]);
  assert.notEqual((await post(base,'/isolated-lw/review-confirm',{
    challengeId:expiryChallenge.body.challengeId,
    csrfToken:expiryChallenge.body.csrfToken,
    action:'approve_content_review'},manager)).body.ok,true);
  manager=await login(2);
  const restart=await readyDraft(manager,'app-restart');
  const persistent=await post(base,'/isolated-lw/review-challenge',
    {artifactId:restart.artifactId},manager);
  await stopChild(app);base=await startApp();
  assert.equal((await post(base,'/isolated-lw/review-confirm',{
    challengeId:persistent.body.challengeId,csrfToken:persistent.body.csrfToken,
    action:'approve_content_review'},manager)).body.ok,true);
  const concurrent=await readyDraft(manager,'concurrent');
  const oneUse=await post(base,'/isolated-lw/review-challenge',
    {artifactId:concurrent.artifactId},manager);
  const body={challengeId:oneUse.body.challengeId,csrfToken:oneUse.body.csrfToken,
    action:'approve_content_review'};
  const results=await Promise.all([post(base,'/isolated-lw/review-confirm',body,manager),
    post(base,'/isolated-lw/review-confirm',body,manager)]);
  assert.deepEqual(results.map(x=>x.body.ok).sort(),[false,true]);
  const outage=await readyDraft(manager,'gateway-outage');
  await stopChild(gateway);
  assert.equal((await send(manager,'getDraft',emptyScope({
    artifactId:outage.artifactId}))).body.ok,false);
  await startGateway();
  assert.equal((await send(manager,'getDraft',emptyScope({
    artifactId:outage.artifactId}))).body.ok,true);
  execFileSync('pg_ctl',['-D',pg.dataDirectory,'-m','immediate','-w','stop'],
    {stdio:'ignore'});
  const refusedDuringDbOutage=await post(base,'/isolated-lw/operation',{
    operation:'getDraft',scope:emptyScope({artifactId:outage.artifactId})},manager)
    .then(response=>response.body.ok!==true,()=>true);
  assert.equal(refusedDuringDbOutage,true);
  execFileSync('pg_ctl',['-D',pg.dataDirectory,'-l',pg.logFile,
    '-o',`-p ${pg.port} -h 127.0.0.1 -k ${pg.socketDirectory}`,
    '-w','start'],{stdio:'ignore'});
  assert.equal((await admin.query('SELECT 1 AS recovered')).rows[0].recovered,1);
  assert.equal((await send(manager,'getDraft',emptyScope({
    artifactId:outage.artifactId}))).body.ok,true);
  const signerOutage=await readyDraft(manager,'issuer-outage');
  const outageChallenge=await post(base,'/isolated-lw/review-challenge',
    {artifactId:signerOutage.artifactId},manager);
  await stopChild(issuer);
  assert.equal((await post(base,'/isolated-lw/review-confirm',{
    challengeId:outageChallenge.body.challengeId,
    csrfToken:outageChallenge.body.csrfToken,
    action:'approve_content_review'},manager)).body.ok,false);
  assert.equal((await admin.query(`SELECT count(*)::int AS n FROM living_workspace_email_content_reviews
    WHERE artifact_id=$1`,[signerOutage.artifactId])).rows[0].n,0);
  assert.equal((await admin.query(`SELECT outcome FROM living_workspace_review_challenges
    WHERE challenge_id=$1`,[outageChallenge.body.challengeId])).rows[0].outcome,
    'issuer_refused');
  assert.equal(appEnv.REHEARSAL_GATEWAY_DATABASE_URL,undefined);
  assert.equal(gatewayEnv.REHEARSAL_CHALLENGE_DATABASE_URL,undefined);
  assert.equal(appEnv.REHEARSAL_SIGNING_PRIVATE_KEY,undefined);
  assert.equal(gatewayEnv.REHEARSAL_SIGNING_PRIVATE_KEY,undefined);
  assert.equal((await admin.query(`SELECT count(*)::int AS n FROM living_workspace_gateway_claims
    WHERE operation='submitContentReview' AND artifact_id=$1`,
  [signerOutage.artifactId])).rows[0].n,0);
  issuer=child('livingWorkspaceRehearsalIssuerChild.js',{NODE_ENV:'test'});
  const rotatedPublic=(await childMessage(issuer,m=>m?.type==='ready')).publicKey;
  await keyAdmin.query(`INSERT INTO living_workspace_gateway_public_keys
    (kid,public_key_pem,state,not_before,signing_not_after,not_after)
    VALUES('rehearsal-v2',$1,'active',0,4102444800000,4102444800000)`,
  [rotatedPublic]);
  await keyAdmin.query(`UPDATE living_workspace_gateway_public_keys
    SET state='verify_only' WHERE kid='rehearsal-v1'`);
  appEnv.REHEARSAL_KID='rehearsal-v2';
  await stopChild(app);base=await startApp();
  const rotated=await readyDraft(manager,'rotated-key');
  await keyAdmin.query(`UPDATE living_workspace_gateway_public_keys
    SET state='revoked' WHERE kid='rehearsal-v2'`);
  assert.equal((await send(manager,'getDraft',emptyScope({
    artifactId:rotated.artifactId}))).body.ok,false);
  const rollback=await admin.connect();
  try{
    await rollback.query('SET ROLE lw_migration_owner');
    await assert.rejects(rollback.query(migration(
      '2026-12-17-living-workspace-review-challenges.rollback.sql')),
    /living_workspace_challenge_history_exists/);
    await rollback.query('ROLLBACK');
    await rollback.query('RESET ROLE');
  }finally{rollback.release();}
});
