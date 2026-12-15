'use strict';

const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const http = require('node:http');
const express = require('express');
const session = require('express-session');
const PgStore = require('connect-pg-simple')(session);
const {Pool} = require('pg');
const {execFileSync} = require('node:child_process');
const {generateKeyPairSync,sign,X509Certificate,randomUUID} = require('node:crypto');
const {startDisposablePostgres} = require('./helpers/disposablePostgres');
const {credentialTag,createSessionAccountGuard} = require('../utils/sessionLifecycle');
const {requireAuth} = require('../middleware/auth');
const {createExpressSessionAuthority} = require('../services/livingWorkspaceExpressSessionAuthority');
const {sessionHash} = require('../services/livingWorkspaceExpressSessionAuthority');
const {createGatewayClient} = require('../services/livingWorkspaceGatewayClient');
const {createGovernedDraftIssuer} = require('../services/livingWorkspaceGovernedDraftIssuer');
const {createAuthenticatedGatewayIntegration,emptyScope} = require('../services/livingWorkspaceAuthenticatedGateway');
const {createLivingWorkspaceGatewayIsolatedRouter} = require('../routes/livingWorkspaceGatewayIsolated');
const {createGatewayServer} = require('../standalone/living-workspace-authorization-gateway/server');
const {readCanonicalCrmEvidence} = require('../services/livingWorkspaceGovernedDraftService');
const draft = require('../packages/living-workspace/GovernedDraftContract');
const issuerEvidence = require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');
const {findValidExecutionApproval} = require('../packages/acquisition-mission/ExecutionApproval');

const root=path.join(__dirname,'..');
const GOOD='20000000-0000-4000-8000-000000000001';
const content={subject:'Operator introduction',greeting:'Hello Mara,',
  bodyBlocks:[{id:'one',text:'An exact authored paragraph.'}],
  signature:{closing:'Best,',senderName:'Alex'}};
const evidenceDigest = value => require('node:crypto').createHash('sha256')
  .update(draft.canonicalJson({domain:'living_workspace_recipient_evidence.v1',evidence:value}))
  .digest('hex');

function certs(t) {
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'lw-004s-certs-'));
  t.after(()=>fs.rmSync(dir,{recursive:true,force:true}));
  const run=(...args)=>execFileSync('openssl',args,{cwd:dir,stdio:'ignore'});
  run('req','-x509','-newkey','rsa:2048','-nodes','-keyout','ca.key',
    '-out','ca.crt','-days','1','-subj','/CN=synthetic-ca');
  for(const name of ['server','caller','other']){
    run('req','-newkey','rsa:2048','-nodes','-keyout',`${name}.key`,
      '-out',`${name}.csr`,'-subj',`/CN=${name==='server'?'localhost':name}`);
    run('x509','-req','-in',`${name}.csr`,'-CA','ca.crt','-CAkey','ca.key',
      '-CAcreateserial','-out',`${name}.crt`,'-days','1');
  }
  const file=name=>fs.readFileSync(path.join(dir,name));
  return {ca:file('ca.crt'),serverKey:file('server.key'),serverCert:file('server.crt'),
    clientKey:file('caller.key'),clientCert:file('caller.crt'),
    otherKey:file('other.key'),otherCert:file('other.crt'),
    fingerprint:new X509Certificate(file('caller.crt')).fingerprint256};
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
      (4,10,'client',true,true,false,'synthetic-hash'),
      (5,11,'manager',true,true,false,'synthetic-hash');
    INSERT INTO companies VALUES('10000000-0000-4000-8000-000000000001',10,
      'northgatebakery.com','https://northgatebakery.com');
    INSERT INTO acquisition_missions VALUES('m10','10');
    INSERT INTO prospects VALUES('${GOOD}',10,'10000000-0000-4000-8000-000000000001',
      'mara@northgatebakery.com',true,'verified',false,false,
      '{"email":{"source":"existing_crm"}}'::jsonb,
      '{"contactResolution":{"finalState":"VERIFIED_FOUNDER_EMAIL","bestEmail":"mara@northgatebakery.com"}}'::jsonb,false);`);
}
async function post(base,pathName,body,cookie,headers={}){
  const url=new URL(pathName,base);const payload=JSON.stringify(body);
  return new Promise((resolve,reject)=>{
    const req=http.request(url,{method:'POST',headers:{cookie:cookie||'',
      'content-type':'application/json','content-length':Buffer.byteLength(payload),
      accept:'application/json',
      origin:'https://pulseforge.example',host:'pulseforge.example',
      'sec-fetch-site':'same-origin',...headers}},res=>{
      let text='';res.on('data',chunk=>text+=chunk);
      res.on('end',()=>{
        try{resolve({status:res.statusCode,body:JSON.parse(text),
          cookie:res.headers['set-cookie']?.[0]?.split(';')[0]});}
        catch(error){reject(error);}
      });
    });req.on('error',reject);req.end(payload);
  });
}

test('004S authenticated Express to mTLS gateway, disposable PostgreSQL 18.7',
  {timeout:90000},async t=>{
  const instance=await startDisposablePostgres('lw-004s-');
  const admin=new Pool({connectionString:instance.connectionString,max:8});
  let runtime,gatewayPool,appServer,gatewayServer,store;
  t.after(async()=>{
    if(appServer)await new Promise(resolve=>appServer.close(resolve));
    if(gatewayServer)await new Promise(resolve=>gatewayServer.close(resolve));
    store?.close();await Promise.all([admin.end(),runtime?.end(),gatewayPool?.end()]);
    await instance.stop();
  });
  assert.match((await admin.query('SHOW server_version')).rows[0].server_version,/^18\.7/);
  await seed(admin);
  await admin.query(fs.readFileSync(path.join(root,
    'migrations/2026-12-14-living-workspace-governed-drafts.sql'),'utf8'));
  await admin.query(`CREATE ROLE lw_migration_owner NOLOGIN; CREATE ROLE lw_gateway_runtime LOGIN;
    CREATE ROLE lw_app_runtime LOGIN; CREATE ROLE lw_gateway_key_admin LOGIN;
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
  const owner=await admin.connect();
  try{
    await owner.query('SET ROLE lw_migration_owner');
    for(const filename of ['2026-12-15-living-workspace-gateway-authority.sql',
      '2026-12-16-living-workspace-gateway-session-snapshot.sql'])
      await owner.query(fs.readFileSync(path.join(root,'migrations',filename),'utf8'));
    await owner.query('RESET ROLE');
  }finally{owner.release();}
  runtime=new Pool({connectionString:instance.connectionString.replace('postgres@','lw_app_runtime@')});
  gatewayPool=new Pool({connectionString:instance.connectionString.replace('postgres@','lw_gateway_runtime@'),
    connectionTimeoutMillis:5000,max:8});
  const pair=generateKeyPairSync('ed25519');
  const pub=pair.publicKey.export({type:'spki',format:'pem'});
  const keyAdmin=new Pool({connectionString:instance.connectionString.replace('postgres@','lw_gateway_key_admin@')});
  await keyAdmin.query(`INSERT INTO living_workspace_gateway_public_keys
    (kid,public_key_pem,state,not_before,signing_not_after,not_after)
    VALUES('ephemeral-004s',$1,'active',0,4102444800000,4102444800000)`,[pub]);
  await keyAdmin.end();
  store=new PgStore({pool:admin,tableName:'session',pruneSessionInterval:false,
    createTableIfMissing:false});
  const authority=createExpressSessionAuthority({sessionStore:store,identityPool:admin});
  const keys=certs(t);
  gatewayServer=createGatewayServer({tls:{key:keys.serverKey,cert:keys.serverCert,ca:keys.ca},
    pool:gatewayPool,fingerprints:[keys.fingerprint],sessionAuthority:authority,enabled:true});
  await new Promise(resolve=>gatewayServer.listen(0,'127.0.0.1',resolve));
  const endpoint=`https://127.0.0.1:${gatewayServer.address().port}/v1/governed-draft-operation`;
  const client=createGatewayClient({enabled:true,url:endpoint,
    tls:{key:keys.clientKey,cert:keys.clientCert,ca:keys.ca,servername:'localhost'}});
  let signerAvailable=true;
  const signer={currentKey:async()=>signerAvailable
    ?{kid:'ephemeral-004s',state:'active',notBefore:0,
      signingNotAfter:4102444800000,notAfter:4102444800000}:null,
  sign:async({message})=>{
    if(!signerAvailable)throw new Error('unavailable');
    return sign(null,message,pair.privateKey);
  }};
  const challenges=new Map();
  const challengeStore={put:async(id,value)=>{challenges.set(id,value);},
    take:async id=>{const value=challenges.get(id);challenges.delete(id);return value;}};
  let now=Date.now();
  const integration=createAuthenticatedGatewayIntegration({authority,gatewayClient:client,
    signer,challengeStore,canonicalOrigin:'https://pulseforge.example',clock:()=>now});
  const app=express();app.use(express.json({limit:'16kb'}));
  app.use(session({store,secret:'synthetic-session-secret',resave:false,
    saveUninitialized:false,cookie:{maxAge:86400000}}));
  app.use(createSessionAccountGuard({pool:admin,intervalMs:0}));
  app.post('/test-login/:id',async(req,res)=>{
    const row=(await admin.query('SELECT * FROM users WHERE id=$1',[Number(req.params.id)])).rows[0];
    if(!row)return res.status(404).json({ok:false});
    req.session.regenerate(error=>{
      if(error)return res.status(500).json({ok:false});
      req.session.user={id:row.id,role:row.role,client_id:row.client_id,
        email_verified:row.email_verified,password_change_required:false};
      req.session.authenticated=true;
      req.session.active_client_id=row.client_id || 10;
      req.session.credentialTag=credentialTag(row.id,row.password_hash);
      req.session.save(error=>res.status(error?500:200).json({ok:!error}));
    });
  });
  app.use('/isolated-lw',createLivingWorkspaceGatewayIsolatedRouter({Router:express.Router,
    requireAuth,integration}));
  appServer=app.listen(0,'127.0.0.1');
  await new Promise(resolve=>appServer.once('listening',resolve));
  const base=`http://127.0.0.1:${appServer.address().port}`;
  const login=async id=>{
    const response=await post(base,`/test-login/${id}`,{},'');
    assert.equal(response.status,200,JSON.stringify(response.body));
    return response.cookie;
  };
  const manager=await login(2);
  const send=(cookie,operation,scope,args)=>post(base,'/isolated-lw/operation',
    {operation,scope,...(args?{args}:{})},cookie);
  const id=`lwd:${randomUUID()}`;
  const created=await send(manager,'createDraft',emptyScope({artifactId:id,
    idempotencyKey:'create-004s'}));
  assert.equal(created.body.ok,true,JSON.stringify(created));
  const appended=await send(manager,'appendRevision',emptyScope({artifactId:id,
    contentDigest:draft.contentDigest(content),recipientRef:GOOD,
    idempotencyKey:'append-004s'}),{content});
  assert.equal(appended.body.ok,true,JSON.stringify(appended));
  const rev=appended.body.revision;
  await t.test('all operations use authenticated session and preserve draft semantics',async()=>{
    assert.equal((await send(manager,'getDraft',emptyScope({artifactId:id}))).body.revision.id,rev.id);
    assert.equal((await send(manager,'listDrafts',emptyScope({pageLimit:10}))).body.artifacts.length,1);
    assert.equal((await send(manager,'getReadiness',emptyScope({artifactId:id}))).body.readiness.state,
      'ready_for_content_review');
    assert.equal((await send(manager,'listRevisions',emptyScope({artifactId:id,pageLimit:10}))).body.revisions.length,1);
    const challenge=await post(base,'/isolated-lw/review-challenge',{artifactId:id},manager);
    assert.equal(challenge.status,200,JSON.stringify(challenge.body));
    const confirmed=await post(base,'/isolated-lw/review-confirm',{
      challengeId:challenge.body.challengeId,csrfToken:challenge.body.csrfToken,
      action:'approve_content_review'},manager);
    assert.equal(confirmed.body.ok,true,JSON.stringify(confirmed));
    assert.equal(confirmed.body.receipt.authorityScope,'content_review_only');
    assert.equal(confirmed.body.receipt.sendAuthority,false);
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:challenge.body.challengeId,csrfToken:challenge.body.csrfToken,
      action:'approve_content_review'},manager)).body.ok,false);
    assert.equal(findValidExecutionApproval([{kind:'content_review',payload:confirmed.body.receipt}],
      'm10'),null);
    assert.equal((await send(manager,'listContentReviews',emptyScope({artifactId:id,
      pageLimit:10}))).body.reviews.length,1);
    assert.equal((await send(manager,'getReadiness',emptyScope({artifactId:id}))).body.readiness.state,
      'content_review_approved');
  });
  await t.test('role, tenant, forged fields and session invalidation deny',async()=>{
    const adminCookie=await login(1);
    assert.equal((await send(adminCookie,'listDrafts',emptyScope({pageLimit:10}))).body.ok,true);
    const viewer=await login(3),clientCookie=await login(4),foreign=await login(5);
    for(const cookie of [viewer,clientCookie])
      assert.equal((await send(cookie,'listDrafts',emptyScope({pageLimit:10}))).body.ok,false);
    assert.deepEqual((await send(foreign,'listDrafts',emptyScope({pageLimit:10}))).body.artifacts,[]);
    assert.equal((await send(foreign,'getDraft',emptyScope({artifactId:id}))).body.ok,false);
    assert.equal((await post(base,'/isolated-lw/operation',{operation:'getDraft',
      scope:emptyScope({artifactId:id}),actorId:1,tenantId:11},manager)).body.ok,false);
    const expired=await login(2);
    const expiredSid=decodeURIComponent(expired.split('=')[1]).slice(2).split('.')[0];
    await admin.query('UPDATE "session" SET expire=clock_timestamp()-interval \'1 second\' WHERE sid=$1',[expiredSid]);
    // A current valid manager request remains unaffected by the other expired login.
    assert.equal((await send(manager,'getDraft',emptyScope({artifactId:id}))).body.ok,true);
    assert.notEqual((await send(expired,'getDraft',emptyScope({artifactId:id}))).status,200);
  });
  await t.test('CSRF, conversation, replay, stale content and role changes deny review',async()=>{
    const make=()=>post(base,'/isolated-lw/review-challenge',{artifactId:id},manager);
    // Already reviewed: a second challenge is not ready and must deny.
    assert.equal((await make()).body.ok,false);
    const secondId=`lwd:${randomUUID()}`;
    assert.equal((await send(manager,'createDraft',emptyScope({artifactId:secondId,
      idempotencyKey:'create-second'}))).body.ok,true);
    assert.equal((await send(manager,'appendRevision',emptyScope({artifactId:secondId,
      contentDigest:draft.contentDigest(content),recipientRef:GOOD,
      idempotencyKey:'append-second'}),{content})).body.ok,true);
    const bad=await post(base,'/isolated-lw/review-challenge',{artifactId:secondId},manager);
    assert.equal(bad.body.challengeId?.length>0,true);
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:bad.body.challengeId,csrfToken:'0'.repeat(64),
      action:'approve_content_review'},manager)).body.ok,false);
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:bad.body.challengeId,csrfToken:bad.body.csrfToken,
      action:'approve_content_review'},manager)).body.ok,false);
    const conversation=await post(base,'/isolated-lw/review-challenge',
      {artifactId:secondId},manager);
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:conversation.body.challengeId,csrfToken:conversation.body.csrfToken,
      action:'approved in chat'},manager)).body.ok,false);
    const changed=await post(base,'/isolated-lw/review-challenge',
      {artifactId:secondId},manager);
    await admin.query('UPDATE prospects SET email=$1 WHERE id=$2',
      ['changed@northgatebakery.com',GOOD]);
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:changed.body.challengeId,csrfToken:changed.body.csrfToken,
      action:'approve_content_review'},manager)).body.ok,false);
    const current=await readCanonicalCrmEvidence({db:admin,tenantId:'10',recipientRef:GOOD});
    const stored=(await send(manager,'getDraft',emptyScope({artifactId:secondId}))).body;
    const refreshed=await send(manager,'refreshRecipientEvidence',emptyScope({
      artifactId:secondId,revisionId:stored.revision.id,recipientRef:GOOD,
      recipientEvidenceVersion:current.evidenceVersion,
      recipientEvidenceDigest:evidenceDigest(current),idempotencyKey:'refresh-second'}));
    assert.equal(refreshed.body.ok,true,JSON.stringify(refreshed));
    await admin.query('UPDATE prospects SET email=$1 WHERE id=$2',
      ['mara@northgatebakery.com',GOOD]);
    const roleChange=await post(base,'/isolated-lw/review-challenge',
      {artifactId:secondId},manager);
    assert.equal(roleChange.body.ok,false); // evidence changed again; refresh is required
    await admin.query("UPDATE users SET role='viewer' WHERE id=2");
    assert.notEqual((await send(manager,'getDraft',emptyScope({artifactId:id}))).status,200);
    await admin.query("UPDATE users SET role='manager' WHERE id=2");
  });
  await t.test('challenge expiry, role change and revision change fail closed',async()=>{
    const cookie=await login(2);
    async function readyDraft(tag){
      const artifactId=`lwd:${randomUUID()}`;
      assert.equal((await send(cookie,'createDraft',emptyScope({artifactId,
        idempotencyKey:`create-${tag}`}))).body.ok,true);
      const made=await send(cookie,'appendRevision',emptyScope({artifactId,
        contentDigest:draft.contentDigest(content),recipientRef:GOOD,
        idempotencyKey:`append-${tag}`}),{content});
      assert.equal(made.body.ok,true);
      return {artifactId,revision:made.body.revision};
    }
    // Restore canonical evidence after the earlier synthetic CRM change.
    const first=await readyDraft('expiry');
    const expiry=await post(base,'/isolated-lw/review-challenge',
      {artifactId:first.artifactId},cookie);
    assert.equal(expiry.body.challengeId?.length>0,true);
    now+=5*60*1000;
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:expiry.body.challengeId,csrfToken:expiry.body.csrfToken,
      action:'approve_content_review'},cookie)).body.ok,false);
    now=Date.now();
    const second=await readyDraft('role');
    const roleChallenge=await post(base,'/isolated-lw/review-challenge',
      {artifactId:second.artifactId},cookie);
    assert.equal(roleChallenge.body.challengeId?.length>0,true);
    await admin.query("UPDATE users SET role='viewer' WHERE id=2");
    assert.notEqual((await post(base,'/isolated-lw/review-confirm',{
      challengeId:roleChallenge.body.challengeId,
      csrfToken:roleChallenge.body.csrfToken,
      action:'approve_content_review'},cookie)).status,200);
    await admin.query("UPDATE users SET role='manager' WHERE id=2");
    const fresh=await login(2);
    const thirdId=`lwd:${randomUUID()}`;
    assert.equal((await send(fresh,'createDraft',emptyScope({artifactId:thirdId,
      idempotencyKey:'create-revision'}))).body.ok,true);
    const firstRev=(await send(fresh,'appendRevision',emptyScope({artifactId:thirdId,
      contentDigest:draft.contentDigest(content),recipientRef:GOOD,
      idempotencyKey:'append-revision-1'}),{content})).body.revision;
    const revisionChallenge=await post(base,'/isolated-lw/review-challenge',
      {artifactId:thirdId},fresh);
    assert.equal(revisionChallenge.body.challengeId?.length>0,true);
    const changedContent={...content,subject:'Revised operator subject'};
    assert.equal((await send(fresh,'appendRevision',emptyScope({artifactId:thirdId,
      revisionId:firstRev.id,contentDigest:draft.contentDigest(changedContent),
      recipientRef:GOOD,idempotencyKey:'append-revision-2'}),
    {content:changedContent})).body.ok,true);
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:revisionChallenge.body.challengeId,
      csrfToken:revisionChallenge.body.csrfToken,
      action:'approve_content_review'},fresh)).body.ok,false);
  });
  await t.test('tenant switch before gateway verification cannot mutate a draft',async()=>{
    const cookie=await login(2);
    const sid=decodeURIComponent(cookie.split('=')[1]).slice(2).split('.')[0];
    const switchingClient={execute:async input=>{
      await admin.query(`UPDATE "session" SET sess=jsonb_set(sess::jsonb,
        '{active_client_id}','11'::jsonb)::json WHERE sid=$1`,[sid]);
      return client.execute(input);
    }};
    const switching=createAuthenticatedGatewayIntegration({authority,
      gatewayClient:switchingClient,signer,challengeStore,
      canonicalOrigin:'https://pulseforge.example'});
    app.use('/isolated-switch',createLivingWorkspaceGatewayIsolatedRouter({
      Router:express.Router,requireAuth,integration:switching}));
    const artifactId=`lwd:${randomUUID()}`;
    const response=await post(base,'/isolated-switch/operation',{operation:'createDraft',
      scope:emptyScope({artifactId,idempotencyKey:'switch-before-commit'})},cookie);
    assert.equal(response.body.ok,false);
    assert.equal((await admin.query('SELECT count(*)::int AS n FROM living_workspace_email_drafts WHERE id=$1',
      [artifactId])).rows[0].n,0);
  });
  await t.test('late response after tenant switch exposes no prior tenant object',async()=>{
    const cookie=await login(2);
    const sid=decodeURIComponent(cookie.split('=')[1]).slice(2).split('.')[0];
    const lateClient={execute:async input=>{
      const result=await client.execute(input);
      await admin.query(`UPDATE "session" SET sess=jsonb_set(sess::jsonb,
        '{active_client_id}','11'::jsonb)::json WHERE sid=$1`,[sid]);
      return result;
    }};
    const late=createAuthenticatedGatewayIntegration({authority,gatewayClient:lateClient,
      signer,challengeStore,canonicalOrigin:'https://pulseforge.example'});
    app.use('/isolated-late',createLivingWorkspaceGatewayIsolatedRouter({
      Router:express.Router,requireAuth,integration:late}));
    const response=await post(base,'/isolated-late/operation',{operation:'getDraft',
      scope:emptyScope({artifactId:id})},cookie);
    assert.ok([403,409].includes(response.status));
    assert.equal(JSON.stringify(response.body).includes(id),false);
  });
  await t.test('concurrent claim replay and audit failure retain atomicity',async()=>{
    const cookie=await login(2);
    const fixtureIssuer=createGovernedDraftIssuer({loadIdentity:authority.loadIdentity,
      resolveScope:async({requestedScope})=>({verified:true,scope:requestedScope}),
      signer,reviewChallenges:{consumeEvent:()=>false}});
    app.post('/test-replay',requireAuth,async(req,res)=>{
      try{
        const handle=authority.bindRequest(req);
        const envelope=await fixtureIssuer.issue({sessionHandle:handle,
          operation:'getDraft',requestedScope:emptyScope({artifactId:id})});
        const input={envelope,args:{},sessionRef:authority.sessionRefFor(handle)};
        const results=await Promise.all([client.execute(input),client.execute(input)]);
        res.json({results:results.map(value=>value.ok)});
      }catch{res.status(403).json({results:[]});}
    });
    const replay=await post(base,'/test-replay',{},cookie);
    assert.deepEqual(replay.body.results.sort(),[false,true]);
    const before=(await admin.query('SELECT count(*)::int AS n FROM living_workspace_gateway_claims')).rows[0].n;
    await admin.query('REVOKE INSERT ON living_workspace_gateway_audit FROM lw_gateway_runtime');
    const artifactId=`lwd:${randomUUID()}`;
    const failed=await send(cookie,'createDraft',emptyScope({artifactId,
      idempotencyKey:'rollback-004s'}));
    assert.equal(failed.body.ok,false);
    assert.equal((await admin.query('SELECT count(*)::int AS n FROM living_workspace_gateway_claims')).rows[0].n,before);
    assert.equal((await admin.query('SELECT count(*)::int AS n FROM living_workspace_email_drafts WHERE id=$1',
      [artifactId])).rows[0].n,0);
    await admin.query('GRANT INSERT ON living_workspace_gateway_audit TO lw_gateway_runtime');
  });
  await t.test('credential and database authority remain separate',async()=>{
    await assert.rejects(runtime.query('SELECT * FROM living_workspace_email_drafts'),/permission denied/);
    await assert.rejects(runtime.query('SELECT * FROM living_workspace_gateway_public_keys'),/permission denied/);
    await assert.rejects(runtime.query(`SELECT living_workspace_gateway_session_snapshot('not-a-session')`),
      /permission denied/);
    await assert.rejects(gatewayPool.query('SELECT * FROM "session"'),/permission denied/);
    await assert.rejects(gatewayPool.query('SELECT * FROM prospects'),/permission denied/);
    await assert.rejects(gatewayPool.query(`ALTER FUNCTION living_workspace_gateway_session_snapshot(text)
      OWNER TO lw_gateway_runtime`),/must be owner/);
    assert.throws(()=>createGatewayClient({enabled:true,url:'https://public.example/v1/governed-draft-operation',
      tls:{key:keys.clientKey,cert:keys.clientCert,ca:keys.ca}}),/gateway_configuration_invalid/);
    assert.equal((await createGatewayClient().execute({})).code,'gateway_disabled');
    const badIdentity=createGatewayClient({enabled:true,url:endpoint,
      tls:{key:keys.otherKey,cert:keys.otherCert,ca:keys.ca,servername:'localhost'}});
    const freshManager=await login(2);
    const sid=decodeURIComponent(freshManager.split('=')[1]).slice(2).split('.')[0];
    const issuedAt=Date.now();
    const claim={v:1,issuer:'pulseforge-session-authority',kid:'ephemeral-004s',
      sessionHash:sessionHash(sid),requestId:'bad-caller-004s',actorId:'2',
      tenantId:'10',role:'manager',operation:'getDraft',
      scope:emptyScope({artifactId:id}),humanEventId:null,
      issuedAt,expiresAt:issuedAt+15000,nonce:'bad-caller-nonce'};
    const payload=Buffer.from(draft.canonicalJson(claim)).toString('base64url');
    const envelope={payload,signature:sign(null,
      Buffer.from(issuerEvidence.DOMAIN+payload),pair.privateKey).toString('base64url')};
    assert.equal((await badIdentity.execute({envelope,args:{},sessionRef:sid})).ok,false);
    const noGateway=createGatewayClient({enabled:true,
      url:'https://127.0.0.1:1/v1/governed-draft-operation',
      tls:{key:keys.clientKey,cert:keys.clientCert,ca:keys.ca,servername:'localhost'}});
    assert.equal((await noGateway.execute({envelope,args:{},sessionRef:sid})).code,
      'gateway_unavailable');
    signerAvailable=false;
    assert.equal((await send(freshManager,'getDraft',emptyScope({artifactId:id}))).body.ok,false);
    signerAvailable=true;
    const claims=(await admin.query('SELECT count(*)::int AS n FROM living_workspace_gateway_claims')).rows[0].n;
    const audits=(await admin.query('SELECT count(*)::int AS n FROM living_workspace_gateway_audit')).rows[0].n;
    assert.equal(claims,audits);
    const rollback=await admin.connect();
    try{
      await rollback.query('SET ROLE lw_migration_owner');
      await assert.rejects(rollback.query(fs.readFileSync(path.join(root,'migrations',
        '2026-12-16-living-workspace-gateway-session-snapshot.rollback.sql'),'utf8')),
      /living_workspace_gateway_history_exists/);
      await rollback.query('ROLLBACK');
      await rollback.query('RESET ROLE');
    }finally{rollback.release();}
  });
});
