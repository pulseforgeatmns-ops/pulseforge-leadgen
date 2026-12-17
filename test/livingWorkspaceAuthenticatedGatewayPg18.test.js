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
const sessionLifecycle = require('../utils/sessionLifecycle');
const {requireAuth} = require('../middleware/auth');
const {createExpressSessionAuthority} = require('../services/livingWorkspaceExpressSessionAuthority');
const {sessionHash} = require('../services/livingWorkspaceExpressSessionAuthority');
const {createGatewayClient} = require('../services/livingWorkspaceGatewayClient');
const {createGovernedDraftIssuer} = require('../services/livingWorkspaceGovernedDraftIssuer');
const {createAuthenticatedGatewayIntegration,emptyScope} = require('../services/livingWorkspaceAuthenticatedGateway');
const {createDurableReviewChallengeStore} = require('../services/livingWorkspaceDurableReviewChallengeStore');
const {createChallengeLifecycle} = require('../services/livingWorkspaceChallengeLifecycle');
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

test('004S/004T authenticated Express and durable review, disposable PostgreSQL 18.7',
  {timeout:90000},async t=>{
  const instance=await startDisposablePostgres('lw-004s-');
  const admin=new Pool({connectionString:instance.connectionString,max:8});
  let runtime,gatewayPool,challengePool,secondPool,appServer,gatewayServer,store;
  t.after(async()=>{
    if(appServer)await new Promise(resolve=>appServer.close(resolve));
    if(gatewayServer)await new Promise(resolve=>gatewayServer.close(resolve));
    store?.close();await Promise.all([admin.end(),runtime?.end(),gatewayPool?.end(),
      challengePool?.end(),secondPool?.end()]);
    await instance.stop();
  });
  assert.match((await admin.query('SHOW server_version')).rows[0].server_version,/^18\.7/);
  await seed(admin);
  await admin.query(fs.readFileSync(path.join(root,
    'migrations/2026-12-14-living-workspace-governed-drafts.sql'),'utf8'));
  await admin.query(`CREATE ROLE lw_migration_owner NOLOGIN; CREATE ROLE lw_gateway_runtime LOGIN;
    CREATE ROLE lw_app_runtime LOGIN; CREATE ROLE lw_gateway_key_admin LOGIN;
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
  const owner=await admin.connect();
  try{
    await owner.query('SET ROLE lw_migration_owner');
    for(const filename of ['2026-12-15-living-workspace-gateway-authority.sql',
      '2026-12-16-living-workspace-gateway-session-snapshot.sql',
      '2026-12-17-living-workspace-review-challenges.sql'])
      await owner.query(fs.readFileSync(path.join(root,'migrations',filename),'utf8'));
    await owner.query('RESET ROLE');
  }finally{owner.release();}
  runtime=new Pool({connectionString:instance.connectionString.replace('postgres@','lw_app_runtime@')});
  gatewayPool=new Pool({connectionString:instance.connectionString.replace('postgres@','lw_gateway_runtime@'),
    connectionTimeoutMillis:5000,max:8});
  challengePool=new Pool({connectionString:instance.connectionString.replace('postgres@','lw_challenge_runtime@'),
    connectionTimeoutMillis:5000,max:8});
  const pair=generateKeyPairSync('ed25519');
  let signingPair=pair;
  let activeKid='ephemeral-004s';
  let signingNotAfter=4102444800000;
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
    allowLoopbackForIsolatedTests:true,
    tls:{key:keys.clientKey,cert:keys.clientCert,ca:keys.ca,servername:'localhost'}});
  let signerAvailable=true;
  const signer={currentKey:async()=>signerAvailable
    ?{kid:activeKid,state:'active',notBefore:0,
      signingNotAfter,notAfter:4102444800000}:null,
  sign:async({message})=>{
    if(!signerAvailable)throw new Error('unavailable');
    return sign(null,message,signingPair.privateKey);
  }};
  const challengeStore=createDurableReviewChallengeStore({pool:challengePool});
  const challengeLifecycle=createChallengeLifecycle({store:challengeStore});
  let now=Date.now();
  const integration=createAuthenticatedGatewayIntegration({authority,gatewayClient:client,
    signer,challengeStore,canonicalOrigin:'https://pulseforge.example',clock:()=>now});
  const app=express();app.use(express.json({limit:'16kb'}));
  app.locals.livingWorkspaceChallengeLifecycle=challengeLifecycle;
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
  app.post('/test-logout',requireAuth,async(req,res)=>{
    try { await sessionLifecycle.invalidateReviewChallengesForSession(req,'invalidated_session'); }
    catch { /* destruction still denies a replay */ }
    req.session.destroy(error=>res.status(error?500:200).json({ok:!error}));
  });
  app.post('/test-tenant-switch',requireAuth,async(req,res)=>{
    try {
      await sessionLifecycle.invalidateReviewChallengesForSession(req,'invalidated_tenant');
      req.session.active_client_id=11;
      req.session.save(error=>res.status(error?500:200).json({ok:!error}));
    }catch{res.status(503).json({ok:false});}
  });
  app.post('/test-revoke/:id',async(req,res)=>{
    try {
      const count=await sessionLifecycle.revokeUserSessions(admin,req.params.id,
        {challengeLifecycle});
      res.json({ok:true,count});
    }catch{res.status(503).json({ok:false});}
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
  let manager=await login(2);
  const send=(cookie,operation,scope,args)=>post(base,'/isolated-lw/operation',
    {operation,scope,...(args?{args}:{})},cookie);
  async function readyDraft(cookie,tag){
    const artifactId=`lwd:${randomUUID()}`;
    assert.equal((await send(cookie,'createDraft',emptyScope({artifactId,
      idempotencyKey:`create-${tag}`}))).body.ok,true);
    const appended=await send(cookie,'appendRevision',emptyScope({artifactId,
      contentDigest:draft.contentDigest(content),recipientRef:GOOD,
      idempotencyKey:`append-${tag}`}),{content});
    assert.equal(appended.body.ok,true,JSON.stringify(appended.body));
    return {artifactId,revision:appended.body.revision};
  }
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
  await t.test('durable challenge survives a second integration instance',async()=>{
    const fresh=await readyDraft(manager,'cross-instance');
    const transientPool=new Pool({connectionString:instance.connectionString.replace('postgres@','lw_challenge_runtime@'),
      connectionTimeoutMillis:5000,max:2});
    const transient=createAuthenticatedGatewayIntegration({authority,
      gatewayClient:client,signer,
      challengeStore:createDurableReviewChallengeStore({pool:transientPool}),
      canonicalOrigin:'https://pulseforge.example'});
    app.use('/isolated-restart',createLivingWorkspaceGatewayIsolatedRouter({
      Router:express.Router,requireAuth,integration:transient}));
    const challenge=await post(base,'/isolated-restart/review-challenge',
      {artifactId:fresh.artifactId},manager);
    assert.equal(challenge.body.challengeId?.length>0,true);
    await transientPool.end(); // discard the issuing store before confirmation
    secondPool=new Pool({connectionString:instance.connectionString.replace('postgres@','lw_challenge_runtime@'),
      connectionTimeoutMillis:5000,max:4});
    const secondStore=createDurableReviewChallengeStore({pool:secondPool});
    const secondIntegration=createAuthenticatedGatewayIntegration({authority,
      gatewayClient:client,signer,challengeStore:secondStore,
      canonicalOrigin:'https://pulseforge.example'});
    app.use('/isolated-lw-second',createLivingWorkspaceGatewayIsolatedRouter({
      Router:express.Router,requireAuth,integration:secondIntegration}));
    const confirmed=await post(base,'/isolated-lw-second/review-confirm',{
      challengeId:challenge.body.challengeId,csrfToken:challenge.body.csrfToken,
      action:'approve_content_review'},manager);
    assert.equal(confirmed.body.ok,true,JSON.stringify(confirmed.body));
    const row=(await admin.query(`SELECT * FROM living_workspace_review_challenges
      WHERE challenge_id=$1`,[challenge.body.challengeId])).rows[0];
    assert.equal(row.outcome,'gateway_committed');
    assert.equal(row.audit_correlation_id,challenge.body.challengeId);
    assert.notEqual(row.csrf_digest,challenge.body.csrfToken);
    const sid=decodeURIComponent(manager.split('=')[1]).slice(2).split('.')[0];
    assert.notEqual(row.session_binding_digest,sid);
    assert.equal(JSON.stringify(row).includes(challenge.body.csrfToken),false);
    assert.equal(JSON.stringify(row).includes(sid),false);
    assert.equal((await admin.query(`SELECT count(*)::int AS n FROM living_workspace_gateway_human_events
      WHERE event_id=$1`,[challenge.body.challengeId])).rows[0].n,1);
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:challenge.body.challengeId,csrfToken:challenge.body.csrfToken,
      action:'approve_content_review'},manager)).body.ok,false);
  });
  await t.test('006G canonical evidence changes invalidate confirmation and prior review without delivery',async()=>{
    await admin.query('CREATE TABLE email_events(id bigint GENERATED ALWAYS AS IDENTITY)');
    const {artifactId,revision}=await readyDraft(manager,'evidence-change');
    const operation=async(name,extra={})=>(await send(manager,name,emptyScope({artifactId,...extra}))).body;
    const challenge=async()=>(await post(base,'/isolated-lw/review-challenge',{artifactId},manager)).body;
    const confirm=async({challengeId,csrfToken})=>(await post(base,'/isolated-lw/review-confirm',
      {challengeId,csrfToken,action:'approve_content_review'},manager)).body;
    const history=async()=>(await admin.query(`SELECT * FROM living_workspace_email_content_reviews
      WHERE artifact_id=$1`,[artifactId])).rows;
    const crm=async()=>(await admin.query('SELECT xmin::text,* FROM prospects ORDER BY id')).rows;
    const change=async address=>admin.query(`UPDATE prospects SET email=$1,
      acquisition_metadata=jsonb_set(acquisition_metadata,'{contactResolution,bestEmail}',to_jsonb($1::text))
      WHERE id=$2`,[address,GOOD]);
    const refresh=async (previous,key)=>{
      const before=await crm();
      const current=await readCanonicalCrmEvidence({db:admin,tenantId:'10',recipientRef:GOOD});
      const result=await operation('refreshRecipientEvidence',{revisionId:previous.id,recipientRef:GOOD,
        recipientEvidenceVersion:current.evidenceVersion,recipientEvidenceDigest:evidenceDigest(current),
        idempotencyKey:key});
      assert.equal(result.ok,true);
      assert.deepEqual(await crm(),before);
      const next=(await operation('getDraft')).revision;
      assert.notEqual(next.id,previous.id);
      assert.equal(next.contentDigest,previous.contentDigest);
      assert.equal((await operation('getReadiness')).readiness.state,'ready_for_content_review');
      return next;
    };
    const review=async revision=>{
      const fresh=await challenge();
      const {receipt}=await confirm(fresh);
      assert.equal(receipt.revisionId,revision.id);
      assert.equal(receipt.sendAuthority,false);
      assert.equal(receipt.authorityScope,'content_review_only');
      assert.equal(findValidExecutionApproval([{kind:'content_review',payload:receipt}],'m10'),null);
      assert.equal((await confirm(fresh)).ok,false);
      assert.equal((await operation('getReadiness')).readiness.state,'content_review_approved');
    };
    try {
      const stale=await challenge();
      assert.ok(stale.challengeId);
      await change('changed@northgatebakery.com');
      assert.equal((await confirm(stale)).ok,false);
      assert.equal((await history()).length,0);
      const second=await refresh(revision,'first-evidence-change');
      await review(second);
      const first=await history();
      assert.equal(first.length,1);
      await change('updated@northgatebakery.com');
      assert.deepEqual((await operation('getReadiness')).readiness.blockers,
        ['recipient_evidence_changed_revision_required']);
      assert.equal((await challenge()).ok,false);
      const third=await refresh(second,'second-evidence-change');
      assert.deepEqual(await history(),first);
      await review(third);
      const both=await history();
      assert.equal(both.length,2);
      assert.deepEqual(both.filter(r=>r.revision_id===second.id),first);
      assert.equal((await admin.query('SELECT id FROM email_events')).rowCount,0);
    } finally {await change('mara@northgatebakery.com');}
  });

  await t.test('concurrent confirmations commit one review and retain one-use history',async()=>{
    const fresh=await readyDraft(manager,'concurrent-review');
    const challenge=await post(base,'/isolated-lw/review-challenge',
      {artifactId:fresh.artifactId},manager);
    const body={challengeId:challenge.body.challengeId,
      csrfToken:challenge.body.csrfToken,action:'approve_content_review'};
    const [a,b]=await Promise.all([
      post(base,'/isolated-lw/review-confirm',body,manager),
      post(base,'/isolated-lw-second/review-confirm',body,manager)]);
    assert.deepEqual([a.body.ok,b.body.ok].sort(),[false,true]);
    assert.equal((await admin.query(`SELECT count(*)::int AS n FROM living_workspace_email_content_reviews
      WHERE tenant_id=10 AND artifact_id=$1`,[fresh.artifactId])).rows[0].n,1);
    assert.equal((await admin.query(`SELECT outcome FROM living_workspace_review_challenges
      WHERE challenge_id=$1`,[challenge.body.challengeId])).rows[0].outcome,
      'gateway_committed');
  });
  await t.test('interruption and explicit session invalidation consume challenges',async()=>{
    const interrupted=await readyDraft(manager,'interrupted-review');
    const challenge=await post(base,'/isolated-lw/review-challenge',
      {artifactId:interrupted.artifactId},manager);
    assert.equal((await challengeStore.take(challenge.body.challengeId)).challengeId,
      challenge.body.challengeId);
    assert.equal(await challengeStore.take(challenge.body.challengeId),null);
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:challenge.body.challengeId,csrfToken:challenge.body.csrfToken,
      action:'approve_content_review'},manager)).body.ok,false);
    assert.equal((await admin.query(`SELECT outcome FROM living_workspace_review_challenges
      WHERE challenge_id=$1`,[challenge.body.challengeId])).rows[0].outcome,
      'consumed_pending');
    const invalidated=await readyDraft(manager,'invalidated-review');
    const next=await post(base,'/isolated-lw/review-challenge',
      {artifactId:invalidated.artifactId},manager);
    const sid=decodeURIComponent(manager.split('=')[1]).slice(2).split('.')[0];
    assert.equal(await challengeStore.invalidateSession({
      sessionHash:sessionHash(sid),tenantId:'10',actorId:'2',
      reason:'invalidated_session'})>=1,true);
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:next.body.challengeId,csrfToken:next.body.csrfToken,
      action:'approve_content_review'},manager)).body.ok,false);
    assert.equal((await admin.query(`SELECT outcome FROM living_workspace_review_challenges
      WHERE challenge_id=$1`,[next.body.challengeId])).rows[0].outcome,
      'invalidated_session');
  });
  await t.test('logout, expiry, revocation, tenant and actor changes invalidate review',async()=>{
    for(const mode of ['logout','expired','revoked','missing','tenant','role','inactive']){
      const cookie=await login(2);
      const fresh=await readyDraft(cookie,`lifecycle-${mode}`);
      const challenge=await post(base,'/isolated-lw/review-challenge',
        {artifactId:fresh.artifactId},cookie);
      assert.equal(challenge.body.challengeId?.length>0,true,mode);
      const sid=decodeURIComponent(cookie.split('=')[1]).slice(2).split('.')[0];
      if(mode==='logout'){
        assert.equal((await post(base,'/test-logout',{},cookie)).body.ok,true);
      }else if(mode==='expired'){
        await admin.query(`UPDATE "session" SET expire=clock_timestamp()-interval '1 second'
          WHERE sid=$1`,[sid]);
      }else if(mode==='revoked'){
        await new Promise((resolve,reject)=>store.destroy(sid,error=>
          error?reject(error):resolve()));
      }else if(mode==='missing'){
        await admin.query('DELETE FROM "session" WHERE sid=$1',[sid]);
      }else if(mode==='tenant'){
        await challengeStore.invalidateSession({sessionHash:sessionHash(sid),
          tenantId:'10',actorId:'2',reason:'invalidated_tenant'});
        await admin.query(`UPDATE "session" SET sess=jsonb_set(sess::jsonb,
          '{active_client_id}','11'::jsonb)::json WHERE sid=$1`,[sid]);
      }else if(mode==='role'){
        await admin.query("UPDATE users SET role='viewer' WHERE id=2");
      }else if(mode==='inactive'){
        await admin.query('UPDATE users SET active=false WHERE id=2');
      }
      const denied=await post(base,'/isolated-lw/review-confirm',{
        challengeId:challenge.body.challengeId,csrfToken:challenge.body.csrfToken,
        action:'approve_content_review'},cookie);
      assert.notEqual(denied.status,200,mode);
      assert.equal((await admin.query(`SELECT count(*)::int AS n
        FROM living_workspace_email_content_reviews
        WHERE tenant_id=10 AND artifact_id=$1`,[fresh.artifactId])).rows[0].n,0,mode);
      if(mode==='role')await admin.query("UPDATE users SET role='manager' WHERE id=2");
      if(mode==='inactive')await admin.query('UPDATE users SET active=true WHERE id=2');
    }
  });
  await t.test('existing lifecycle hooks proactively consume logout, tenant and actor challenges',async()=>{
    for(const mode of ['logout','tenant','actor']){
      const cookie=await login(2);
      const fresh=await readyDraft(cookie,`hook-${mode}`);
      const challenge=await post(base,'/isolated-lw/review-challenge',
        {artifactId:fresh.artifactId},cookie);
      assert.equal(challenge.body.challengeId?.length>0,true);
      let changed;
      if(mode==='logout')changed=await post(base,'/test-logout',{},cookie);
      if(mode==='tenant')changed=await post(base,'/test-tenant-switch',{},cookie);
      if(mode==='actor')changed=await post(base,'/test-revoke/2',{},cookie);
      assert.equal(changed.body.ok,true,mode);
      const outcome=(await admin.query(`SELECT outcome FROM living_workspace_review_challenges
        WHERE challenge_id=$1`,[challenge.body.challengeId])).rows[0].outcome;
      assert.equal(outcome,mode==='logout'?'invalidated_session'
        :mode==='tenant'?'invalidated_tenant':'invalidated_authority');
      assert.notEqual((await post(base,'/isolated-lw/review-confirm',{
        challengeId:challenge.body.challengeId,csrfToken:challenge.body.csrfToken,
        action:'approve_content_review'},cookie)).status,200);
      assert.equal((await admin.query(`SELECT count(*)::int AS n
        FROM living_workspace_email_content_reviews WHERE artifact_id=$1`,
      [fresh.artifactId])).rows[0].n,0);
    }
    manager=await login(2);
  });
  await t.test('cross-instance invalidation races confirmation safely',async()=>{
    const cookie=await login(2);
    const sid=decodeURIComponent(cookie.split('=')[1]).slice(2).split('.')[0];
    const fresh=await readyDraft(cookie,'race-invalidation');
    const challenge=await post(base,'/isolated-lw/review-challenge',
      {artifactId:fresh.artifactId},cookie);
    const secondStore=createDurableReviewChallengeStore({pool:secondPool});
    const [confirmed,invalidated]=await Promise.all([
      post(base,'/isolated-lw/review-confirm',{
        challengeId:challenge.body.challengeId,csrfToken:challenge.body.csrfToken,
        action:'approve_content_review'},cookie),
      secondStore.invalidateSession({sessionHash:sessionHash(sid),
        tenantId:'10',actorId:'2',reason:'invalidated_session'}),
    ]);
    const outcome=(await admin.query(`SELECT outcome FROM living_workspace_review_challenges
      WHERE challenge_id=$1`,[challenge.body.challengeId])).rows[0].outcome;
    assert.ok(['invalidated_session','gateway_committed'].includes(outcome));
    assert.equal(confirmed.body.ok===true,outcome==='gateway_committed');
    assert.equal(invalidated>=0,true);
    assert.equal((await admin.query(`SELECT count(*)::int AS n
      FROM living_workspace_email_content_reviews WHERE artifact_id=$1`,
    [fresh.artifactId])).rows[0].n,outcome==='gateway_committed'?1:0);
  });
  await t.test('signer and gateway outages preserve consumed challenge outcomes',async()=>{
    const cookie=await login(2);
    const signDraft=await readyDraft(cookie,'signer-down');
    const signChallenge=await post(base,'/isolated-lw/review-challenge',
      {artifactId:signDraft.artifactId},cookie);
    signerAvailable=false;
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:signChallenge.body.challengeId,
      csrfToken:signChallenge.body.csrfToken,
      action:'approve_content_review'},cookie)).body.ok,false);
    signerAvailable=true;
    assert.equal((await admin.query(`SELECT outcome FROM living_workspace_review_challenges
      WHERE challenge_id=$1`,[signChallenge.body.challengeId])).rows[0].outcome,
      'issuer_refused');
    const gatewayDraft=await readyDraft(cookie,'gateway-down');
    const gatewayChallenge=await post(base,'/isolated-lw/review-challenge',
      {artifactId:gatewayDraft.artifactId},cookie);
    const unreliable={execute:async input=>{
      const claim=issuerEvidence.decodeCanonical(input.envelope.payload);
      return claim.operation==='submitContentReview'
        ? {ok:false,code:'gateway_unavailable'} : client.execute(input);
    }};
    const isolated=createAuthenticatedGatewayIntegration({authority,
      gatewayClient:unreliable,signer,challengeStore,
      canonicalOrigin:'https://pulseforge.example'});
    app.use('/isolated-unavailable',createLivingWorkspaceGatewayIsolatedRouter({
      Router:express.Router,requireAuth,integration:isolated}));
    assert.equal((await post(base,'/isolated-unavailable/review-confirm',{
      challengeId:gatewayChallenge.body.challengeId,
      csrfToken:gatewayChallenge.body.csrfToken,
      action:'approve_content_review'},cookie)).body.ok,false);
    assert.equal((await admin.query(`SELECT outcome FROM living_workspace_review_challenges
      WHERE challenge_id=$1`,[gatewayChallenge.body.challengeId])).rows[0].outcome,
      'gateway_uncertain');
    assert.equal((await admin.query(`SELECT count(*)::int AS n
      FROM living_workspace_email_content_reviews WHERE artifact_id=$1`,
    [gatewayDraft.artifactId])).rows[0].n,0);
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
    const foreignOrigin=await post(base,'/isolated-lw/review-challenge',
      {artifactId:secondId},manager);
    assert.equal((await post(base,'/isolated-lw/review-confirm',{
      challengeId:foreignOrigin.body.challengeId,
      csrfToken:foreignOrigin.body.csrfToken,
      action:'approve_content_review'},manager,
    {origin:'https://foreign.example'})).body.ok,false);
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
    await assert.rejects(runtime.query('SELECT * FROM living_workspace_review_challenges'),/permission denied/);
    await assert.rejects(runtime.query(`SELECT living_workspace_gateway_session_snapshot('not-a-session')`),
      /permission denied/);
    await assert.rejects(gatewayPool.query('SELECT * FROM "session"'),/permission denied/);
    await assert.rejects(gatewayPool.query('SELECT * FROM prospects'),/permission denied/);
    await assert.rejects(gatewayPool.query('SELECT * FROM living_workspace_review_challenges'),/permission denied/);
    await assert.rejects(challengePool.query('SELECT * FROM living_workspace_email_drafts'),/permission denied/);
    await assert.rejects(challengePool.query('SELECT * FROM living_workspace_gateway_public_keys'),/permission denied/);
    await assert.rejects(challengePool.query(`UPDATE living_workspace_review_challenges
      SET content_digest=content_digest`),/permission denied/);
    await assert.rejects(challengePool.query('ALTER TABLE living_workspace_review_challenges DISABLE TRIGGER ALL'),
      /must be owner/);
    await assert.rejects(gatewayPool.query(`ALTER FUNCTION living_workspace_gateway_session_snapshot(text)
      OWNER TO lw_gateway_runtime`),/must be owner/);
    assert.throws(()=>createGatewayClient({enabled:true,url:'https://public.example/v1/governed-draft-operation',
      tls:{key:keys.clientKey,cert:keys.clientCert,ca:keys.ca}}),/gateway_configuration_invalid/);
    assert.equal((await createGatewayClient().execute({})).code,'gateway_disabled');
    const badIdentity=createGatewayClient({enabled:true,url:endpoint,
      allowLoopbackForIsolatedTests:true,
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
      allowLoopbackForIsolatedTests:true,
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
    await assert.rejects(admin.query(`UPDATE living_workspace_review_challenges
      SET content_digest=repeat('a',64) WHERE tenant_id=10`),
    /living_workspace_challenge_binding_immutable/);
    await assert.rejects(admin.query('DELETE FROM living_workspace_review_challenges WHERE tenant_id=10'),
      /living_workspace_challenge_history_immutable/);
    const owners=(await admin.query(`SELECT r.rolname FROM pg_class c JOIN pg_roles r
      ON r.oid=c.relowner WHERE c.relname='living_workspace_review_challenges'`)).rows;
    assert.equal(owners[0].rolname,'lw_migration_owner');
    const rollback=await admin.connect();
    try{
      await rollback.query('SET ROLE lw_migration_owner');
      await assert.rejects(rollback.query(fs.readFileSync(path.join(root,'migrations',
        '2026-12-16-living-workspace-gateway-session-snapshot.rollback.sql'),'utf8')),
      /living_workspace_gateway_history_exists/);
      await rollback.query('ROLLBACK');
      await assert.rejects(rollback.query(fs.readFileSync(path.join(root,'migrations',
        '2026-12-17-living-workspace-review-challenges.rollback.sql'),'utf8')),
      /living_workspace_challenge_history_exists/);
      await rollback.query('ROLLBACK');
      await rollback.query('RESET ROLE');
    }finally{rollback.release();}
  });
  await t.test('missing identities and key rotation fail closed without database fallback',async()=>{
    assert.throws(()=>createDurableReviewChallengeStore(),
      /challenge_store_bounded_pool_required/);
    const wrongRole=new Pool({connectionString:instance.connectionString,
      connectionTimeoutMillis:5000});
    try {
      await assert.rejects(createDurableReviewChallengeStore({pool:wrongRole})
        .take('a'.repeat(48)),/challenge_role_mismatch/);
    } finally { await wrongRole.end(); }
    assert.throws(()=>createAuthenticatedGatewayIntegration({authority,
      gatewayClient:client,signer:null,challengeStore,
      canonicalOrigin:'https://pulseforge.example'}),
    /authenticated_gateway_dependencies_required/);
    assert.throws(()=>createGatewayClient({enabled:true,url:endpoint,
      allowLoopbackForIsolatedTests:true,
      tls:{ca:keys.ca}}),/gateway_configuration_invalid/);
    assert.throws(()=>createGatewayServer({enabled:true,
      tls:{key:keys.serverKey,cert:keys.serverCert,ca:keys.ca},
      fingerprints:[keys.fingerprint],sessionAuthority:authority}),
    /trust_dependencies_missing/);
    const keyAdmin2=new Pool({connectionString:instance.connectionString.replace('postgres@','lw_gateway_key_admin@')});
    try {
      const cookie=await login(2);
      const rotating=await readyDraft(cookie,'rotation-004u');
      const challenge=await post(base,'/isolated-lw/review-challenge',
        {artifactId:rotating.artifactId},cookie);
      const nextPair=generateKeyPairSync('ed25519');
      const nextPub=nextPair.publicKey.export({type:'spki',format:'pem'});
      await keyAdmin2.query(`INSERT INTO living_workspace_gateway_public_keys
        (kid,public_key_pem,state,not_before,signing_not_after,not_after)
        VALUES ('rotated-004u',$1,'active',0,4102444800000,4102444800000)`,[nextPub]);
      await keyAdmin2.query(`UPDATE living_workspace_gateway_public_keys
        SET state='verify_only' WHERE kid='ephemeral-004s'`);
      activeKid='rotated-004u';signingPair=nextPair;
      const reviewed=await post(base,'/isolated-lw/review-confirm',{
        challengeId:challenge.body.challengeId,csrfToken:challenge.body.csrfToken,
        action:'approve_content_review'},cookie);
      assert.equal(reviewed.body.ok,true,JSON.stringify(reviewed.body));
      assert.equal(reviewed.body.receipt.sendAuthority,false);
      const expiring=await readyDraft(cookie,'expired-key-004u');
      const expiredChallenge=await post(base,'/isolated-lw/review-challenge',
        {artifactId:expiring.artifactId},cookie);
      signingNotAfter=now-1;
      assert.equal((await post(base,'/isolated-lw/review-confirm',{
        challengeId:expiredChallenge.body.challengeId,
        csrfToken:expiredChallenge.body.csrfToken,
        action:'approve_content_review'},cookie)).body.ok,false);
      signingNotAfter=4102444800000;
      const revoking=await readyDraft(cookie,'revoked-key-004u');
      const revokedChallenge=await post(base,'/isolated-lw/review-challenge',
        {artifactId:revoking.artifactId},cookie);
      await keyAdmin2.query(`UPDATE living_workspace_gateway_public_keys
        SET state='revoked' WHERE kid='rotated-004u'`);
      assert.equal((await post(base,'/isolated-lw/review-confirm',{
        challengeId:revokedChallenge.body.challengeId,
        csrfToken:revokedChallenge.body.csrfToken,
        action:'approve_content_review'},cookie)).body.ok,false);
      assert.equal((await admin.query(`SELECT count(*)::int AS n
        FROM living_workspace_email_content_reviews WHERE artifact_id=$1`,
      [revoking.artifactId])).rows[0].n,0);
    } finally { await keyAdmin2.end(); }
  });
});
