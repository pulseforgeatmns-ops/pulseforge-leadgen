'use strict';

if(process.env.REHEARSAL_CHILD==='app' && process.send){
// Test-only Express application process. Only ordinary app and dedicated
// challenge PostgreSQL identities are present in this process.
const fs=require('node:fs');
const express=require('express');
const session=require('express-session');
const PgStore=require('connect-pg-simple')(session);
const {Pool}=require('pg');
const {credentialTag,createSessionAccountGuard,
  invalidateReviewChallengesForSession}=require('../../utils/sessionLifecycle');
const {bindRequestIdentity}=require('../../utils/requestIdentity');
const {createExpressSessionAuthority}=
  require('../../services/livingWorkspaceExpressSessionAuthority');
const {createGatewayClient}=require('../../services/livingWorkspaceGatewayClient');
const {createDurableReviewChallengeStore}=
  require('../../services/livingWorkspaceDurableReviewChallengeStore');
const {createChallengeLifecycle}=
  require('../../services/livingWorkspaceChallengeLifecycle');
const {createAuthenticatedGatewayIntegration}=
  require('../../services/livingWorkspaceAuthenticatedGateway');
const {createLivingWorkspaceGatewayIsolatedRouter}=
  require('../../routes/livingWorkspaceGatewayIsolated');

if(!/^postgresql:\/\/lw_app_runtime@127\.0\.0\.1:\d+\/postgres$/.test(
  process.env.REHEARSAL_APP_DATABASE_URL||'')
  || !/^postgresql:\/\/lw_challenge_runtime@127\.0\.0\.1:\d+\/postgres$/.test(
    process.env.REHEARSAL_CHALLENGE_DATABASE_URL||''))
  throw new Error('rehearsal_app_identity_required');
const appPool=new Pool({connectionString:process.env.REHEARSAL_APP_DATABASE_URL,
  max:4,connectionTimeoutMillis:5000});
const challengePool=new Pool({connectionString:process.env.REHEARSAL_CHALLENGE_DATABASE_URL,
  max:4,connectionTimeoutMillis:5000});
appPool.on('error',()=>{});
challengePool.on('error',()=>{});
const store=new PgStore({pool:appPool,tableName:'session',
  pruneSessionInterval:false,createTableIfMissing:false});
const authority=createExpressSessionAuthority({sessionStore:store,identityPool:appPool});
const read=name=>fs.readFileSync(process.env[name]);
// The established 004S suite tests the production requireAuth middleware.
// This child uses the same session identity shape without importing db.js,
// whose dotenv loader could otherwise read an unrelated local .env file.
const requireAuth=(req,res,next)=>{
  if(!req.session?.user)return res.status(401).json({ok:false});
  req.user=req.session.user;
  bindRequestIdentity(req);
  next();
};
const lookup=(_host,opts,callback)=>opts.all
  ?callback(null,[{address:'127.0.0.1',family:4}])
  :callback(null,'127.0.0.1',4);
const gatewayClient=createGatewayClient({enabled:true,
  url:process.env.REHEARSAL_GATEWAY_URL,expectedGatewayHost:'gateway-ne5j',
  tls:{key:read('REHEARSAL_CALLER_KEY_FILE'),
    cert:read('REHEARSAL_CALLER_CERT_FILE'),ca:read('REHEARSAL_CA_FILE')},
  timeoutMs:1000,testLookup:lookup});
const challengeStore=createDurableReviewChallengeStore({pool:challengePool});
const signer={
  currentKey:async()=>({kid:process.env.REHEARSAL_KID,state:'active',
    notBefore:0,signingNotAfter:4102444800000,notAfter:4102444800000}),
  sign:({message})=>new Promise((resolve,reject)=>{
    const id=++nextSignatureId;
    const timer=setTimeout(()=>{pending.delete(id);reject(new Error('signing_unavailable'));},1000);
    pending.set(id,{resolve,reject,timer});
    process.send?.({type:'sign',id,payload:message.toString('base64')});
  }),
};
let nextSignatureId=0;
const pending=new Map();
process.on('message',message=>{
  const item=pending.get(message?.id);
  if(!item)return;
  pending.delete(message.id);clearTimeout(item.timer);
  if(message.type==='signature' && typeof message.value==='string')
    item.resolve(Buffer.from(message.value,'base64'));
  else item.reject(new Error('signing_unavailable'));
});
const integration=createAuthenticatedGatewayIntegration({authority,gatewayClient,
  signer,challengeStore,canonicalOrigin:'https://pulseforge.example'});
const app=express();
app.use(express.json({limit:'16kb'}));
app.locals.livingWorkspaceChallengeLifecycle=createChallengeLifecycle({store:challengeStore});
app.use(session({store,secret:'synthetic-session-secret-004y',resave:false,
  saveUninitialized:false,cookie:{maxAge:86400000}}));
app.use(createSessionAccountGuard({pool:appPool,intervalMs:0}));
app.post('/test-login/:id',async(req,res)=>{
  const row=(await appPool.query('SELECT * FROM users WHERE id=$1',
    [Number(req.params.id)])).rows[0];
  if(!row)return res.status(404).json({ok:false});
  req.session.regenerate(error=>{
    if(error)return res.status(500).json({ok:false});
    req.session.user={id:row.id,role:row.role,client_id:row.client_id,
      email_verified:row.email_verified,password_change_required:false};
    req.session.authenticated=true;
    req.session.active_client_id=row.client_id||10;
    req.session.credentialTag=credentialTag(row.id,row.password_hash);
    req.session.save(error=>res.status(error?500:200).json({ok:!error}));
  });
});
app.post('/test-logout',requireAuth,async(req,res)=>{
  try{await invalidateReviewChallengesForSession(req,'invalidated_session');}
  catch{return res.status(503).json({ok:false});}
  req.session.destroy(error=>res.status(error?500:200).json({ok:!error}));
});
app.post('/test-switch',requireAuth,async(req,res)=>{
  try{await invalidateReviewChallengesForSession(req,'invalidated_tenant');}
  catch{return res.status(503).json({ok:false});}
  req.session.active_client_id=11;
  req.session.save(error=>res.status(error?500:200).json({ok:!error}));
});
app.use('/isolated-lw',createLivingWorkspaceGatewayIsolatedRouter({
  Router:express.Router,requireAuth,integration}));
const server=app.listen(0,'127.0.0.1',()=>{
  process.send?.({type:'ready',port:server.address().port});
});
process.once('SIGTERM',()=>server.close(()=>{
  store.close();
  Promise.all([appPool.end(),challengePool.end()]).then(()=>process.exit(0),
    ()=>process.exit(1));
}));
}
