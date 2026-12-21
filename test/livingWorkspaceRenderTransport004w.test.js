'use strict';

const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const https = require('node:https');
const {execFileSync} = require('node:child_process');
const {X509Certificate} = require('node:crypto');
const {start} = require('../standalone/living-workspace-authorization-gateway/run');
const {createGatewayClient} = require('../services/livingWorkspaceGatewayClient');
const {canonicalJson} = require('../packages/living-workspace/GovernedDraftContract');
const {emptyScope} = require('../services/livingWorkspaceAuthenticatedGateway');

function certificates(t) {
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'lw-004w-'));
  t.after(()=>fs.rmSync(dir,{recursive:true,force:true}));
  const run=(...args)=>execFileSync('openssl',args,{cwd:dir,stdio:'ignore'});
  run('req','-x509','-newkey','rsa:2048','-nodes','-keyout','ca.key',
    '-out','ca.crt','-days','1','-subj','/CN=synthetic-004w-ca');
  fs.writeFileSync(path.join(dir,'server.ext'),'subjectAltName=DNS:gateway-ne5j\n');
  for (const [name,subject] of [['server','gateway-ne5j'],['caller','caller'],
    ['other','other'],['wrong-server','wrong-ne5j'],['expired','expired']]) {
    run('req','-newkey','rsa:2048','-nodes','-keyout',`${name}.key`,
      '-out',`${name}.csr`,'-subj',`/CN=${subject}`);
    run('x509','-req','-in',`${name}.csr`,'-CA','ca.crt','-CAkey','ca.key',
      '-CAcreateserial','-out',`${name}.crt`,'-days',name==='expired'?'0':'1',
      ...(name==='server'?['-extfile','server.ext']:[]));
  }
  const read=name=>fs.readFileSync(path.join(dir,name));
  return {ca:read('ca.crt'),serverKey:read('server.key'),serverCert:read('server.crt'),
    callerKey:read('caller.key'),callerCert:read('caller.crt'),
    otherKey:read('other.key'),otherCert:read('other.crt'),
    wrongServerKey:read('wrong-server.key'),wrongServerCert:read('wrong-server.crt'),
    expiredKey:read('expired.key'),expiredCert:read('expired.crt'),
    fingerprint:new X509Certificate(read('caller.crt')).fingerprint256};
}

function envelope() {
  const now=Date.now();
  const claim={v:1,issuer:'pulseforge-session-authority',kid:'synthetic-key',
    sessionHash:'a'.repeat(64),requestId:'transport-check',actorId:'1',tenantId:'1',
    role:'admin',operation:'getDraft',scope:emptyScope({artifactId:'synthetic-artifact'}),
    humanEventId:null,issuedAt:now,expiresAt:now+15000,nonce:'synthetic-nonce'};
  return {payload:Buffer.from(canonicalJson(claim)).toString('base64url'),
    signature:'a'.repeat(86)};
}

test('004W Render hostname validation and explicit local test exception', () => {
  const tls={key:'synthetic',cert:'synthetic',ca:'synthetic'};
  const url='https://gateway-ne5j:10000/v1/governed-draft-operation';
  assert.ok(createGatewayClient({enabled:true,url,expectedGatewayHost:'gateway-ne5j',tls}));
  for(const bad of ['http://gateway-ne5j:10000/v1/governed-draft-operation',
    'https://public.example:10000/v1/governed-draft-operation',
    'https://user:pass@gateway-ne5j:10000/v1/governed-draft-operation',
    'https://gateway-ne5j:10000/v1/governed-draft-operation?x=1',
    'https://gateway-ne5j:10000\\public.example/v1/governed-draft-operation',
    'https://gateway_ne5j:10000/v1/governed-draft-operation',
    'https://10.0.0.2:10000/v1/governed-draft-operation',
    'https://127.0.0.1:10000/v1/governed-draft-operation'])
    assert.throws(()=>createGatewayClient({enabled:true,url:bad,
      expectedGatewayHost:'gateway-ne5j',tls}),/gateway_configuration_invalid/);
  assert.throws(()=>createGatewayClient({enabled:true,url,
    expectedGatewayHost:'wrong-ne5j',tls}),/gateway_configuration_invalid/);
  assert.throws(()=>createGatewayClient({enabled:true,url,
    expectedGatewayHost:'gateway-ne5j',tls:{...tls,servername:'public.example'}}),
  /gateway_configuration_invalid/);
  assert.ok(createGatewayClient({enabled:true,
    url:'https://127.0.0.1:10000/v1/governed-draft-operation',
    allowLoopbackForIsolatedTests:true,tls}));
  assert.throws(()=>createGatewayClient({enabled:true,url,
    expectedGatewayHost:'gateway-ne5j',tls:{ca:'synthetic'}}),
  /gateway_configuration_invalid/);
  const originalMode=process.env.NODE_ENV;
  try {
    process.env.NODE_ENV='production';
    assert.throws(()=>createGatewayClient({enabled:true,
      url:'https://127.0.0.1:10000/v1/governed-draft-operation',
      allowLoopbackForIsolatedTests:true,tls}),/gateway_configuration_invalid/);
  } finally {
    if(originalMode===undefined)delete process.env.NODE_ENV;
    else process.env.NODE_ENV=originalMode;
  }
});

test('004W redirects, timeout, size and certificate validity fail closed', async t => {
  const cert=certificates(t);
  const lookup=(_host,opts,cb)=>opts.all
    ?cb(null,[{address:'127.0.0.1',family:4}])
    :cb(null,'127.0.0.1',4);
  const input={envelope:envelope(),sessionRef:'synthetic-session'};
  async function runCase({serverKey=cert.serverKey,serverCert=cert.serverCert,
    handler,timeoutMs=1000,clientKey=cert.callerKey,clientCert=cert.callerCert}) {
    let hits=0;
    const server=https.createServer({key:serverKey,cert:serverCert,ca:cert.ca,
      requestCert:true,rejectUnauthorized:true},(req,res)=>{
      hits++;handler(req,res);
    });
    await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
    const url=`https://gateway-ne5j:${server.address().port}/v1/governed-draft-operation`;
    const client=createGatewayClient({enabled:true,url,expectedGatewayHost:'gateway-ne5j',
      tls:{key:clientKey,cert:clientCert,ca:cert.ca},timeoutMs,testLookup:lookup});
    const result=await client.execute(input);
    server.closeAllConnections();
    await new Promise(resolve=>server.close(resolve));
    return {result,hits};
  }
  const redirect=await runCase({handler:(_req,res)=>{
    res.writeHead(302,{location:'https://public.example/steal'});res.end();}});
  assert.equal(redirect.result.code,'gateway_unavailable');
  assert.equal(redirect.hits,1);
  const timeout=await runCase({timeoutMs:20,
    handler:(_req,res)=>setTimeout(()=>res.end('{"ok":true}'),150)});
  assert.equal(timeout.result.code,'gateway_unavailable');
  const large=await runCase({handler:(_req,res)=>res.end(JSON.stringify({
    ok:true,pad:'x'.repeat(1048577)}))});
  assert.equal(large.result.code,'gateway_unavailable');
  const wrongName=await runCase({serverKey:cert.wrongServerKey,
    serverCert:cert.wrongServerCert,handler:(_req,res)=>res.end('{"ok":true}')});
  assert.equal(wrongName.result.code,'gateway_unavailable');
  assert.equal(wrongName.hits,0);
  const notAfter=new Date(new X509Certificate(cert.expiredCert).validTo).getTime();
  await new Promise(resolve=>setTimeout(resolve,Math.max(0,notAfter-Date.now()+1100)));
  assert.ok(notAfter<Date.now());
  const expired=await runCase({clientKey:cert.expiredKey,clientCert:cert.expiredCert,
    handler:(_req,res)=>res.end('{"ok":true}')});
  assert.equal(expired.result.code,'gateway_unavailable');
  assert.equal(expired.hits,0);
});

test('004W private listener and mTLS enforce identity before database work', async t => {
  const cert=certificates(t);
  let queries=0,ends=0;
  const pool={options:{connectionTimeoutMillis:5000},
    connect:async()=>({query:async sql=>{queries++;
      return {rows:sql.includes('current_user')?[{role:'unprivileged'}]:[]};},
    release(){}}),end:async()=>{ends++;}};
  const env={LW_GATEWAY_ENABLED:'true',LW_GATEWAY_PRIVATE_SERVICE:'true',
    RENDER_SERVICE_TYPE:'pserv',LW_GATEWAY_BOOTSTRAP_MODULE:'/synthetic/bootstrap.js',
    LW_GATEWAY_BIND_HOST:'0.0.0.0',LW_GATEWAY_BIND_PORT:'0'};
  await assert.rejects(start({env,load:()=>({})}),/gateway_bind_not_internal/);
  const portProbe=await new Promise(resolve=>{
    const server=require('node:net').createServer().listen(0,'127.0.0.1',()=>{
      const port=server.address().port;server.close(()=>resolve(port));});});
  env.LW_GATEWAY_BIND_PORT=String(portProbe);
  for(const change of [{RENDER_SERVICE_TYPE:'web'},
    {LW_GATEWAY_PRIVATE_SERVICE:'false'},{LW_GATEWAY_BIND_HOST:'',LW_GATEWAY_BIND_PORT:''}])
    await assert.rejects(start({env:{...env,...change},load:()=>({})}),
      /gateway_bind_not_internal|gateway_configuration_incomplete/);
  await assert.rejects(start({env,load:()=>({createGatewayDependencies:async()=>({pool})})}),
    /gateway_disabled_or_trust_dependencies_missing/);
  assert.equal(ends,1,'failed startup closes the isolated gateway pool');
  ends=0;
  const server=await start({env,load:()=>({createGatewayDependencies:async()=>({
    tls:{key:cert.serverKey,cert:cert.serverCert,ca:cert.ca},pool,
    fingerprints:[cert.fingerprint],sessionAuthority:{resolve:async()=>null}})})});
  t.after(()=>new Promise(resolve=>server.close(resolve)));
  assert.equal(server.address().address,'0.0.0.0');
  const url=`https://gateway-ne5j:${server.address().port}/v1/governed-draft-operation`;
  const lookup=(_host,opts,cb)=>opts.all
    ?cb(null,[{address:'127.0.0.1',family:4}])
    :cb(null,'127.0.0.1',4);
  const tls={key:cert.callerKey,cert:cert.callerCert,ca:cert.ca};
  const client=createGatewayClient({enabled:true,url,expectedGatewayHost:'gateway-ne5j',
    tls,testLookup:lookup});
  const input={envelope:envelope(),sessionRef:'synthetic-session'};
  assert.equal((await client.execute(input)).code,'gateway_role_mismatch');
  assert.ok(queries>0,'valid mTLS caller reaches only the constrained gateway transaction');
  const before=queries;
  const other=createGatewayClient({enabled:true,url,expectedGatewayHost:'gateway-ne5j',
    tls:{key:cert.otherKey,cert:cert.otherCert,ca:cert.ca},testLookup:lookup});
  assert.equal((await other.execute(input)).code,'gateway_unavailable');
  assert.equal(queries,before,'unrecognized caller does not reach database');
  const wrongCa=createGatewayClient({enabled:true,url,expectedGatewayHost:'gateway-ne5j',
    tls:{...tls,ca:cert.otherCert},testLookup:lookup});
  assert.equal((await wrongCa.execute(input)).code,'gateway_unavailable');
  assert.equal(queries,before);
  assert.equal((await client.execute({...input,args:{body:'x'.repeat(17000)}})).code,
    'gateway_request_invalid');
  await new Promise(resolve=>server.close(resolve));
  assert.equal(ends,1);
  assert.equal((await client.execute(input)).code,'gateway_unavailable');
});
