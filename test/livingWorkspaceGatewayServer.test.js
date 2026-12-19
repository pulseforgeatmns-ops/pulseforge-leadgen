'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const https = require('node:https');
const { execFileSync } = require('node:child_process');
const { X509Certificate } = require('node:crypto');
const { createGatewayServer } = require('../standalone/living-workspace-authorization-gateway/server');

test('004R HTTPS requires CA verified, pinned workload certificate', async t => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(),'lw-gateway-mtls-'));
  t.after(()=>fs.rmSync(dir,{recursive:true,force:true}));
  const run = (...args)=>execFileSync('openssl',args,{cwd:dir,stdio:'ignore'});
  run('req','-x509','-newkey','rsa:2048','-nodes','-keyout','ca.key',
    '-out','ca.crt','-days','1','-subj','/CN=synthetic-ca');
  for (const name of ['server','caller','other']) {
    run('req','-newkey','rsa:2048','-nodes','-keyout',`${name}.key`,
      '-out',`${name}.csr`,'-subj',`/CN=${name==='server'?'localhost':name}`);
    run('x509','-req','-in',`${name}.csr`,'-CA','ca.crt','-CAkey','ca.key',
      '-CAcreateserial','-out',`${name}.crt`,'-days','1');
  }
  const file = name => fs.readFileSync(path.join(dir,name));
  const cert = file('caller.crt');
  const fingerprint = new X509Certificate(cert).fingerprint256;
  let queries = 0;
  const pool = { options:{connectionTimeoutMillis:5000},
    connect:async()=>{queries++;throw new Error('unexpected_db');} };
  const server = createGatewayServer({tls:{key:file('server.key'),cert:file('server.crt'),
    ca:file('ca.crt')},pool,fingerprints:[fingerprint],
    sessionAuthority:{resolve:async()=>null},enabled:true});
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  t.after(()=>new Promise(resolve=>server.close(resolve)));
  const request = (clientKey,clientCert) => new Promise((resolve,reject)=>{
    const req=https.request({hostname:'127.0.0.1',servername:'localhost',
      port:server.address().port,path:'/health',method:'GET',ca:file('ca.crt'),
      key:clientKey,cert:clientCert},res=>{
      let body='';res.on('data',chunk=>{body+=chunk;});
      res.on('end',()=>resolve({status:res.statusCode,body}));
    });
    req.on('error',reject);req.end();
  });
  assert.deepEqual(await request(file('caller.key'),cert),
    {status:200,body:'{"ok":true}'});
  assert.equal((await request(file('other.key'),file('other.crt'))).status,401);
  await assert.rejects(request(null,null),/certificate|alert|tls/i);
  assert.equal(queries,0);
  assert.throws(()=>createGatewayServer({enabled:true,pool}),
    /trust_dependencies_missing/);
});
