'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const http=require('node:http');
const {createRequire}=require('node:module');
const path=require('node:path');
const crypto=require('node:crypto');
const load=createRequire(path.join(process.env.PF_007J_TARGET,'server.js'));
const express=load('express'), session=load('express-session');
const PgStore=load('connect-pg-simple')(session);
const {makeHarness,fixturePassword}=load('./test/helpers/loginIdentityHarness');
const {startDisposablePostgres}=load('./test/helpers/disposablePostgres');
const {createTrackedPostgresPool,closePostgresFixture}=load('./test/helpers/closePostgresPool');
const lifecycle=load('./utils/sessionLifecycle');
const baseline=process.env.PF_007J_BASELINE==='1';
for(const tick of [0,1,250]) for(const revoke of [false,true]) test('native login tick '+tick+' revoke '+revoke,async t=>{
 const pg=await startDisposablePostgres('login-007j-');
 const pool=createTrackedPostgresPool({connectionString:pg.connectionString});
 assert.equal(new URL(pg.connectionString).hostname,'127.0.0.1');
 const events=[];let server,store,saves=0;
 t.after(async()=>{if(server)await new Promise(r=>server.close(r));if(store)store.close();await closePostgresFixture(pool,pg)});
 await pool.query('CREATE TABLE session(sid varchar PRIMARY KEY,sess json NOT NULL,expire timestamp NOT NULL)');
 const h=makeHarness();
 store=new PgStore({pool,createTableIfMissing:false,pruneSessionInterval:false});
 const original=store.set.bind(store);
 let acknowledged=false,seen=false;
 store.set=(sid,value,callback)=>{
  saves++;events.push({event:'set',sid:crypto.createHash('sha256').update(sid).digest('hex'),cookie:value.cookie.toJSON(),
   identity:crypto.createHash('sha256').update(JSON.stringify(value.user)).digest('hex')});
  original(sid,value,async error=>{
   if(saves===1) assert.equal(seen,false);
   events.push({event:'ack',rows:(await pool.query('SELECT count(*)::int n FROM session')).rows[0].n});
   if(revoke && saves===1){await lifecycle.revokeUserSessions(pool,73);events.push({event:'revoked'});}
   acknowledged=true;callback(error);
  });
 };
 const app=express();app.use(express.urlencoded({extended:false}));
 app.use(session({store,secret:'synthetic-007j-secret',resave:false,saveUninitialized:false,cookie:{maxAge:86400000,httpOnly:true,sameSite:'lax'}}));
 const touch=session.Session.prototype.touch;
 session.Session.prototype.touch=function(){
  const real=Date.now,at=real();let n=0;
  Date.now=()=>at+(n++===0?0:tick);
  try{events.push({event:'touch',before:this.cookie.originalMaxAge});return touch.call(this);}
  finally{Date.now=real;events.push({event:'touched',after:this.cookie.originalMaxAge});}
 };
 t.after(()=>{session.Session.prototype.touch=touch});
 for(const [key,handlers] of Object.entries(h.handlers)){const [method,route]=key.split(' ');app[method.toLowerCase()](route,...handlers)}
 server=app.listen(0,'127.0.0.1');await new Promise(r=>server.once('listening',r));
 const result=await new Promise((resolve,reject)=>{
  const body=new URLSearchParams({email:'identity@example.test',password:fixturePassword}).toString();
  const req=http.request({host:'127.0.0.1',port:server.address().port,path:'/login',method:'POST',
   headers:{'Content-Type':'application/x-www-form-urlencoded','Content-Length':Buffer.byteLength(body)}},res=>{
    seen=true;assert.equal(acknowledged,true);res.resume();res.on('end',()=>resolve({status:res.statusCode,headers:res.headers}));
   });req.on('error',reject);req.end(body);
 });
 assert.equal(result.status,302);
 const expected=baseline&&tick?2:1;
 assert.equal(saves,expected);
 const rows=(await pool.query('SELECT sess FROM session')).rows;
 assert.equal(rows.length,revoke?(expected===2?1:0):1);
 assert.match(result.headers['set-cookie'][0],/HttpOnly/);
 if(revoke&&expected===1){
  const cookie=result.headers['set-cookie'][0].split(';')[0];
  const status=await new Promise(resolve=>http.get({host:'127.0.0.1',port:server.address().port,path:'/api/me',headers:{Cookie:cookie}},res=>{res.resume();res.on('end',()=>resolve(res.statusCode))}));
  assert.ok([302,401,403].includes(status));
 }
 console.log('LOGIN_TIMELINE '+JSON.stringify({tick,revoke,baseline,saves,rows:rows.length,events}));
});
