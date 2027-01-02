'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const crypto=require('node:crypto');
const google=require('../services/aoPersonalGoogle');
const {replies}=require('../services/aoPersonalMailbox');
const {authorized,mount}=require('../routes/aoPersonalMailbox');
const {delivery}=require('../services/aoWorkspaceEmail');
const {clearGoogleMailboxAccessTokenCache}=require('../utils/googleMailboxOAuth');
const scope={clientId:10,aoUserId:24,acting:false,prospectId:'owned'};
const email='alex@northline.test';
const jacob='jacob@goanchorcleaning.com';
const origin='https://workspace.example.test';
const sessionId='synthetic-session';

function setup(t) {
  const env={PF_AO_WORKSPACE:'1',PF_AO_MANUAL_SEND:'10/24',PF_AO_GOOGLE_MAILBOX:'10/24',
    PF_AO_GOOGLE_ORIGIN:origin,PF_AO_GOOGLE_CLIENT_ID:'test-client',
    PF_AO_GOOGLE_CLIENT_SECRET:'test-secret',PF_AO_MAILBOX_KEY:crypto.randomBytes(32).toString('hex')};
  const before={...process.env};
  Object.assign(process.env,env);
  const original=global.fetch;
  clearGoogleMailboxAccessTokenCache();
  t.after(()=>{
    clearGoogleMailboxAccessTokenCache();
    global.fetch=original;
    for (const key of Object.keys(env)) {
      if (before[key]===undefined) delete process.env[key]; else process.env[key]=before[key];
    }
  });
  const m={owner:true,recipient:email,mode:'active',sender:jacob,granted:google.ADDRESS,
    calls:[],exchanges:0,inputs:[],program:true,mail:[],sent:['<own@example.test>']};
  const db={connect:async()=>db,release(){},async query(q,params=[]){
    m.inputs.push([q,params]);
    const rows=(...values)=>({rows:values});
    if (/^(BEGIN|ROLLBACK|SET LOCAL)/.test(q)) return rows();
    if (q.includes('to_regclass')) return rows({control_table:m.maintenance?'present':null});
    if (q.includes('FROM anchor_email_recovery_control')) return rows();
    if (q.startsWith('INSERT INTO ao_personal_mailboxes')) {
      if (!m.owner) return rows();
      m.challenge=params[1];m.generation=params[2];
      return rows({ao_id:24});
    }
    if (q.startsWith('UPDATE ao_personal_mailboxes SET challenge_hash')) {
      if (!m.owner || m.expired || params[1]!==m.challenge) return rows();
      m.challenge=null;
      return rows({generation:m.generation});
    }
    if (q.startsWith('UPDATE ao_personal_mailboxes SET encrypted_grant')) {
      if (!m.owner || params[1]!==m.generation || m.challenge) return rows();
      m.grant={connection_id:params[1],encrypted_grant:params[2]};
      return rows({ao_id:24});
    }
    if (q.includes('ao_lock_identity_10_24')) return rows({locked:m.owner && !m.lockDenied});
    if (q.includes('FROM ao_communication_identities')) return m.owner?rows({ao_id:24}):rows();
    if (q.includes('SELECT connection_id')) return m.grant?rows(m.grant):rows();
    if (q.startsWith('SELECT p.email')) return m.recipient?rows({email:m.recipient,company_id:'company',help_requested:m.help}):rows();
    if (q.includes('FROM acquisition_outbound_programs')) return m.program?rows({mode:m.mode,sender:m.sender,inbox:jacob}):rows();
    if (q.includes('FROM acquisition_outbound_items')) return m.overlap?rows({}):rows();
    if (q.includes('FROM anchor_email_quarantines')) return m.quarantine?rows({prospect_id:'owned'}):rows();
    if (q.includes('SELECT rfc_message_id')) {
      assert.deepEqual(params,['owned',google.SENDER,google.ADDRESS,email]);
      return rows(...m.sent.map(rfc_message_id=>({rfc_message_id})));
    }
    throw Error('Unexpected query');
  }};
  global.fetch=async (url,opts)=>{
    const ok=data=>({ok:true,json:async()=>data});
    if (url==='https://oauth2.googleapis.com/token') {
      if (opts.body.get('grant_type')==='authorization_code') {
        m.exchanges++;
        const proof=crypto.createHash('sha256').update(opts.body.get('code_verifier')).digest('base64url');
        assert.equal(proof,m.url.searchParams.get('code_challenge'));
      }
      return ok({access_token:'fake-access',refresh_token:'fake-refresh',scope:m.scope || 'https://mail.google.com/'});
    }
    assert.equal(opts.headers.Authorization,'Bearer fake-access');
    assert.equal(new URL(url).origin,'https://gmail.googleapis.com');
    if (url.endsWith('/profile')) return ok({emailAddress:m.granted});
    if (url.includes('/messages?')) return ok({messages:m.mail.map(({id})=>({id}))});
    const id=new URL(url).pathname.split('/').pop();
    if (url.endsWith('?format=full')) m.calls.push(id);
    return ok(m.mail.find(v=>v.id===id));
  };
  async function begin(){
    m.url=new URL(await google.start(db,scope,sessionId));
    return {state:m.url.searchParams.get('state'),code:'synthetic-code'};
  }
  async function connect(){await google.complete(db,scope,sessionId,await begin());}
  return {m,db,begin,connect};
}

test('personal configuration defaults closed and requires the real active Tony session',async t=>{
  const {db,m}=setup(t);
  assert.equal(google.config(scope,{}),null);
  const req={sessionID:'s',session:{user:{id:24,role:'ao',client_id:10,active:true}}};
  assert.ok(authorized(req,scope));
  assert.ok(!authorized({...req,authenticatedUser:{id:1,client_id:10,role:'admin'}},scope));
  for(const patch of [{acting:true},{aoUserId:25},{clientId:11},{clientId:21}]) {
    assert.equal(await google.status(db,{...scope,...patch}),null);
    await assert.rejects(()=>google.start(db,{...scope,...patch},sessionId));
  }
  assert.equal(m.inputs.length,0);
  m.owner=false;
  await assert.rejects(()=>google.start(db,scope,sessionId));
  assert.equal(await google.status(db,scope),null);
});

test('connection POST requires the exact origin and tab, and callback failures hide provider data',async t=>{
  const {db}=setup(t), routes={};
  function capture(path,...handlers){routes[path]=handlers.at(-1);}
  mount({post:capture,get:capture},{pool:db,scope:()=>scope});
  const req={sessionID:'s',user:{id:24,role:'ao',client_id:10},headers:{'x-ao-workspace':'10/24/0'},is:()=>true};
  const res={sendStatus:code=>code,json:x=>x,set:()=>{},redirect:(code,path)=>[code,path]};
  const start=routes['/api/workspace/mailbox/connect'];
  assert.equal(await start(req,res),403);
  req.headers.origin=origin;
  req.body={to:jacob};
  assert.equal(await routes['/api/workspace/mailbox/verify'](req,res),400);
  const {url}=await start(req,res);
  assert.equal(new URL(url).origin,'https://accounts.google.com');
  req.query={state:new URL(url).searchParams.get('state'),error:'private denial'};
  assert.deepEqual(await routes['/api/workspace/mailbox/callback'](req,res),[303,'/ao/workspace?mailbox=failed']);
});

test('OAuth binds a single callback to the initiating session, checks Gmail owner and encrypts the grant',async t=>{
  const {db,m,begin}=setup(t);
  const q=await begin();
  assert.equal(m.url.searchParams.get('login_hint'),google.ADDRESS);
  assert.equal(m.url.searchParams.get('redirect_uri'),origin+google.CALLBACK);
  assert.ok(!m.url.href.includes('test-secret'));
  await assert.rejects(()=>google.complete(db,scope,'another-session',q));
  assert.equal(m.exchanges,0);
  await google.complete(db,scope,sessionId,q);
  await assert.rejects(()=>google.complete(db,scope,sessionId,q));
  assert.equal(m.exchanges,1);
  assert.deepEqual(await google.status(db,scope),{address:google.ADDRESS,connected:true});
  assert.equal((await google.connection(db,scope)).refresh(),'fake-refresh');
  assert.doesNotMatch(JSON.stringify(m.inputs),/fake-refresh|fake-access|test-secret|synthetic-code/);
  m.grant.connection_id=crypto.randomUUID();
  assert.equal(await google.status(db,scope),null);
});

test('stale, expired, declined, inadequate and wrong-account Google consent never replace a good grant',async t=>{
  const {db,m,begin,connect}=setup(t);
  await connect();
  const original=m.grant;
  const stale=await begin();
  await begin();
  await assert.rejects(()=>google.complete(db,scope,sessionId,stale));
  m.expired=true;
  await assert.rejects(connect);
  m.expired=false;
  const q=await begin();
  await assert.rejects(()=>google.complete(db,scope,sessionId,{...q,error:'denied'}));
  assert.equal(m.exchanges,1);
  m.scope='readonly';
  await assert.rejects(connect);
  m.scope=null;
  m.granted=jacob;
  await assert.rejects(connect);
  assert.equal(m.grant,original);
});

test('only a fresh human confirmation sends, with the unrelated Jacob campaign active',async t=>{
  const {db,m,connect}=setup(t);
  const draft={status:'draft_ready',approvalPath:'ao_can_send',subjectLine:'Visit',emailDraft:'Can we meet?'};
  const session={},input={contactEmail:email},calls=[];
  const request=(action,body={})=>delivery({db,session,draft,input,scope,action,body},{
    transport:(_db,grant)=>({personal:grant.id}),
    send:async (payload,options)=>{
      calls.push({payload,options});
      return {sent:true,message:{providerMessageId:'fake-receipt'}};
    },
  });
  assert.equal((await request('review')).allowed,false);
  await connect();
  for (const blocked of [jacob,'owner@gopulseforge.com']) {
    m.recipient=input.contactEmail=blocked;
    assert.equal((await request('review')).allowed,false);
  }
  m.recipient=input.contactEmail=email;
  const review=await request('review');
  assert.equal(review.from,google.ADDRESS);
  assert.equal(review.to,email);
  const confirmation={confirm:true,token:review.token};
  for (const [key,value] of Object.entries({recipient:'other@northline.test',lockDenied:true,owner:false,help:true,overlap:true,
    maintenance:true,quarantine:true,mode:'paused',sender:google.ADDRESS})) {
    const prev=m[key];m[key]=value;
    assert.equal((await request('send',confirmation)).allowed,false,key);
    m[key]=prev;
  }
  draft.approvalPath='jake_review_recommended';
  assert.equal((await request('send',confirmation)).allowed,false);
  draft.approvalPath='ao_can_send';
  delete process.env.PF_AO_MANUAL_SEND;
  assert.equal((await request('send',confirmation)).allowed,false);
  process.env.PF_AO_MANUAL_SEND='10/24';
  await connect();
  assert.equal((await request('send',confirmation)).allowed,false);
  const next={confirm:true,token:(await request('review')).token};
  assert.equal(calls.length,0);
  assert.equal((await request('send',next)).sent,true);
  assert.equal((await request('send',next)).allowed,false);
  assert.equal(calls.length,1);
  assert.equal(calls[0].options.personal,m.grant.connection_id);
  assert.equal(calls[0].payload.sendingIdentityId,google.SENDER);
  assert.equal(calls[0].payload.to,email);
  assert.equal(calls[0].payload.metadata.aoUserId,24);
  assert.match(calls[0].payload.idempotencyKey,/^ao-manual:/);
  assert.ok(m.inputs.every(([q])=>!/(INSERT INTO|UPDATE) (tenant_|acquisition_|ao_communication)/i.test(q)));
});

test('replies require an acknowledged personal message ID and both exact addresses, never just a subject',async t=>{
  const {db,m,connect}=setup(t);
  await connect();
  const msg=(id,from,to,parent)=>({id,labelIds:['INBOX'],internalDate:'1720000000000',
    payload:{headers:Object.entries({From:from,To:to,Subject:'Re: Visit','In-Reply-To':parent}).map(([name,value])=>({name,value})),
      mimeType:'text/plain',body:{data:Buffer.from('Yes <script>plain text</script>').toString('base64url')}}});
  m.mail=[msg('other',email,jacob,m.sent[0]),msg('unknown','someone@northline.test',google.ADDRESS,m.sent[0]),
    msg('different',email,google.ADDRESS,'<unrelated>'),msg('empty',email,google.ADDRESS,''),
    msg('matched','Alex <'+email+'>',google.ADDRESS,m.sent[0])];
  const results=await replies(db,scope);
  assert.deepEqual(m.calls,['matched']);
  assert.equal(results.length,1);
  assert.equal(results[0].message,'Yes <script>plain text</script>');
  m.sent=[];
  assert.deepEqual(await replies(db,scope),[]);
  m.owner=false;
  await assert.rejects(()=>replies(db,scope));
});

test('connection verification rechecks the Gmail profile and authenticates SMTP without any message',async t=>{
  const {db,m,connect}=setup(t);
  await connect();
  delete process.env.PF_AO_MANUAL_SEND;
  let checks=0,closed=0;
  const mailer={
    async resolveSmtpAuth(integration,opts){
      assert.equal(integration.mailboxAddress,google.ADDRESS);
      assert.equal(opts.forceRefreshOAuth,true);
      return {auth:{accessToken:'fake-access'}};
    },
    createSmtpTransport(integration){
      assert.equal(integration.smtpHost,'smtp.gmail.com');
      return {async verify(){checks++;return true;},close(){closed++;}};
    },
  };
  assert.deepEqual(await google.verify(db,scope,mailer),{verified:true});
  m.granted=jacob;
  await assert.rejects(()=>google.verify(db,scope,mailer));
  m.granted=google.ADDRESS;
  await assert.rejects(()=>google.verify(db,{...scope,acting:true},mailer));
  assert.equal(checks,1);
  assert.equal(closed,1);
  assert.deepEqual(m.calls,[]);
});
