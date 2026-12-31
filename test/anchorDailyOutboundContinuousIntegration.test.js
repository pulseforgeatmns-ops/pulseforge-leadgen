'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const research=require('../services/anchorContinuousResearch');
const worker=require('../services/anchorContinuousWorker');
const G=require('../services/anchorContinuousGrant');
const prep=require('../services/anchorContinuousPreparation');
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const at='2026-12-31T15:00:00Z',now=Date.parse(at);
const row={id:51,client_id:10,company:'Example Dental',vertical:'dental',domain:'example-dental.test',
  location:'42 Main Street, Bedford, NH 03110',website_url:'https://example-dental.test/'};
function page(html,path='/staff'){return {html,sourceUrl:'https://example-dental.test'+path,capturedAt:at};}
const office=(name='Jane Sample',role='Practice Manager',email='jsample@example-dental.test')=>page(
  '<html><head><title>Example Dental</title></head><body><h1>Example Dental</h1><p>42 Main Street, Bedford, NH 03110</p><p>New patients and dental services</p><article><h3>'+name+'</h3><p>'+role+'</p><p>'+email+'</p></article></body></html>');
test('beyond benchmark: independently qualify a local dental office and its unique published role',()=>{
  const r=research.qualify(row,[office()],now);
  assert.equal(r.business,'qualified');assert.equal(r.contact.person,'Jane Sample');
  assert.equal(r.contact.email,'jsample@example-dental.test');assert.equal(r.contact.evidence.sourceUrl,office().sourceUrl);
  assert.ok(r.pages[0].digest);assert.equal(r.contact.reason,null);
});
test('bind the exact official directory identity and source before verification and CRM',()=>{
  const capture=office(),r={...research.qualify(row,[capture],now),row,candidate:research.stableCandidate(row)};
  const k={...r.contact,source:'official_directory'};
  assert.equal(research.boundContact(r,k),true);
  assert.equal(research.boundContact(r,{...k,email:'janesample@example-dental.test'}),false);
  assert.equal(research.boundContact(r,{...k,evidence:{...k.evidence,sourceDigest:hash('another')}}),false);
  assert.equal(research.directoryContacts(row,[{...capture,sourceUrl:'https://unrelated.test/staff'}]).person,undefined);
});
test('hold hidden contacts, mismatched locations, catch-all addresses, and conflicting equal roles',()=>{
  const conflict=research.directoryContacts(row,[office(),office('Mary Person','Practice Manager','mperson@example-dental.test')]);
  assert.equal(conflict.reason,'conflicting_identities');
  assert.equal(research.directoryContacts(row,[office('Jane Sample','Practice Manager','info@example-dental.test')]).person,undefined);
  const hidden=page(office().html.replace('<article>','<article hidden>'));
  assert.equal(research.directoryContacts(row,[hidden]).person,undefined);
  assert.equal(research.qualify({...row,location:'42 Main Street, Nashua, NH 03060'},[office()],now).business,'hold');
});
test('source discovery retains only matching visible official premises from a new page',()=>{
  const linked=page('<html><body>Example Dental 42 Main Street Bedford NH 03110 Dental services<script type="application/ld+json">'+
    JSON.stringify({'@type':'Dentist',name:'Example Dental',address:{streetAddress:'42 Main Street',addressLocality:'Bedford',addressRegion:'NH',postalCode:'03110'}})+'</script></body></html>','/');
  assert.equal(research.discoveredRows(linked,'Bedford','dental').length,1);
  assert.equal(research.discoveredRows(linked,'Nashua','dental').length,0);
});
test('all immutable copy fields must be backed by captured statements',()=>{
  const r=research.qualify(row,[office()],now);
  const book={series:{dental:{kind:'relationship',steps:Array.from({length:4},()=>({subject:'Cleaning for [Practice]',body:'Hi [First name], can I send a cleaning overview for [Practice]?' }))}}};
  const copy=prep.fieldsFor(book,row,r,r.contact);assert.equal(copy.raw.Practice,'Example Dental');
  book.series.dental.steps[3].body='Hi [First name], your [Expansion date] is coming up.';
  assert.throws(()=>prep.fieldsFor(book,row,r,r.contact),{code:'continuous_copy_field_review'});
});
test('durable event ids and provider balance on disposable PostgreSQL',{skip:process.env.ANCHOR_OUTBOUND_TEST_POSTGRES!=='true',timeout:90000},async t=>{
  const {Pool}=require('pg'),{startDisposablePostgres}=require('./helpers/disposablePostgres');
  const pg=await startDisposablePostgres('anchor-continuous-'),pool=new Pool({connectionString:pg.connectionString});
  t.after(async()=>{await pool.end();await pg.stop();});
  await pool.query("CREATE TABLE acquisition_outbound_events(id text PRIMARY KEY,tenant_id text,event_type text,payload jsonb,created_at timestamptz DEFAULT now())");
  const id=hash('synthetic prospect'),token=hash('same input');
  const result=await Promise.all([worker.write(pool,id,'research_claim',token,{grant:'g'}),worker.write(pool,id,'research_claim',token,{grant:'g'})]);
  assert.equal(result.filter(Boolean).length,1);
  const g={id:'g',now:Date.now(),createdAt:new Date().toISOString(),expiresAt:new Date(Date.now()+3600000).toISOString(),
    scope:{providerAccounts:{bouncer:{credits:2,freeOnly:true,noPaidOverage:true,noAutoReload:true}}}};
  assert.equal((await G.counts(pool,g,'bouncer')).remaining,2);
  await pool.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES('x','10','anchor_continuous_provider_reserved',$1)",[{grant:'g',provider:'bouncer'}]);
  assert.equal((await G.counts(pool,g,'bouncer')).remaining,1);
  await G.hold(pool,'g','bouncer','verification_timeout');
  assert.equal((await G.counts(pool,g,'bouncer')).remaining,0);
});

test('discovered business quarantine check binds immutable intake and rejects altered identity',async ()=>{
  const Q=require('../services/anchorEmailQuarantine');
  const candidate=research.stableCandidate(row),capture=office(),
    payload={candidate,row:{...row,website_url:capture.sourceUrl},sourceUrl:capture.sourceUrl,proof:research.pageProof(capture)};
  // stable identity is independent from a URL path, not the premises or domain
  const item={tenantId:'10',candidateId:candidate,queueId:String(row.id),companyName:row.company,companyDomain:row.domain,website:capture.sourceUrl};
  const db={query:async sql=>({rows:sql.includes('acquisition_outbound_events')?[{payload}]:[]})};
  assert.equal((await Q.assertContinuousNotQuarantined(db,item)).emailSpecific,'unknown');
  await assert.rejects(Q.assertContinuousNotQuarantined(db,{...item,companyName:'Another Business'}),{code:'anchor_quarantine_candidate_identity_required'});
});
