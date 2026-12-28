'use strict';
// 026I synthetic structural validation. Use a local disposable cluster only.
const assert=require('node:assert/strict');
const {readFileSync}=require('node:fs');
const {promisify}=require('node:util');
const execFile=promisify(require('node:child_process').execFile);
const fromRepo=require('node:module').createRequire(process.cwd()+'/package.json');
const guard=fromRepo('./test/helpers/denyExternalProviders.cjs');
const {startDisposablePostgres}=fromRepo('./test/helpers/disposablePostgres');
const {createTrackedPostgresPool,closePostgresPool,closePostgresFixture}=fromRepo('./test/helpers/closePostgresPool');
const {candidateKey,createCandidateTicketStore}=fromRepo('./services/scoutCandidateTickets');
const {loadScoutCandidateWorkSummary}=fromRepo('./services/scoutQueueEligibilitySummary');
const {restrictedRuntime}=fromRepo('./test/helpers/scoutOrdinaryIntake.cjs');
const ticket=(pool,fingerprint,tenantId='10')=>createCandidateTicketStore({pool,tenantId,fingerprint,planVersion:'v1',ticketVersion:'v1'});
async function observe(pool,store,dependencyKey,limit=10) {
  const summary=await loadScoutCandidateWorkSummary(pool,store.tenantId);
  assert.equal(summary.available,true);
  const snapshot=await store.snapshot({dependencyKey});
  const claimed=await store.claimDue({dependencyKey,limit});
  return {summary:summary.due,due:snapshot.due,claimed:claimed.map(r=>r.members[0].placeId).sort()};
}
async function restart() {
  const url=new URL(process.env.DISPOSABLE_URI);
  assert.equal(url.hostname,'127.0.0.1');
  assert.equal(url.username,'pulseforge_runtime');
  const pool=createTrackedPostgresPool({connectionString:url.href});
  try {
    const result=await observe(pool,ticket(pool,'successor'),'changed-dependency');
    assert.equal(guard.attempts(),0);
    console.log('RESTART '+JSON.stringify(result));
  } finally {await closePostgresPool(pool)}
}
if(process.argv[2]==='--fresh-worker') {
  restart().catch(e=>{console.error(e);process.exitCode=1});
} else require('node:test').test('026I punctuation and compound history with competing claims and successor workers',
 {timeout:90000},async t=>{
  const server=await startDisposablePostgres('scout-i-');
  const local=new URL(server.connectionString);
  assert.equal(local.hostname,'127.0.0.1');
  const owner=createTrackedPostgresPool({connectionString:local.href});
  const q=async(sql,params)=>(await owner.query(sql,params)).rows;
  const fixture=readFileSync('test/scoutReplenishmentReliabilityQueuePostgres.test.js','utf8');
  const schema=fixture.split('const schema = '+String.fromCharCode(96))[1].split(String.fromCharCode(96)+';')[0];
  assert.ok(schema.includes('CREATE UNIQUE INDEX acquisition_outbound_one_program'));
  const migration=name=>readFileSync('migrations/'+name+'.sql','utf8');
  // The owner sets up and inspects history. Every transfer, summary,
  // snapshot and claim goes through the repository runtime grants.
  const after=[];
  t.after(async()=>{
    try {for(const fn of after) await fn()} finally {await closePostgresFixture(owner,server)}
  });
  await q(schema);
  const decisions=migration('2026-12-02-anchor-acquisition-candidate-decisions');
  await q(decisions.slice(decisions.indexOf('CREATE TABLE'),decisions.indexOf('COMMIT;')));
  for(const file of ['2026-10-14-api-usage-control','2026-10-17-scout-query-checkpoints','2026-10-19-scout-candidate-tickets',
    '2026-12-04-scout-candidate-operator-review']) await q(migration(file));
  await q(`CREATE TABLE agent_actions(client_id int,action_type text,payload jsonb,status text);
    CREATE TABLE scout_research_candidates(tenant_id text,company text,domain text,website_url text,location text);
    ALTER TABLE anchor_trigger_event_records ADD COLUMN organization_key text,ADD COLUMN evidence jsonb,ADD COLUMN provenance jsonb;`);
  const runtime=await restrictedRuntime({after:fn=>after.push(fn),diagnostic:m=>t.diagnostic(m)},local,q);
  const stage=async(fingerprint,raw,queryKey,tenant='10')=>{
    await q(`INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
      VALUES($1,$2,$3,'v1','fetched',$4::jsonb)`,[tenant,fingerprint,queryKey,JSON.stringify(raw)]);
    const store=ticket(runtime,fingerprint,tenant);
    await store.transferQuery(queryKey);
    return store;
  };
  const listing=(id,n,old=false)=>({
    placeId:id,name:'Forming Works '+n+(old?', L.L.C.':''),domain:'forge'+n+'.example.org',
    location:(600+n)+(old?' N.E. Long Blvd S.W., Ste 7-B, Bldg D, Floor 2':' Northeast Long Boulevard Southwest, Building D, 2nd Floor, Suite 7-B')+', Manchester, NH 03101',
  });
  const {hash}=fromRepo('./services/scoutBoundedAcquisitionBudget');
  const old=[listing('old-a',1,true),listing('old-b',2)];
  const original=await stage('old',old,'q');
  assert.equal((await original.claimDue({dependencyKey:'original'})).length,2);
  const disputed=[listing('new-a',1),listing('new-b',2,true)];
  // Older rendered compound business and three-field digests. No raw
  // page, shared search or address is available to repair the receipt.
  for(const n of [3,4,5]) {
    const {domain}=listing('retired',n);
    const name='forming works '+n+' l l c';
    const address=(600+n)+(n===5?' n e long blvd s w ':' north e long blvd south w ')+
      'ste 7-b building d floor 2 manchester nh 03101';
    const identity=n===3?{business:hash([name,domain,address])}:
      {name:hash(name),domain:hash(domain),premises:hash(address)};
    await q("INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload) VALUES($1,'10','retired','scout_autonomous_candidate',$2)",
      ['old-'+n,{identity}]);
    disputed.push(listing('new-'+n,n));
  }
  await q("INSERT INTO agent_actions VALUES(10,'scout_acquisition_operator_review',$1,'pending')",[listing('old-c',6,true)]);
  await q(`INSERT INTO api_usage_events(id,provider,agent_name,tenant_id,operation,status,pricing_basis,usage)
    VALUES(gen_random_uuid(),'hunter','fixture',10,'domain_search','uncertain','fixture',$1)`,[listing('old-d',7,true)]);
  disputed.push(listing('new-c',6),listing('new-d',7));
  const pending=listing('new-review',10);
  const business=hash(['forming works 10 l l c',pending.domain,
    '610 north e long blvd south w ste 7-b building d floor 2 manchester nh 03101']);
  await q("INSERT INTO agent_actions VALUES(10,'scout_acquisition_operator_review',$1,'pending')",[{identity:{business}}]);
  disputed.push(pending);
  const snapshot=()=>Promise.all([
    q("SELECT * FROM scout_candidate_work WHERE search_fingerprint='old' ORDER BY candidate_key"),
    q("SELECT * FROM scout_candidate_memberships WHERE search_fingerprint='old' ORDER BY candidate_key"),
    q("SELECT * FROM acquisition_outbound_events ORDER BY id"),q("SELECT * FROM agent_actions ORDER BY payload::text"),q("SELECT * FROM api_usage_events"),
  ]);
  const before=await snapshot();
  const successor=await stage('successor',disputed,'replacement');
  const summary=(await loadScoutCandidateWorkSummary(runtime,10)).due;
  const due=(await successor.snapshot()).due;
  const claims=(await Promise.all([successor,ticket(runtime,'successor')].map(store=>
    store.claimDue({dependencyKey:'changed'})))).flat().length;
  const uri=new URL(local.href);
  uri.username='pulseforge_runtime';
  const restarts=await Promise.all([0,1].map(async()=>{
    const {stdout}=await execFile(process.execPath,[__filename,'--fresh-worker'],{
      timeout:30000,env:{...process.env,DISPOSABLE_URI:uri.href}});
    return JSON.parse(stdout.match(/^RESTART (.+)$/m)[1]);
  }));
  const unchanged=JSON.stringify(before)===JSON.stringify(await snapshot());
  t.diagnostic('SPELLING '+JSON.stringify({summary,due,claims,restarts,unchanged}));
  assert.deepEqual([summary,due,claims,unchanged],[0,0,0,true]);
  assert.deepEqual(restarts,[0,1].map(()=>({summary:0,due:0,claimed:[]})));
  await t.test('026I untouched same Place ID and equivalent spellings obtain a single claim',async()=>{
    const a=listing('untouched',8,true),b=listing('untouched',8);
    const stores=await Promise.all([stage('overlap-1',[a],'q1'),stage('overlap-2',[b],'q2')]);
    assert.equal((await loadScoutCandidateWorkSummary(runtime,10)).due,1);
    const won=(await Promise.all(stores.map(store=>store.claimDue({dependencyKey:'same'})))).flat();
    assert.equal(won.length,1);
    const saved=await q('SELECT raw_candidate FROM scout_candidate_memberships WHERE candidate_key=$1 ORDER BY search_fingerprint',[candidateKey(a)]);
    assert.deepEqual(saved.map(row=>row.raw_candidate),[a,b]);
    assert.equal((await loadScoutCandidateWorkSummary(runtime,10)).due,0);
  });
  await t.test('026I changed premise components and distinct business on a shared host stay separate',async()=>{
    const raw=listing('separate',1);
    const rows=['Building D','2nd Floor','Suite 7-B','Northeast','Southwest'].map((part,i)=>({...raw,placeId:'site-'+i,
      location:raw.location.replace(part,['Building C','4th Floor','Suite 7-A','Northwest','Southeast'][i])}));
    rows.push({...raw,name:'Different Works, L.L.C.'});
    const store=await stage('distinct',rows,'separate');
    assert.deepEqual(await observe(runtime,store,'fresh'),{summary:6,due:6,claimed:rows.map(x=>x.placeId).sort()});
  });
  await t.test('026I conflicting postal extension remains held when punctuation changes',async()=>{
    const a=listing('earlier',9,true),b=listing('later',9);
    a.location+='-1234'; b.location+='-1235';
    const store=await stage('postal',[a,b],'postal');
    assert.deepEqual(await observe(runtime,store,'new'),{summary:0,due:0,claimed:[]});
  });
  assert.deepEqual(await snapshot(),before);
  assert.equal(guard.attempts(),0);
  assert.deepEqual(await q('SELECT * FROM acquisition_outbound_items'),[]);
  assert.deepEqual(await q('SELECT * FROM prospects'),[]);
});
