'use strict';
// 026L synthetic structural validation. Use a local disposable cluster only.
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
} else require('node:test').test('026L Stable identity from saved pages across ticket and locked admission paths',
 {timeout:90000},async t=>{
  const server=await startDisposablePostgres('scout-l-');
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
  const {hash}=fromRepo('./services/scoutBoundedAcquisitionBudget');
  const {check}=fromRepo('./services/scoutUnfinishedIntake');
  const id=fromRepo('./services/scoutIntakeIdentity');
  const protection=fromRepo('./services/scoutDiscoveryProtection');
  const listing=n=>({
    placeId:'p-'+n,name:'Forge Equipment '+n,domain:'forge'+n+'.example.org',
    location:(600+n)+' Central Street, Suite 6-E, Manchester, NH 03101',
  });
  function page(raw) {
    const {domain,name:companyName,location:address,placeId}=raw;
    const identity={candidateKey:candidateKey(raw),place:hash(placeId),domain:hash(domain),
      name:hash(id.name(companyName,address)),premises:hash(id.address(address)),
      business:protection.premisesKey(raw)};
    return {identity,domain,companyName,address,website:'https://'+domain+'/',businessStatus:'OPERATIONAL'};
  }
  const saved=(n,change)=>page({...listing(n),...change});
  const different=(n,from,to)=>saved(n,{location:listing(n).location.replace(from,to)});
  const past=[
    saved(1,{domain:'different.example.org'}),
    different(2,'6-E','6-F'),different(3,'603','605'),different(4,'Manchester','Salem'),
    saved(5,{name:'Separate Fabrication'}),
    different(6,'Suite 6-E, ',''),
    different(7,'03101','03101-1234'),different(7,'03101','03101-4321'),
    saved(8,{domain:'prior.example.org'}),
    saved(9,{domain:'old.example.org'}),
    saved(10,{domain:'another.example.org'}),
    saved(11,{}),
    saved(12,{name:listing(12).name+' Inc.',domain:'www.'+listing(12).domain.toUpperCase()+'.'}),
    different(13,'6-E','6-G'),
    saved(14,{}),
  ];
  // Legacy receipts lack candidateKey. An inconsistent pair of stable
  // references must protect both identities, never create a new one.
  delete past[8].identity.candidateKey;
  past[9].identity.candidateKey=candidateKey(listing(10));
  past[13].identity.place=hash('unrelated-suite');
  past[13].identity.candidateKey=candidateKey({placeId:'unrelated-suite'});
  const addPage=(receipt,candidates)=>q(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
    VALUES($1,'10','retired','scout_autonomous_page',$2)`,[receipt,{authority:'prior',candidates,truncated:false}]);
  await addPage('earlier',past);
  await addPage('later',[page(listing(1)),page(listing(2)),page(listing(3))]);
  const blocked=Array.from({length:10},(_,i)=>listing(i+1));
  const eligible=[listing(11),listing(12),listing(13),listing(14)];
  const store=await stage('successor',[...blocked,...eligible],'changed-query');
  const savedRows=()=>q("SELECT id,payload FROM acquisition_outbound_events ORDER BY id");
  const before=await savedRows();
  const history=await protection.history(runtime);
  const held=[],excluded=[],locked=[];
  for(const raw of [...blocked,...eligible]) {
    if(history.hold(raw,hash(raw.placeId))) held.push(raw.placeId);
    if(history.excluded.includes(candidateKey(raw))) excluded.push(raw.placeId);
    const db=await runtime.connect();
    try {
      await db.query('BEGIN');
      await check(db,{now:new Date(Date.now()+300000)},raw,{stage:'first_party_qualification',
        fence:'current',identity:page(raw).identity});
    } catch(error) {
      if(!error.history) throw error;
      locked.push(raw.placeId);
    } finally {await db.query('ROLLBACK');db.release()}
  }
  const summary=(await loadScoutCandidateWorkSummary(runtime,10)).due;
  const due=(await store.snapshot()).due;
  const winners=(await Promise.all([store,ticket(runtime,'successor')].map(s=>
    s.claimDue({dependencyKey:'changed',limit:30})))).flat().map(r=>r.members[0].placeId).sort();
  const uri=new URL(local.href);
  uri.username='pulseforge_runtime';
  const restarts=await Promise.all([0,1].map(async()=>{
    const {stdout}=await execFile(process.execPath,[__filename,'--fresh-worker'],{
      timeout:30000,env:{...process.env,DISPOSABLE_URI:uri.href}});
    return JSON.parse(stdout.match(/^RESTART (.+)$/m)[1]);
  }));
  const unchanged=JSON.stringify(before)===JSON.stringify(await savedRows());
  const external=guard.attempts(),outbound=(await q('SELECT * FROM acquisition_outbound_items')).length;
  t.diagnostic('PAGES '+JSON.stringify({held,excluded,locked,summary,due,winners,restarts,unchanged,external,outbound}));
  const denied=blocked.map(r=>r.placeId);
  await t.test('026L saved pages and membership produce the same scheduled and locked holds',()=>{
    assert.deepEqual(held,denied);
    assert.deepEqual(excluded,denied);
    assert.deepEqual(locked,denied);
  });
  await t.test('026L only consistent unfinished IDs and independently distinct sites win once',()=>{
    assert.deepEqual([summary,due,winners],[4,4,eligible.map(r=>r.placeId).sort()]);
    assert.deepEqual(restarts,[0,1].map(()=>({summary:0,due:0,claimed:[]})));
  });
  await t.test('026L no completed stages or operations arise from saved pages',async()=>{
    assert.deepEqual([unchanged,external,outbound],[true,0,0]);
    assert.deepEqual(await q('SELECT * FROM prospects'),[]);
    assert.deepEqual(await q('SELECT * FROM api_usage_events'),[]);
    assert.deepEqual(await q("SELECT * FROM scout_candidate_work WHERE state='handled'"),[]);
  });
});
