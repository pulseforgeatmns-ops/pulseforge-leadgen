'use strict';
// 026H synthetic structural validation. Use a local disposable cluster only.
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
} else require('node:test').test('026H typed premises history through competing claims, successor fingerprints and fresh workers',
 {timeout:90000},async t=>{
  const server=await startDisposablePostgres('scout-h-');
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
  const listing=(id,n,short=false,unit='7-A')=>({
    placeId:id,name:'Equipment Works '+n,domain:'industrial'+n+'.example.org',
    location:(400+n)+(short?' N Grove Pkwy E, 2nd Floor, Bldg D, Ste '+unit:
      ' North Grove Parkway East, Suite '+unit+', Building D, Floor 2')+', Manchester, NH 03101',
  });
  const [active,other,legacy,hold]=[listing('a',1),listing('b',2,true),listing('c',3),listing('d',4)];
  const primary=await stage('primary',[active,other],'search');
  assert.equal((await primary.claimDue({dependencyKey:'initial'})).length,2);
  // No raw membership, no page, 026G short suffix and original component order.
  const {hash}=fromRepo('./services/scoutBoundedAcquisitionBudget');
  const historical=hash(['equipment works 3',legacy.domain,'403 north grove pkwy east ste 7-a building d floor 2 manchester nh 03101']);
  await q("INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload) VALUES('previous','10','expired','scout_autonomous_candidate',$1)",
    [{identity:{candidateKey:candidateKey(legacy),business:historical}}]);
  await q("INSERT INTO agent_actions VALUES(10,'scout_acquisition_operator_review',$1,'pending')",[hold]);
  const oldFacts=listing('prior-three-hashes',8);
  const digests={name:hash('equipment works 8'),domain:hash(oldFacts.domain),
    premises:hash('408 n grove pkwy e floor 2 building d ste 7-a manchester nh 03101')};
  await q("INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload) VALUES('historical','10','expired','scout_autonomous_candidate',$1)",
    [{identity:digests}]);
  const snapshot=()=>Promise.all([
    q("SELECT * FROM scout_candidate_work WHERE search_fingerprint='primary' ORDER BY candidate_key"),
    q("SELECT * FROM scout_candidate_memberships WHERE search_fingerprint='primary' ORDER BY candidate_key"),
    q('SELECT * FROM acquisition_outbound_events'),q('SELECT * FROM agent_actions'),
  ]);
  const disputed=[listing('alias-a',1,true),listing('alias-b',2),listing('alias-c',3,true),listing('alias-d',4,true)];
  // A missing street type in prior evidence cannot grant a retry.
  const ambiguous=listing('prior-operator',6);
  ambiguous.location=ambiguous.location.replace(' Parkway','');
  await q("INSERT INTO agent_actions VALUES(10,'scout_acquisition_operator_review',$1,'pending')",[ambiguous]);
  disputed.push(listing('alias-e',6,true),listing('alias-f',8));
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
  t.diagnostic('COMPONENTS '+JSON.stringify({summary,due,claims,restarts,unchanged}));
  assert.deepEqual([summary,due,claims,unchanged],[0,0,0,true]);
  assert.deepEqual(restarts,[0,1].map(()=>({summary:0,due:0,claimed:[]})));
  await t.test('026H untouched listing with reordered subaddresses receives one claim across overlapping searches',async()=>{
    const a=listing('untouched',5),b=listing('untouched',5,true);
    const stores=await Promise.all([stage('overlap-1',[a],'q1'),stage('overlap-2',[b],'q2')]);
    assert.equal((await loadScoutCandidateWorkSummary(runtime,10)).due,1);
    const won=(await Promise.all(stores.map(store=>store.claimDue({dependencyKey:'same'})))).flat();
    assert.equal(won.length,1);
    const saved=await q('SELECT raw_candidate FROM scout_candidate_memberships WHERE candidate_key=$1 ORDER BY search_fingerprint',[candidateKey(a)]);
    assert.deepEqual(saved.map(row=>row.raw_candidate),[a,b]);
    assert.equal((await loadScoutCandidateWorkSummary(runtime,10)).due,0);
  });
  await t.test('026H separate unit, different street direction and different company on shared domain stay eligible',async()=>{
    const rows=[listing('upstairs',1,true,'7-B'),{...listing('different',2),name:'Separate Factory'},
      {...listing('south',3),location:legacy.location.replace('North','South')}];
    const store=await stage('distinct',rows,'separate');
    assert.deepEqual(await observe(runtime,store,'fresh'),{summary:3,due:3,claimed:['different','south','upstairs']});
  });
  await t.test('026H earlier full direction plus switched building and floor order still blocks an uncertain provider attempt',async()=>{
    const {name,domain,location}=listing('prior-provider',7);
    await q(`INSERT INTO api_usage_events(id,provider,agent_name,tenant_id,operation,status,pricing_basis,usage)
      VALUES(gen_random_uuid(),'hunter','fixture',10,'domain_search','uncertain','fixture',$1)`,[{name,domain,location}]);
    const store=await stage('uncertain',[listing('renewed-provider',7,true)],'again');
    assert.deepEqual(await observe(runtime,store,'fresh'),{summary:0,due:0,claimed:[]});
  });
  await t.test('026H an incomplete historical site with a different Place ID holds the matching business',async()=>{
    const prior=listing('older-id',9);
    await q(`INSERT INTO api_usage_events(id,provider,agent_name,tenant_id,operation,status,pricing_basis,usage)
      VALUES(gen_random_uuid(),'hunter','fixture',10,'domain_search','uncertain','fixture',$1)`,
      [{...prior,location:'409 North Grove, Manchester, NH 03101'}]);
    const store=await stage('ambiguous',[listing('changed-id',9,true)],'again');
    assert.deepEqual(await observe(runtime,store,'fresh'),{summary:0,due:0,claimed:[]});
  });
  assert.deepEqual(await snapshot(),before);
  assert.equal(guard.attempts(),0);
  assert.deepEqual(await q('SELECT * FROM acquisition_outbound_items'),[]);
  assert.deepEqual(await q('SELECT * FROM prospects'),[]);
});
