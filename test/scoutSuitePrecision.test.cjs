'use strict';
// 026J synthetic structural validation. Use a local disposable cluster only.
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
} else require('node:test').test('026J historical identity across tickets and locked admission',
 {timeout:90000},async t=>{
  const server=await startDisposablePostgres('scout-j-');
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
  const listing=(n,unit='',suffix='',id='new')=>({
    placeId:id+'-'+n,name:'Summit Tools '+n+suffix,domain:'summit'+n+'.example.org',
    location:(320+n)+' River Road'+(unit?', Suite '+unit:'')+', Manchester, NH 03101',
  });
  const old=[listing(1,'7-A','','prior'),listing(2,'','','prior'),listing(3,'12',' Limited','prior'),
    listing(4,'3',' Limited Liability Company','prior'),listing(5,'9-A','','prior')];
  const history=await stage('original',old,'first');
  assert.equal((await history.claimDue({dependencyKey:'initial'})).length,old.length);
  await q("INSERT INTO agent_actions VALUES(10,'scout_acquisition_operator_review',$1,'pending')",
    [listing(6,'14','','operator')]);
  await q(`INSERT INTO api_usage_events(id,provider,agent_name,tenant_id,operation,status,pricing_basis,usage)
    VALUES(gen_random_uuid(),'hunter','fixture',10,'domain_search','uncertain','fixture',$1)`,
    [listing(7,'','','uncertain')]);
  await q("INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload) VALUES($1,'10','retired','scout_autonomous_candidate_rejected',$2)",
    ['historical',{candidate:listing(8,'7-C',' Limited','prior')}]);
  const disputed=[listing(1),listing(2,'7-A'),listing(3,'12',' Ltd.'),listing(4,'3',' LLC'),listing(6),listing(7,'22'),listing(8)];
  // Older captures could store only a compound digest or the three
  // separate digests and omit the suite now supplied by the provider.
  for(const n of [10,11]) {
    const candidate=listing(n,'15-B',' Ltd.');
    const label='summit tools '+n+' limited';
    const address=(320+n)+' river rd manchester nh 03101';
    const identity=n===10 ? {business:hash([label,candidate.domain,address])} :
      {name:hash(label),domain:hash(candidate.domain),premises:hash(address)};
    await q("INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload) VALUES($1,'10','retired','scout_autonomous_candidate',$2)",
      ['digest-'+n,{identity}]);
    disputed.push(candidate);
  }
  const distinct=listing(5,'9-B');
  const untouched=listing(9,'4-A',' Ltd.','same');
  const saved=()=>Promise.all([
    q("SELECT * FROM scout_candidate_work WHERE search_fingerprint='original' ORDER BY candidate_key"),
    q("SELECT * FROM scout_candidate_memberships WHERE search_fingerprint='original' ORDER BY candidate_key"),
    q("SELECT * FROM acquisition_outbound_events ORDER BY id"),q("SELECT * FROM agent_actions"),q("SELECT * FROM api_usage_events"),
  ]);
  const before=await saved();
  await stage('unfinished',[{...untouched,name:'Summit Tools 9 Limited'}],'unfinished');
  const successor=await stage('successor',[...disputed,distinct,untouched],'replacement');
  // Observe the locked admission guard before any new ticket can
  // change a row. Deliberately roll back each simulated request.
  const inspect=async raw=>{
    const conn=await runtime.connect();
    try {
      await conn.query('BEGIN');
      await check(conn,{now:new Date(Date.now()+60000)},raw,{stage:'first_party_qualification',
        fence:'current',identity:{place:hash(raw.placeId),candidateKey:candidateKey(raw)}});
      return 'eligible';
    } catch(e) {
      if(e.code!=='scout_queue_intake_history') throw e;
      return e.history.blockedBy[0];
    } finally {await conn.query('ROLLBACK');conn.release()}
  };
  const holds={};
  for(const raw of [...disputed,distinct,untouched]) holds[raw.placeId]=await inspect(raw);
  const summary=(await loadScoutCandidateWorkSummary(runtime,10)).due;
  const due=(await successor.snapshot()).due;
  const winners=(await Promise.all([successor,ticket(runtime,'successor')].map(store=>
    store.claimDue({dependencyKey:'changed'})))).flat().map(r=>r.members[0].placeId).sort();
  const uri=new URL(local.href);
  uri.username='pulseforge_runtime';
  const restarts=await Promise.all([0,1].map(async()=>{
    const {stdout}=await execFile(process.execPath,[__filename,'--fresh-worker'],{
      timeout:30000,env:{...process.env,DISPOSABLE_URI:uri.href}});
    return JSON.parse(stdout.match(/^RESTART (.+)$/m)[1]);
  }));
  const unchanged=JSON.stringify(before)===JSON.stringify(await saved());
  const external=guard.attempts(),outbound=(await q('SELECT * FROM acquisition_outbound_items')).length;
  t.diagnostic('PRECISION '+JSON.stringify({holds,summary,due,winners,restarts,unchanged,external,outbound}));
  await t.test('026J admission holds partial suites and historical work before qualification',()=>{
    for(const raw of disputed) assert.notEqual(holds[raw.placeId],'eligible',raw.placeId);
    assert.deepEqual([holds['new-1'],holds['new-2']],Array(2).fill('unresolved_premises_precision'));
    assert.deepEqual([holds['new-3'],holds['new-4']],Array(2).fill('unresolved_provider_identity'));
    assert.deepEqual([holds['new-6'],holds['new-7'],holds['new-8']],
      ['discovery_operator_review','prior_provider_attempt','prior_attempt_or_intake']);
    for(const raw of [distinct,untouched]) assert.equal(holds[raw.placeId],'eligible',raw.placeId);
  });
  await t.test('026J only exact untouched identity and distinct confirmed suite may win once',()=>{
    assert.deepEqual([summary,due,winners],[2,2,[distinct.placeId,untouched.placeId].sort()]);
    assert.deepEqual(restarts,[0,1].map(()=>({summary:0,due:0,claimed:[]})));
  });
  await t.test('026J immutable prior evidence and no external operations',async()=>{
    assert.deepEqual([unchanged,external,outbound],[true,0,0]);
    assert.deepEqual(await q('SELECT * FROM prospects'),[]);
    for(const raw of disputed){
      const {raw_candidate}= (await q("SELECT raw_candidate FROM scout_candidate_memberships WHERE search_fingerprint='successor' AND candidate_key=$1",[candidateKey(raw)]))[0];
      assert.deepEqual(raw_candidate,raw);
    }
  });
});
