'use strict';
// 026K synthetic structural validation. Use a local disposable cluster only.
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
} else require('node:test').test('026K DNS history across ticket and locked admission paths',
 {timeout:90000},async t=>{
  const server=await startDisposablePostgres('scout-k-');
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
  const listing=(n,tag='new')=>({
    placeId:tag+'-'+n,name:'Range Fabricators '+n,domain:'range'+n+'.example.org',
    location:(500+n)+' Mill Road, Suite 3-A, Manchester, NH 03101',
  });
  const dotted=(n,tag)=>({...listing(n,tag),domain:listing(n).domain+'.'});
  const old=[dotted(1,'old'),listing(2,'old'),dotted(3,'old'),dotted(4,'old'),dotted(5,'old')];
  const first=await stage('old',old,'old');
  assert.equal((await first.claimDue({dependencyKey:'initial'})).length,old.length);
  const eligible=[
    {...listing(3),domain:'branch.'+listing(3).domain},
    {...listing(4),location:listing(4).location.replace('3-A','3-B')},
    {...listing(5),name:'Unrelated Tenant'},
    {...listing(6,'same'),website:'https://www.'+listing(6).domain+'./about'},
  ];
  await stage('unfinished',[dotted(6,'same')],'initial');
  await q("INSERT INTO agent_actions VALUES(10,'scout_acquisition_operator_review',$1,'pending')",[dotted(7,'pending')]);
  await q(`INSERT INTO api_usage_events(id,provider,agent_name,tenant_id,operation,status,pricing_basis,usage)
    VALUES(gen_random_uuid(),'hunter','fixture',10,'domain_search','uncertain','fixture',$1)`,[dotted(8,'used')]);
  await q(`INSERT INTO acquisition_candidate_decisions(id,tenant_id,candidate_id,disposition,record,record_hash)
    VALUES('terminal','10','earlier','reject',$1,'test')`,[{candidate:dotted(9,'earlier')}]);
  await q("INSERT INTO companies(client_id,name,website) VALUES(10,'Separate registered name',$1)",['https://'+dotted(10).domain+'/']);
  await q("INSERT INTO acquisition_outbound_lifecycle VALUES('10',null,true,'dnc',$1)",['hold@'+dotted(11).domain]);
  for(const n of [12,13]) {
    const {domain,name}=dotted(n);
    const address=(500+n)+' mill rd ste 3-a manchester nh 03101';
    const identity=n===12?{business:hash([name.toLowerCase(),domain,address])}:
      {name:hash(name.toLowerCase()),domain:hash(domain),premises:hash(address)};
    await q("INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload) VALUES($1,'10','retired','scout_autonomous_candidate',$2)",
      ['digest-'+n,{identity}]);
  }
  const queued=dotted(14,'retained');
  await q(`INSERT INTO scout_unenriched(client_id,company,domain,website_url,location,vertical,source,enrichment_attempts,notes)
    VALUES(10,$1,$2,$3,$4,'manufacturer','max_buffer_replenishment',3,'Discovery')`,
    [queued.name,queued.domain,'https://'+queued.domain+'/',queued.location]);
  const blocked=[listing(1),dotted(2),...[7,8,9,10,11,12,13,14].map(i=>listing(i))];
  const saved=()=>Promise.all([
    q("SELECT * FROM scout_candidate_work WHERE search_fingerprint='old' ORDER BY candidate_key"),
    q("SELECT * FROM scout_candidate_memberships WHERE search_fingerprint='old' ORDER BY candidate_key"),
    ...['acquisition_outbound_events','acquisition_candidate_decisions','agent_actions','api_usage_events',
      'companies','acquisition_outbound_lifecycle','scout_unenriched'].map(table=>q('SELECT * FROM '+table+' ORDER BY 1')),
  ]);
  const before=await saved();
  const store=await stage('successor',[...eligible,...blocked],'different-query');
  const inspect=async raw=>{
    const conn=await runtime.connect();
    try {
      await conn.query('BEGIN');
      await check(conn,{now:new Date(Date.now()+60000)},raw,{stage:'first_party_qualification',
        fence:'current',identity:{place:hash(raw.placeId),candidateKey:candidateKey(raw)}});
      return 'eligible';
    } catch(e) {
      if(!e.history) throw e;
      return e.history.blockedBy[0];
    } finally {await conn.query('ROLLBACK');conn.release()}
  };
  const holds={};
  for(const raw of [...blocked,...eligible]) holds[raw.placeId]=await inspect(raw);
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
  const unchanged=JSON.stringify(before)===JSON.stringify(await saved());
  const external=guard.attempts(),outbound=(await q('SELECT * FROM acquisition_outbound_items')).length;
  t.diagnostic('HOSTS '+JSON.stringify({holds,summary,due,winners,restarts,unchanged,external,outbound}));
  await t.test('026K membership, receipts, prior work, suppression and ownership block admission',()=>{
    for(const raw of blocked) assert.notEqual(holds[raw.placeId],'eligible',raw.placeId);
    assert.equal(holds['new-7'],'discovery_operator_review');
    assert.equal(holds['new-8'],'prior_provider_attempt');
    assert.equal(holds['new-9'],'prior_queue_decision');
    assert.equal(holds['new-10'],'ownership');
    assert.equal(holds['new-11'],'suppression');
  });
  await t.test('026K other subdomain, suite, business and unfinished exact ID may each progress once',()=>{
    for(const raw of eligible) assert.equal(holds[raw.placeId],'eligible',raw.placeId);
    assert.deepEqual([summary,due,winners],[4,4,eligible.map(r=>r.placeId).sort()]);
    assert.deepEqual(restarts,[0,1].map(()=>({summary:0,due:0,claimed:[]})));
  });
  await t.test('026K original facts, keys and earlier records are retained',async()=>{
    assert.deepEqual([unchanged,external,outbound],[true,0,0]);
    for(const raw of [...eligible,...blocked]) {
      const rows=await q("SELECT raw_candidate FROM scout_candidate_memberships WHERE search_fingerprint='successor' AND candidate_key=$1",[candidateKey(raw)]);
      assert.deepEqual(rows,[{raw_candidate:raw}]);
    }
    assert.deepEqual(await q('SELECT * FROM prospects'),[]);
  });
});
