'use strict';
// 026F synthetic postal validation. Use a local disposable cluster only.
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
} else require('node:test').test('026F postal history through competing claims, successor fingerprints and fresh workers',
 {timeout:90000},async t=>{
  const server=await startDisposablePostgres('scout-f-');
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
  const listing=(placeId,i,extension='',unit='7-A')=>({
    placeId,name:'Regional Metals '+i,domain:'metals'+i+'.example.org',
    location:(300+i)+' Grove Street, Suite '+unit+', Manchester, NH 03101'+extension,
  });
  const first=[listing('old-a',1),listing('old-b',2,'-7124'),listing('old-c',3,'-4123')];
  const original=await stage('primary',first,'initial');
  assert.equal((await original.claimDue({dependencyKey:'init'})).length,3);
  const prior=async()=>Promise.all(['scout_candidate_work','scout_candidate_memberships'].map(table=>
    q("SELECT * FROM "+table+" WHERE search_fingerprint='primary' ORDER BY candidate_key")));
  const before=await prior();
  const variants=[listing('changed-a',1,'-7124'),listing('changed-b',2),listing('changed-c',3,'-1199')];
  const next=await stage('successor',variants,'rediscovery');
  const initial=(await next.snapshot()).due;
  const summary=(await loadScoutCandidateWorkSummary(runtime,10)).due;
  const claims=(await Promise.all([next,ticket(runtime,'successor')].map(s=>s.claimDue({dependencyKey:'new'})))).flat();
  const uri=new URL(local.href);
  uri.username='pulseforge_runtime';
  async function restartWorker() {
    const {stdout}=await execFile(process.execPath,[__filename,'--fresh-worker'],{
      timeout:30000,env:{...process.env,DISPOSABLE_URI:uri.href}});
    return JSON.parse(stdout.match(/^RESTART (.+)$/m)[1]);
  }
  const restarts=await Promise.all([restartWorker(),restartWorker()]);
  const unchanged=JSON.stringify(before)===JSON.stringify(await prior());
  t.diagnostic('POSTAL '+JSON.stringify({initial,summary,claims:claims.length,restarts,unchanged}));
  assert.ok(unchanged);
  assert.deepEqual([initial,summary,claims.length],[0,0,0]);
  assert.deepEqual(restarts,[0,1].map(()=>({summary:0,due:0,claimed:[]})));
  await t.test('distinct unit and unrelated operator remain independently claimable',async()=>{
    const rows=[listing('separate',1,'-7124','7-B'),{...listing('independent',2),name:'Clear Water Precision',domain:'clear.example.org'}];
    const store=await stage('distinct',rows,'units');
    assert.deepEqual(await observe(runtime,store,'untouched'),{summary:2,due:2,claimed:['independent','separate']});
  });
  await t.test('a ZIP5 cannot bridge contradictory extensions of the same Place ID',async()=>{
    for(const [i,ext] of ['-4256','','-5902'].entries()) await stage('conflict-'+i,[listing('same',4,ext)],'query'+i);
    const conflict=ticket(runtime,'conflict-1');
    assert.deepEqual(await observe(runtime,conflict,'changed'),{summary:0,due:0,claimed:[]});
    const discovery=fromRepo('./services/scoutDiscoveryProtection');
    const state=await discovery.history(runtime);
    const place=fromRepo('./services/scoutBoundedAcquisitionBudget').hash('same');
    assert.equal(state.hold(listing('same',4),place),'unresolved_postal_extension');
  });
  await t.test('compatible precision without attempts is eligible once, without overwriting membership',async()=>{
    const raw=listing('ready',5,'-1104');
    const a=await stage('eligible-a',[raw],'eligible-source');
    const b=await stage('eligible-b',[listing('ready',5)],'eligible-again');
    assert.equal((await a.snapshot()).due,1);
    assert.equal((await b.snapshot()).due,1);
    assert.equal((await loadScoutCandidateWorkSummary(runtime,10)).due,1);
    const won=(await Promise.all([a,b].map(s=>s.claimDue({dependencyKey:'same'})))).flat();
    assert.equal(won.length,1);
    const saved=await q("SELECT raw_candidate FROM scout_candidate_memberships WHERE candidate_key=$1 ORDER BY search_fingerprint",[candidateKey(raw)]);
    assert.deepEqual(saved.map(r=>r.raw_candidate),[raw,listing('ready',5)]);
    assert.equal((await loadScoutCandidateWorkSummary(runtime,10)).due,0);
  });
  await t.test('usage and decision containing only the complete business facts still hold postal aliases',async()=>{
    const used=listing('provider',6,'-9904'),decided=listing('decision',7);
    const facts=({name,domain,location})=>({company:name,domain,location});
    await q(`INSERT INTO api_usage_events(id,provider,agent_name,tenant_id,operation,status,pricing_basis,usage)
      VALUES(gen_random_uuid(),'hunter','fixture',10,'domain_search','uncertain','fixture',$1)`,[facts(used)]);
    await q(`INSERT INTO acquisition_candidate_decisions(id,tenant_id,candidate_id,disposition,record,record_hash)
      VALUES('prior','10','legacy','reject',$1,'fixture')`,[facts(decided)]);
    const store=await stage('historic',[listing('candidate-1',6),listing('candidate-2',7,'-2219')],'history');
    assert.deepEqual(await observe(runtime,store,'new'),{summary:0,due:0,claimed:[]});
  });
  await t.test('an attempted business receipt survives a different provider ID and postal precision',async()=>{
    const listingBefore=listing('receipt-old',9,'-4509');
    const business=fromRepo('./services/scoutDiscoveryProtection').premisesKey(listingBefore);
    const identity={candidateKey:candidateKey(listingBefore),business};
    await q("INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload) VALUES('historical','10','expired','scout_autonomous_candidate',$1)",
      [{authority:'prior-authority',identity}]);
    const store=await stage('receipt',[listing('receipt-new',9)],'replacement');
    assert.deepEqual(await observe(runtime,store,'changed'),{summary:0,due:0,claimed:[]});
  });
  await t.test('a review committed while claims are selected wins the locked recheck',async()=>{
    const raw=listing('late',8);
    const store=await stage('late',[raw],'late');
    assert.equal((await store.snapshot()).due,1);
    const client=await runtime.connect();
    let added=false;
    try{
      await client.query('BEGIN');
      const db={async query(sql,params) {
        const result=await client.query(sql,params);
        if(!added && sql.includes('FOR UPDATE SKIP LOCKED')) {
          added=true;
          await q("INSERT INTO agent_actions VALUES(10,'scout_acquisition_operator_review',$1,'pending')",
            [listing('other-place',8,'-5432')]);
        }
        return result;
      }};
      assert.deepEqual(await store.claimDue({db,dependencyKey:'current'}),[]);
      assert.ok(added);
      await client.query('COMMIT');
    } catch(e){await client.query('ROLLBACK');throw e} finally {client.release()}
    assert.equal((await store.snapshot()).due,0);
  });
  assert.deepEqual(await prior(),before);
  assert.equal(guard.attempts(),0);
  assert.deepEqual(await q('SELECT * FROM acquisition_outbound_items'),[]);
  assert.deepEqual(await q('SELECT * FROM prospects'),[]);
});
