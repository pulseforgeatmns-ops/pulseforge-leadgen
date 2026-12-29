'use strict';
// 026E additional synthetic validation. Use a local disposable cluster only.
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
} else require('node:test').test('026E supplemental restricted ticket history across fingerprints, workers and tenant boundary',
 {timeout:90000},async t=>{
  const server=await startDisposablePostgres('scout-e-');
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
  const rows=['decided','uncertain','exhausted','held','terminal','new'].map((placeId,i)=>({
    placeId,name:'Synthetic Foundry '+i,domain:placeId+'.example.org',location:(76+i)+' Elm Street, Manchester, NH 03101',
  }));
  const stage=async(fingerprint,raw,queryKey,tenant='10')=>{
    await q(`INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
      VALUES($1,$2,$3,'v1','fetched',$4::jsonb)`,[tenant,fingerprint,queryKey,JSON.stringify(raw)]);
    const store=ticket(runtime,fingerprint,tenant);
    await store.transferQuery(queryKey);
    return store;
  };
  const keys=rows.map(r=>candidateKey(r));
  await q(`INSERT INTO acquisition_candidate_decisions(id,tenant_id,candidate_id,disposition,record,record_hash)
    VALUES('synthetic','10',$1,'reject','{}','fixture')`,[keys[0]]);
  await q(`INSERT INTO api_usage_events(id,provider,agent_name,tenant_id,operation,status,reserved_usd,pricing_basis,usage)
    VALUES(gen_random_uuid(),'hunter','fixture',10,'domain_search','uncertain',0.0245,'fixture',$1)`,[{candidateKey:keys[1]}]);
  for(const i of [2,4]) {
    const r=rows[i];
    const notes=i===2?'Discovered | buyer_evidence_completion: '+JSON.stringify({attempts:3,autonomousExhausted:true,
      lastResearchAt:'2026-11-21',pathsAttempted:['/','/about','/team']}):'Discovery | queue_terminal: exhausted';
    await q(`INSERT INTO scout_unenriched(client_id,company,domain,website_url,location,vertical,source,enrichment_attempts,notes)
      VALUES(10,$1,$2,$3,$4,'manufacturer','max_buffer_replenishment',0,$5)`,[r.name,r.domain,'https://'+r.domain+'/',r.location,notes]);
  }
  await q("INSERT INTO agent_actions VALUES(10,'scout_acquisition_operator_review',$1,'pending')",[{candidateKey:keys[3]}]);
  const protectedRows=async()=>Promise.all(['api_usage_events','scout_unenriched','acquisition_candidate_decisions',
    'agent_actions','acquisition_outbound_items','prospects'].map(table=>q('SELECT * FROM '+table+' t ORDER BY to_jsonb(t)::text')));
  const before=await protectedRows();
  const first=await stage('primary',rows.slice(0,5),'history');
  const excluded=await first.snapshot({dependencyKey:'initial'});
  const control=await loadScoutCandidateWorkSummary(runtime,10);
  await stage('primary',[rows[5]],'eligible');
  const snapshot=await first.snapshot({dependencyKey:'initial'});
  const summary=await loadScoutCandidateWorkSummary(runtime,10);
  const workers=await Promise.all([first,ticket(runtime,'primary')].map(s=>s.claimDue({dependencyKey:'initial',limit:1})));
  const claimed=workers.flat().map(c=>c.members[0].placeId).sort();
  const work=await q("SELECT candidate_key,attempts FROM scout_candidate_work WHERE tenant_id='10' AND attempts>0");
  const renamed=rows.map((r,i)=>i<2?{...r,name:'Renamed '+i,domain:'changed'+i+'.example.org',
    location:(200+i)+' Main Street, Manchester, NH 03101'}:r);
  await stage('successor',renamed,'successor-query');
  const uri=new URL(local.href);
  uri.username='pulseforge_runtime';
  async function fresh() {
    const {stdout}=await execFile(process.execPath,[__filename,'--fresh-worker'],{
      timeout:30000,env:{...process.env,DISPOSABLE_URI:uri.href}});
    return JSON.parse(stdout.match(/^RESTART (.+)$/m)[1]);
  }
  const restarts=await Promise.all([fresh(),fresh()]);
  const other=await observe(runtime,await stage('other',rows,'other','12'),'ordinary');
  const afterRows=await protectedRows();
  const evidence={excludedSnapshot:excluded.due,excludedSummary:control.due,mixedSnapshot:snapshot.due,
    mixedSummary:summary.due,claimed,restarts,other,unchanged:JSON.stringify(afterRows)===JSON.stringify(before),
    external:guard.attempts(),outbound:afterRows[4].length};
  t.diagnostic('ELIGIBILITY '+JSON.stringify(evidence));
  assert.deepEqual(afterRows,before);
  assert.deepEqual(other,{summary:6,due:6,claimed:rows.map(r=>r.placeId).sort()});
  assert.deepEqual([guard.attempts(),afterRows[4].length,afterRows[5].length],[0,0,0]);
  assert.deepEqual([excluded.due,control.due,snapshot.due,summary.due],[0,0,1,1]);
  assert.deepEqual(claimed,['new']);
  assert.deepEqual(work,[{candidate_key:keys[5],attempts:'1'}]);
  for(const result of restarts) assert.deepEqual(result,{summary:0,due:0,claimed:[]});
  await t.test('pending work counts once globally and only one fingerprint wins',async()=>{
    const fresh={...rows[5],placeId:'equal-work',name:'Harbor Alloy',domain:'harbor.example.org',
      location:'80 Pine Lane, Manchester, NH 03101'};
    const a=await stage('sibling-a',[fresh],'a');
    const b=await stage('sibling-b',[fresh],'b');
    assert.equal((await a.snapshot()).due,1);
    assert.equal((await b.snapshot()).due,1);
    assert.equal((await loadScoutCandidateWorkSummary(runtime,10)).due,1);
    const calls=await Promise.all([a,b].map(s=>s.claimDue({dependencyKey:'replay'})));
    assert.equal(calls.flat().length,1);
    assert.equal((await loadScoutCandidateWorkSummary(runtime,10)).due,0);
  });
  await t.test('standalone domain, name or street matches do not transfer a terminal decision',async()=>{
    const different=['domain','name','location'].map((k,i)=>({
      placeId:'distinct-'+i,name:'Orchard Foundry '+i,domain:'orchard-'+i+'.example.org',
      location:(600+i)+' Elm Road, Manchester, NH 03101',[k]:rows[4][k],
    }));
    const next=await stage('distinct',different,'distinct');
    assert.deepEqual(await observe(runtime,next,'synthetic'),{summary:3,due:3,claimed:different.map(r=>r.placeId)});
  });
  await t.test('authority change and new listing cannot release a hold, ownership or suppression',async()=>{
    const listing=(placeId,i)=>({placeId,name:'Reserved Foundry '+i,domain:placeId+'.example.org',
      location:(100+i)+' Pine Lane, Manchester, NH 03101'});
    const block=['flagged','officer','previous','inflight','historical'].map(listing);
    await q("INSERT INTO acquisition_outbound_lifecycle(tenant_id,suppressed,state,email) VALUES('10',true,'dnc',$1)",['ops@'+block[0].domain]);
    await q('INSERT INTO ao_leads(id,client_id,business_name) VALUES(1,10,$1)',[block[1].name]);
    await q("INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload) VALUES('ref','10','previous','scout_autonomous_candidate',$1)",
      [{authority:'prior-authority',identity:{candidateKey:candidateKey(block[2])}}]);
    await q(`INSERT INTO api_usage_events(id,tenant_id,provider,agent_name,operation,status,pricing_basis,usage)
      VALUES(gen_random_uuid(),10,'hunter','fixture','domain_search','reserved','fixture',$1)`,
      [{identity:{place:fromRepo('./services/scoutBoundedAcquisitionBudget').hash(block[3].placeId)}}]);
    await q(`INSERT INTO acquisition_candidate_decisions(id,tenant_id,candidate_id,disposition,record,record_hash)
      VALUES('past','10','unlinked','pursue',$1,'fixture')`,[{company:block[4].name,domain:block[4].domain,location:block[4].location}]);
    const before=await protectedRows();
    const store=await stage('post-authority',block,'new');
    assert.deepEqual(await observe(runtime,store,'changed'),{summary:0,due:0,claimed:[]});
    assert.deepEqual(await protectedRows(),before);
  });
  await t.test('a decision committed between selection and provider lock is rechecked',async()=>{
    const raw={placeId:'late',name:'Late Entry',domain:'late.example.org',location:'32 Orange St, Manchester, NH 03101'};
    const store=await stage('interleaving',[raw],'late');
    assert.equal((await store.snapshot()).due,1);
    const c=await runtime.connect();
    try {
      await c.query('BEGIN');
      let injected=false;
      const db={async query(sql,params){
        const result=await c.query(sql,params);
        if(!injected && sql.includes('FOR UPDATE SKIP LOCKED')) {
          injected=true;
          await q(`INSERT INTO acquisition_candidate_decisions(id,tenant_id,candidate_id,disposition,record,record_hash)
            VALUES('late','10',$1,'reject','{}','fixture')`,[candidateKey(raw)]);
        }
        return result;
      }};
      const claims=await store.claimDue({db,dependencyKey:'fresh'});
      assert.ok(injected);
      assert.deepEqual(claims,[]);
      await c.query('COMMIT');
    } catch(e) {await c.query('ROLLBACK'); throw e} finally {c.release()}
    assert.equal((await store.snapshot()).due,0);
    assert.equal((await loadScoutCandidateWorkSummary(runtime,10)).due,0);
  });
  assert.equal(guard.attempts(),0);
  assert.deepEqual(await q('SELECT * FROM acquisition_outbound_items'),[]);
});
