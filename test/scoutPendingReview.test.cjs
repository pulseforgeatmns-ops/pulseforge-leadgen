'use strict';
// A restricted client owns each write. The setup role supplies schema,
// resets isolated cases and independently observes pg_blocking_pids.
const assert=require('node:assert/strict');
const test=require('node:test');
const repo=require('node:module').createRequire(process.cwd()+'/package.json');
const {startDisposablePostgres}=repo('./test/helpers/disposablePostgres');
const {createTrackedPostgresPool,closePostgresFixture}=repo('./test/helpers/closePostgresPool');
const guard=repo('./test/helpers/denyExternalProviders.cjs');
const lifecycle=repo('./services/scoutCandidateEvidenceLifecycle');
const completion=repo('./services/scoutFacilityBuyerEvidenceCompletion');
const {candidateKey}=repo('./services/scoutCandidateTickets');
const {loadOperatorReviews}=repo('./services/scoutHistoricalEligibility');
const {createHash}=require('node:crypto');
const notes=' | facility_decision: {"admission":{"status":"admitted","downstreamAuthorized":true}}'+
  ' | business_evidence: {"evidence":[{"source":"company_website","statement":"Commercial warehouse location."}]}'+
  ' | buyer_evidence_completion: '+JSON.stringify({version:completion.COMPLETION_VERSION,
    attempts:3,autonomousExhausted:true,crawlComplete:true,pathsAttempted:Array(3).fill('no_evidence')});
const base={company:'Copper Mill LLC',location:'58 Lake Road, Suite 2-A, Nashua, NH 03060',domain:'copper.example.org'};
const alias={company:'Copper Mill Incorporated',location:'58 Lake Rd Ste 2-A, Nashua, NH 03060',domain:'www.copper.example.org.'};
const other={...base,company:'Silver Carpentry'};
const suite={...base,location:base.location.replace('2-A','2-B')};
const site={...base,location:base.location.replace('58','59')};
const place='copper-facility',key=candidateKey({placeId:place});
function ticket(db,raw=base,tenant=10,ref=key) {
  const packet=lifecycle.buildOperatorReviewPackage({company:{...raw,_scoutWorkMeta:{candidateKey:ref}},
    admissionContext:{tenantId:String(tenant)}});
  return lifecycle.persistOperatorReviewAction(db,tenant,packet);
}
async function facility(db,subject=base) {
  const record={client_id:10,vertical:'managed_facilities',notes,website_url:'https://'+subject.domain+'/',...subject};
  const out=await completion.attemptBuyerEvidenceCompletionBeforeBouncer(db,record,
    {admissionContext:{tenantId:'10',cities:['Nashua']}});
  assert.equal(out.telemetry.researchAttempted,0);
  assert.equal(out.deferral?.reason,'operator_review_required');
  return out;
}
test('026O isolated pending review transactions',{timeout:90000},async t=>{
  const server=await startDisposablePostgres('scout-pending-');
  const local=new URL(server.connectionString);
  assert.equal(local.hostname,'127.0.0.1');
  const setup=createTrackedPostgresPool({connectionString:local.href});
  const q=async (sql,args)=>(await setup.query(sql,args)).rows;
  let pool;
  try {
    await q("CREATE TABLE agent_actions(id UUID PRIMARY KEY DEFAULT gen_random_uuid(),created_by text,action_type text NOT NULL,"+
      "title text NOT NULL,description text NOT NULL,payload jsonb,status text DEFAULT 'pending',client_id int,created_at timestamptz DEFAULT now())");
    pool=await repo('./test/helpers/scoutOrdinaryIntake.cjs').restrictedRuntime(t,local,q);
  } finally {
    // Node runs after hooks in registration order. Close runtime first.
    t.after(()=>closePostgresFixture(setup,server));
  }
  const rows=()=>q("SELECT id,payload,client_id FROM agent_actions WHERE status='pending'");
  async function scenario(label,run) {
    await t.test(label,async sub=>{
      await q('TRUNCATE agent_actions');
      const detail={label};
      try {await run(detail)}
      finally {
        const pending=await rows();
        detail.pending=pending.map(r=>[r.client_id,r.payload.company,r.payload.domain,r.payload.location]).sort();
        detail.external=guard.attempts();
        sub.diagnostic('PENDING_O '+JSON.stringify(detail));
        assert.equal(detail.external,0);
      }
    });
  }
  for(const [label,branch] of Object.entries({other,suite,site})) for(const reverse of [false,true])
    await scenario('split '+label+' '+(reverse?'reverse':'forward'),async()=>{
      for(const item of reverse?[branch,base,branch]:[base,branch,base]) await facility(pool,item);
      const saved=await rows();
      assert.equal(saved.length,2);
      assert.equal(new Set(saved.map(r=>r.payload.candidateKey)).size,2);
      const holds=await loadOperatorReviews(pool);
      assert.ok(holds.matches(alias,[]) && holds.matches(branch,[]));
      assert.equal(holds.matches({...base,company:'Different Owner'},[]),false);
    });
  await scenario('same canonical profile, different spelling',async()=>{
    await facility(pool,base); await facility(pool,alias);
    assert.equal((await rows()).length,1);
  });
  await scenario('historical facility action still covers only its own profile',async()=>{
    const candidate=createHash('sha256').update('10:'+base.domain).digest('hex');
    await ticket(pool,base,10,candidate);
    await facility(pool,alias);
    assert.equal((await rows()).length,1);
    await facility(pool,site);
    assert.equal((await rows()).length,2);
    assert.ok((await loadOperatorReviews(pool)).matches(other,[candidate]));
  });
  await scenario('missing suite and conflicting extensions cannot subsume a complete site',async()=>{
    const a={...base,location:base.location+'-1010'};
    for(const record of [a,{...base,location:base.location+'-2020'},{...base,location:base.location.replace(', Suite 2-A','')}])
      await facility(pool,record);
    assert.equal((await rows()).length,3);
    assert.ok((await loadOperatorReviews(pool)).matches(base,[]));
  });
  await scenario('incomplete site cannot swallow a complete review',async()=>{
    await facility(pool,{...base,location:'Nashua, NH'});
    await facility(pool,site);
    assert.equal((await rows()).length,2);
    assert.ok((await loadOperatorReviews(pool)).matches(base,[]));
    assert.ok(!(await loadOperatorReviews(pool)).matches(other,[]));
  });
  await scenario('domain alone cannot attest a business',async()=>{
    await assert.rejects(facility(pool,{...base,company:'',location:null}),{code:'scout_operator_review_unconfirmed'});
    assert.equal((await rows()).length,0);
  });
  await scenario('provider key conflicts are not merged',async()=>{
    await ticket(pool); await ticket(pool,alias,10,candidateKey({placeId:'another-provider-record'}));
    assert.equal((await rows()).length,2);
  });
  await scenario('tenant mismatch is refused',async()=>{
    const packet=lifecycle.buildOperatorReviewPackage({company:{...base,_operatorReviewCandidateKey:key},admissionContext:{tenantId:'11'}});
    await assert.rejects(lifecycle.persistOperatorReviewAction(pool,10,packet),{code:'scout_operator_review_unconfirmed'});
    assert.equal((await rows()).length,0);
  });
  await scenario('empty INSERT returning result is not a confirmed review',async()=>{
    await q("CREATE FUNCTION skip_review() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$");
    await q("CREATE TRIGGER suppress_insert BEFORE INSERT ON agent_actions FOR EACH ROW EXECUTE FUNCTION skip_review()");
    try {
      await assert.rejects(facility(pool),{code:'scout_operator_review_unconfirmed'});
      await assert.rejects(ticket(pool),{code:'scout_operator_review_unconfirmed'});
      assert.equal((await rows()).length,0);
    } finally {await q('DROP TRIGGER suppress_insert ON agent_actions')}
  });
  await scenario('no database cannot confirm a pending review',async()=>{
    await assert.rejects(facility(null),{code:'scout_operator_review_unconfirmed'});
  });
  await scenario('two preexisting matching actions require reconciliation',async()=>{
    await facility(pool);
    await q('INSERT INTO agent_actions(action_type,title,description,payload,client_id) SELECT action_type,title,description,payload,client_id FROM agent_actions');
    await assert.rejects(facility(pool),{code:'scout_operator_review_unconfirmed'});
    assert.equal((await rows()).length,2);
  });
  await scenario('terminal action stays intact when a fresh explicit review is requested',async()=>{
    await ticket(pool);await q("UPDATE agent_actions SET status='executed'");
    assert.equal((await ticket(pool)).created,true);
    assert.equal((await rows()).length,1);
    assert.equal((await q("SELECT id FROM agent_actions WHERE status='executed'")).length,1);
  });
  await scenario('caller transaction remains open and can roll back',async()=>{
    const client=await pool.connect();
    try {
      await client.query('BEGIN');
      assert.equal((await ticket(client)).created,true);
      assert.equal((await ticket(client,alias)).created,false);
      assert.equal((await rows()).length,0);
      assert.equal((await client.query('SELECT id FROM agent_actions')).rows.length,1);
    } finally {await client.query('ROLLBACK');client.release()}
    assert.equal((await rows()).length,0);
  });
  await scenario('waiting on a matching lock honors a shorter caller timeout',async detail=>{
    const a=await pool.connect(),b=await pool.connect();
    try {
      await a.query('BEGIN');await ticket(a);
      await b.query('BEGIN');await b.query("SET LOCAL lock_timeout='80ms'");
      await assert.rejects(ticket(b),e=>(detail.sqlstate=e.code)==='55P03');
      assert.equal((await rows()).length,0);
    } finally {
      await a.query('ROLLBACK');await b.query('ROLLBACK');a.release();b.release();
    }
  });
  await scenario('unsupported isolation cannot trust an old snapshot',async()=>{
    const db=await pool.connect();
    try {
      await db.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
      await db.query('SELECT id FROM agent_actions');
      await ticket(pool);
      await assert.rejects(ticket(db),{code:'scout_operator_review_unconfirmed'});
    } finally {await db.query('ROLLBACK');db.release()}
    assert.equal((await rows()).length,1);
  });

  await scenario('direct candidate reference survives changed observations',async()=>{
    await facility(pool,{...base,candidateKey:key});
    assert.ok((await loadOperatorReviews(pool)).matches(other,[key]));
  });
  await scenario('queue provenance retains both ticket and Place digest',async()=>{
    await facility(pool,{...base,notes:notes+' | discovery: '+JSON.stringify({placeId:place})});
    const holds=await loadOperatorReviews(pool);
    assert.ok(holds.matches(other,[key]));
    assert.ok(holds.matches(other,[repo('./services/scoutBoundedAcquisitionBudget').hash(place)]));
  });
  await scenario('contradictory provider identities stay unresolved',async()=>{
    await assert.rejects(facility(pool,{...base,place_id:place,placeId:'different'}),{code:'scout_operator_review_unconfirmed'});
    assert.equal((await rows()).length,0);
  });
  await scenario('durable references survive repeated queue observations',async()=>{
    await facility(pool,{...base,id:'first-queue'});
    await facility(pool,{...base,id:'second-queue'});
    assert.equal((await rows()).length,1);
    const holds=await loadOperatorReviews(pool);
    for(const id of ['first-queue','second-queue']) assert.ok(holds.matches(other,[id]));
  });
  await scenario('identical profile remains scoped to the requested tenant',async()=>{
    await ticket(pool,base,11);
    assert.equal((await loadOperatorReviews(pool,10)).matches(alias,[key]),false);
    assert.ok((await loadOperatorReviews(pool,11)).matches(alias,[key]));
  });

  const actions={
    ticket:db=>ticket(db),facility:db=>facility(db,base),
    alias:db=>facility(db,alias),tenant:db=>ticket(db,base,11),site:db=>facility(db,site),other:db=>facility(db,other),
  };
  async function race(first,second,rollback,independent,detail) {
    const a=await pool.connect();
    let pending,finished=false;
    try {
      await a.query('BEGIN');
      const before=await actions[first](a);
      assert.equal((await rows()).length,0);
      pending=actions[second](pool).finally(()=>{finished=true});
      const deadline=process.hrtime.bigint()+1600000000n;
      while(!finished && process.hrtime.bigint()<deadline) {
        const [wait]=await q('SELECT pid AS waiter,pg_blocking_pids(pid) AS blockers FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid))',[a.processID]);
        if(wait) {detail.blocked={...wait,holder:a.processID};break}
        await new Promise(r=>setTimeout(r,4));
      }
      detail.independent=finished;
      await a.query(rollback?'ROLLBACK':'COMMIT');
      const after=await pending;
      detail.created=[before.created??null,after.created??null];
      assert.equal(Boolean(detail.blocked),!independent);
      assert.equal(finished,true);
      assert.equal(detail.independent,independent);
      assert.equal((await rows()).length,independent?2:1);
      if(second==='ticket')assert.equal(after.created,rollback);
      if(first==='ticket')assert.equal(before.created,true);
      const excluded=await loadOperatorReviews(pool);
      if(!rollback && !independent && (first==='ticket'||second==='ticket')) {
        assert.ok(excluded.matches(other,[key]),'preserve ticket reference when the business observation changes');
        assert.ok(excluded.matches(alias,[]));
      }
    } finally {
      await a.query('ROLLBACK');a.release();
      if(pending) await pending.catch(()=>{});
    }
  }
  for(const [first,second] of [['ticket','ticket'],['facility','alias'],['facility','ticket'],['ticket','facility']])
    for(const rollback of [false,true])
      await scenario([first,second,rollback?'rollback':'commit'].join(' '),d=>race(first,second,rollback,false,d));
  for(const independent of ['tenant','site','other'])
    await scenario('independent '+independent,d=>race(independent==='tenant'?'ticket':'facility',independent,false,true,d));
});
