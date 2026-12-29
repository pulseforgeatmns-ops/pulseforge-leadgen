'use strict';
// Synthetic controls using the ordinary facility writer and historical hold reader.
// Quoted operator evidence is exhausted. No provider is authorized to run.
const test=require('node:test');
const assert=require('node:assert/strict');
const load=require('node:module').createRequire(process.cwd()+'/package.json');
const guard=load('./test/helpers/denyExternalProviders.cjs');
const {startDisposablePostgres}=load('./test/helpers/disposablePostgres');
const {createTrackedPostgresPool,closePostgresFixture}=load('./test/helpers/closePostgresPool');
const {restrictedRuntime}=load('./test/helpers/scoutOrdinaryIntake.cjs');
const {hash}=load('./services/scoutBoundedAcquisitionBudget');
const {candidateKey}=load('./services/scoutCandidateTickets');
const {recordKeys,loadOperatorReviews}=load('./services/scoutHistoricalEligibility');
const {reviewKeys}=load('./services/scoutReviewOrdering');
const B=load('./services/scoutFacilityBuyerEvidenceCompletion');
const old={company:'Silver Ridge Fabrication',domain:'silver-ridge.example.org',location:'141 Elm Street, Nashua, NH 03060'};
const moved={company:'Bronze Components',domain:'bronze-parts.example.org',location:'52 Birch St, Dover, NH 03820'};
const placeId='synthetic-silver-ridge-24', key=candidateKey({placeId}),place=hash(placeId);
const notes=' | facility_decision: {"admission":{"status":"admitted","downstreamAuthorized":true}}'+
  ' | business_evidence: {"evidence":[{"source":"company_website","statement":"Commercial facility."}]}'+
  ' | buyer_evidence_completion: '+JSON.stringify({version:B.COMPLETION_VERSION,attempts:3,autonomousExhausted:true,
    crawlComplete:true,pathsAttempted:['no_evidence','no_evidence','no_evidence']});
const receipts=[
 ['provider ID',{placeId},[key,place]],
 ['legacy provider ID',{place_id:placeId},[key,place]],
 ['candidate key',{candidateKey:key},[key]],
 ['nested place digest',{identity:{place}},[place]],
 ['nested ticket',{identity:{candidateKey:key}},[key]],
 ['paired receipt',{identity:{candidateKey:key,place}},[key,place]],
 ['nested provider',{candidate:{placeId}},[key,place]],
 ['nested legacy provider',{candidate:{place_id:placeId}},[key,place]],
 ['nested candidate key',{candidate:{candidateKey:key}},[key]]
];
test('026P retained operator exclusion references after changing every profile field',async t=>{
 const server=await startDisposablePostgres('scout-reference-');
 const local=new URL(server.connectionString);
 assert.equal(local.hostname,'127.0.0.1');
 const admin=createTrackedPostgresPool({connectionString:local.href});
 const q=async(...args)=>(await admin.query(...args)).rows;
 let pool;
 try {
   await q("CREATE TABLE agent_actions(id uuid PRIMARY KEY DEFAULT gen_random_uuid(),client_id int,created_by text,action_type text,title text,description text,payload jsonb,status text DEFAULT 'pending',created_at timestamptz DEFAULT now())");
   pool=await restrictedRuntime(t,local,q);
 } finally { t.after(()=>closePostgresFixture(admin,server)); }
 const write=async(id,raw,discovery=false,db=pool)=>{
   const row={id,client_id:10,vertical:'managed_facilities',website_url:'https://'+old.domain+'/',...old,
    ...(discovery?{notes:notes+' | discovery: '+JSON.stringify(raw)}:{notes,...raw})};
   const out=await B.attemptBuyerEvidenceCompletionBeforeBouncer(db,row,{admissionContext:{tenantId:'10',cities:['Nashua']}});
   assert.equal(out.telemetry.researchAttempted,0);
   assert.equal(out.deferral?.reason,'operator_review_required');
 };
 for(const [label,raw,ids] of receipts){
   for(const origin of ['record','discovery','repeat']){
    await t.test(label+' via '+origin,async sub=>{
     await q('TRUNCATE agent_actions');
     const repeat=origin==='repeat';
     if(repeat)await write('first-queue',{});
     await write('observed-queue',raw,origin!=='record');
     const rows=await q("SELECT payload FROM agent_actions WHERE client_id=10 AND status='pending'");
     const holds=await loadOperatorReviews(pool);
     const expected=[...ids,'observed-queue',...(repeat?['first-queue']:[])];
     const missing=expected.filter(id=>!holds.matches(moved,[id]));
     const persisted=rows.flatMap(row=>recordKeys(row.payload));
     const ordered=rows.flatMap(row=>reviewKeys(10,row.payload));
     const unlocked=expected.filter(id=>!ordered.includes(JSON.stringify(['scout-review','10','ref',id])));
     sub.diagnostic('REFERENCE_P '+JSON.stringify({label,origin,expected,missing,unlocked,persisted,pending:rows.length,external:guard.attempts()}));
     assert.equal(rows.length,1);
     assert.equal(holds.matches(moved,[]),false);
     assert.equal(holds.matches(moved,[candidateKey({placeId:'unrelated'})]),false);
     assert.equal((await loadOperatorReviews(pool,11)).matches(moved,expected),false);
     assert.equal(guard.attempts(),0);
     assert.deepEqual(missing,[]);
     assert.deepEqual(unlocked,[]);
    });
   }
 }
 for(const [label,raw] of [
   ['contradictory provider',{placeId,candidate:{placeId:'not-the-observed-location'}}],
   ['contradictory candidate',{candidateKey:key,identity:{candidateKey:candidateKey({placeId:'elsewhere'})}}],
   ['contradictory digest',{placeId,identity:{place:hash('elsewhere')}}],
 ]){
   await t.test(label,async()=>{
    await q('TRUNCATE agent_actions');
    await assert.rejects(write('inconsistent',raw),{code:'scout_operator_review_unconfirmed'});
    assert.deepEqual(await q('SELECT id FROM agent_actions'),[]);
    assert.equal(guard.attempts(),0);
   });
 }

 const I=load('./services/scoutIntakeIdentity');
 const name=I.name(moved.company,moved.location),domain=moved.domain,site=I.postal(moved.location).key;
 const identity={place,candidateKey:key,business:hash([name,domain,site]),name:hash(name),domain:hash(domain),premises:hash(site)};
 const {lockPromotion}=load('./services/scoutReviewOrdering');
 for(const control of ['business','triple','pair']){
   await t.test('exclusion-only prior '+control,async()=>{
     await q('TRUNCATE agent_actions');
     const id=control==='triple'?{name:identity.name,domain:identity.domain,premises:identity.premises}:
       control==='business'?{business:identity.business}:identity;
     await write('archive',{identity:id},true);
     const holds=await loadOperatorReviews(pool);
     assert.equal(holds.matches(moved,[]),true);
     assert.equal(holds.matches({...moved,company:'Elsewhere'},[]),false);
   });
 }
 await t.test('two explicit Place digests cannot resolve one another',async()=>{
   await q('TRUNCATE agent_actions');
   const different=hash('different-verified-place');
   await write('first',{identity:{place}},true);
   await write('second',{identity:{place:different}},true);
   const rows=await q("SELECT payload FROM agent_actions WHERE status='pending'");
   assert.equal(rows.length,2);
   assert.deepEqual(rows.map(r=>recordKeys(r.payload).filter(k=>[place,different].includes(k))).sort(),[[place],[different]].sort());
 });
 for(const shape of ['nested digest','combined','provider']){
   const raw=shape==='provider'?{candidate:{placeId}}:shape==='combined'?{identity:{candidateKey:key,place}}:{identity:{place}};
   const ids=shape==='nested digest'?[place]:[key];
   for(const rollback of [false,true])await t.test('promotion waits across changed observations '+shape+(rollback?' rollback':' commit'),async sub=>{
     await q('TRUNCATE agent_actions');
     // The initial pending action protects only the original profile.
     // Enrich it from the second observation in a caller-owned transaction.
     await write('old',{});
     const a=await pool.connect(),b=await pool.connect();
     let pending,finished=false,blocked=false;
     try {
       await a.query('BEGIN');await b.query('BEGIN');
       await write('later',raw,true,a);
       assert.equal((await loadOperatorReviews(b)).matches(moved,ids),false);
       pending=lockPromotion(b,10,moved,ids).finally(()=>{finished=true});
       const end=process.hrtime.bigint()+1500000000n;
       while(!finished && process.hrtime.bigint()<end){
         const [{blockers}]=await q('SELECT pg_blocking_pids($1) AS blockers',[b.processID]);
         if(blockers.includes(a.processID)){blocked=true;break}
         await new Promise(r=>setTimeout(r,4));
       }
       await a.query(rollback?'ROLLBACK':'COMMIT');
       await pending;
       const holds=await loadOperatorReviews(b);
       const observed={shape,rollback,writer:a.processID,promotion:b.processID,blocked,matched:holds.matches(moved,ids),
         initial:holds.matches(moved,['old']),repeat:holds.matches(moved,['later']),external:guard.attempts()};
       sub.diagnostic('ORDER_P '+JSON.stringify(observed));
       assert.equal(observed.blocked,true);
       assert.equal(observed.initial,true);
       assert.equal(observed.repeat,!rollback);
       assert.equal(observed.matched,!rollback);
       assert.equal((await q('SELECT id FROM agent_actions')).length,1);
       assert.equal(guard.attempts(),0);
     } finally {
       await a.query('ROLLBACK');
       if(pending)await pending.catch(()=>{});
       await b.query('ROLLBACK');
       a.release();b.release();
     }
   });
 }
});
