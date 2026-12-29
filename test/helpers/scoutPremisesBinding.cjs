'use strict';
// All businesses, source captures, operator states and provider replies are synthetic.
const assert=require('node:assert/strict');
const {candidateKey}=require('../../services/scoutCandidateTickets');
const {parseCompletionState}=require('../../services/scoutFacilityBuyerEvidenceCompletion');

function listing(id,name,domain,number){
  return {id,displayName:{text:name},businessStatus:'OPERATIONAL',websiteUri:'https://'+domain+'.example.org/',
    formattedAddress:number+' Elm Street, Manchester, NH 03101'};
}
const one=listing('maple','Maple Works','one',44);
const two=listing('cedar','Cedar Works','two',55);
const peers=[one,listing('other-site','Beech Works','one',16),
  listing('other-name','Maple Works','maple-branch',17),listing('other-unit','Birch Works','birch',44)];
const crossed=listing('crossed','Orchard Works','crossed',91);
const renamed=listing('durable-place','New Works','renamed',92);
const exhausted=listing('exhausted','Pine Works','exhausted',93);
const unresolved=listing('unresolved','Unresolved Works','unresolved',33);
const batches={
  A:[crossed], B:peers, C:[renamed], D:[exhausted],
  mixed:[renamed,exhausted,crossed,unresolved,one,one,two,two,renamed,exhausted],
};

// Two existing exclusions used to be counted as attempts. Exercise the
// original six distinct attempts with two additional first-party conflicts.
const wrongSuite=listing('compound','Cypress Works','compound',94);
wrongSuite.formattedAddress='94 Elm Street Suite 7-A, Manchester, NH 03101';
const wrongFloor=listing('ordinal','Spruce Works','ordinal',95);
wrongFloor.formattedAddress='95 Elm Street Floor 1, Manchester, NH 03101';
batches.mixed.splice(2,0,wrongSuite,wrongFloor);

function directory(url) {
  for(const [place,conflict] of [[wrongSuite,'in Suite 7-B'],[wrongFloor,'on the second floor']]) {
    if(url.href===place.websiteUri) return {status:200,body:'<p>'+place.displayName.text+
      ' operates a manufacturing facility at '+place.formattedAddress+'. Our facilities director manages janitorial contracts.</p>'+
      '<p>Our office is '+conflict+'.</p>'};
  }
  if(url.hostname!=='crossed.example.org') return null;
  return {status:200,body:url.pathname==='/' ?
    '<p>We operate a manufacturing facility. Our facilities director manages janitorial contracts.</p><a href="/locations">Locations</a>' :
    '<section><h2>Orchard Works</h2><address>12 Oak Street, Manchester, NH 03101</address></section>'+
    '<section><h2>Other Works</h2><address>'+crossed.formattedAddress+'</address></section>'};
}

async function ticket(q,place,fingerprint,blocked=false) {
  const raw={placeId:place.id,name:place.displayName.text,domain:new URL(place.websiteUri).hostname,
    location:place.formattedAddress};
  const key=candidateKey(raw);
  await q(`INSERT INTO scout_candidate_work(tenant_id,search_fingerprint,plan_version,ticket_version,
    candidate_key,state,attempts,reason,next_attempt_at,outcome_evidence)
    VALUES('10',$1,'v1','v1',$2,$3,$4,$5,'2026-12-01',$6)`,
  [fingerprint,key,blocked?'blocked':'pending',blocked?1:0,blocked?'operator_review':null,
    blocked?{operatorReviewRequired:true}:null]);
  await q(`INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
    VALUES('10',$1,'query','v1','fetched',$2::jsonb)`,[fingerprint,JSON.stringify([raw])]);
  await q(`INSERT INTO scout_candidate_memberships(tenant_id,search_fingerprint,plan_version,ticket_version,
    candidate_key,query_key,payload_hash,ordinal,member_key,raw_candidate)
    VALUES('10',$1,'v1','v1',$2,'query','payload',0,'member',$3)`,[fingerprint,key,raw]);
}

async function seed(q,scenario) {
  const batch=batches[scenario];
  if(scenario==='B') for(const place of peers) await ticket(q,place,place.id);
  if(batch.includes(renamed)){
    await ticket(q,listing(renamed.id,'Old Factory','former',19),'old-search',true);
    await ticket(q,renamed,'new-search');
  }
  if(batch.includes(exhausted)) {
    const notes='Discovered | buyer_evidence_completion: '+JSON.stringify({
      attempts:3,autonomousExhausted:true,lastResearchAt:'2026-11-21',pathsAttempted:['/','/about','/team']});
    assert.equal(parseCompletionState(notes).attempts,3);
    await q(`INSERT INTO scout_unenriched(client_id,company,domain,website_url,location,vertical,source,enrichment_attempts,notes)
      VALUES(10,$1,$2,$3,$4,'manufacturer','max_buffer_replenishment',0,$5)`,
    [exhausted.displayName.text,new URL(exhausted.websiteUri).hostname,exhausted.websiteUri,exhausted.formattedAddress,notes]);
  }
  if(scenario==='mixed') {
    await ticket(q,one,'maple');
    await ticket(q,two,'cedar');
  }
  const protectedRows=async()=>({
    queue:await q("SELECT * FROM scout_unenriched WHERE domain='exhausted.example.org'"),
    tickets:await q("SELECT * FROM scout_candidate_work WHERE search_fingerprint NOT IN ('maple','cedar') ORDER BY search_fingerprint"),
    memberships:await q('SELECT * FROM scout_candidate_memberships ORDER BY search_fingerprint'),
    checkpoints:await q('SELECT * FROM scout_query_checkpoints ORDER BY search_fingerprint'),
  });
  const before=await protectedRows();
  return {batch,async check({sub,fetched,calls}) {
    const events=async type=>(await q('SELECT payload FROM acquisition_outbound_events WHERE event_type=$1 ORDER BY id',
      ['scout_autonomous_'+type])).map(x=>x.payload);
    const admissions=await events('admission'), handoffs=await events('handoff'), held=await events('candidate_rejected');
    const completed=(await q("SELECT search_fingerprint FROM scout_candidate_work WHERE state='handled' ORDER BY 1")).map(r=>r.search_fingerprint);
    sub.diagnostic(JSON.stringify({scenario,completed,admissions:admissions.length,handoffs:handoffs.length,calls,
      holds:held.map(x=>x.history?.blockedBy||x.reason),fetched}));
    const mixed=scenario==='mixed', b=scenario==='B';
    assert.deepEqual(completed,mixed?['cedar','maple']:b?['maple']:[]);
    assert.deepEqual(await protectedRows(),before);
    assert.equal(admissions.length,mixed?3:b?1:0);
    assert.equal(handoffs.length,mixed?2:0);
    assert.deepEqual(calls,mixed?[1,3,2]:b?[1,1,0]:[1,0,0]);
    assert.ok(!fetched.some(url=>/renamed|exhausted/.test(url)));
    if(batch.includes(crossed)) assert.ok(held.some(x=>x.reason==='scout_queue_intake_identity'));
    if(batch.includes(renamed)) assert.ok(held.some(x=>x.history?.blockedBy.includes('discovery_work_not_unattempted_pending')));
    if(batch.includes(exhausted)) assert.ok(held.some(x=>x.history?.blockedBy.includes('queue_research_exhausted')));
    if(b) {
      const peersHeld=held.filter(x=>x.history?.blockedBy.length);
      assert.equal(new Set(peersHeld.map(x=>x.identity.place)).size,3);
      assert.ok((await events('outcome')).some(x=>x.reason==='scope_incomplete'));
    }
    if(mixed) {
      const attempted=await events('candidate');
      const keys=places=>places.map(p=>candidateKey({placeId:p.id})).sort();
      const preflight=held.filter(x=>x.attempted===false);
      assert.deepEqual(preflight.map(x=>x.identity.candidateKey).sort(),keys([renamed,exhausted]));
      assert.deepEqual(attempted.map(x=>x.identity.candidateKey).sort(),keys([wrongSuite,wrongFloor,crossed,unresolved,one,two]));
      for(const place of [wrongSuite,wrongFloor]) {
        assert.equal(fetched.filter(x=>x===place.websiteUri).length,1);
        assert.ok(held.some(x=>x.identity.candidateKey===candidateKey({placeId:place.id}) && x.reason==='scout_queue_intake_identity'));
      }
      assert.equal(attempted.length,6);
      assert.equal(new Set(attempted.map(x=>x.identity.place)).size,6);
      assert.equal(new Set(admissions.map(x=>x.queueId)).size,3);
      assert.equal((await q('SELECT * FROM scout_unenriched')).length,4);
      assert.equal((await q('SELECT * FROM prospects')).length,2);
      assert.equal((await q('SELECT DISTINCT email FROM prospects WHERE email_verified=true')).length,2);
      assert.equal((await q('SELECT * FROM scout_candidate_work')).length,4);
      for(const p of [one,two]) assert.equal(fetched.filter(url=>url===p.websiteUri).length,2);
    }
    assert.equal((await q('SELECT * FROM acquisition_outbound_items')).length,0);
  }};
}
async function ticketReplay(sub,db,q) {
  const {createCandidateTicketStore}=require('../../services/scoutCandidateTickets');
  const store=fingerprint=>createCandidateTicketStore({pool:db,tenantId:'10',fingerprint,planVersion:'v1',ticketVersion:'v1'});
  const claims=async fingerprint=>store(fingerprint).claimDue({dependencyKey:'successor'});
  await sub.test('changed discovery cannot reopen handled or blocked provider work',async()=>{
    const before=async()=>q(`SELECT candidate_key,state,reason,attempts,outcome_evidence,next_attempt_at
      FROM scout_candidate_work ORDER BY search_fingerprint`);
    const saved=await before();
    for(const [place,fingerprint] of [[one,'maple'],[renamed,'old-search']]){
      const raw=[{place_id:place.id,name:'Rebranded Works',domain:'renamed-again.example.org',
        location:'518 New Road, Manchester, NH 03101'}];
      await q(`INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
        VALUES('10',$1,'changed','v1','fetched',$2::jsonb)`,[fingerprint,JSON.stringify(raw)]);
      await store(fingerprint).transferQuery('changed');
      assert.deepEqual(await claims(fingerprint),[]);
    }
    assert.deepEqual(await claims('new-search'),[]);
    assert.deepEqual(await before(),saved);
  });
  await sub.test('pending operator review follows the provider identity across names and fingerprints',async()=>{
    const place=listing('operator-id','Reviewed Works','reviewed',111);
    await ticket(q,place,'operator-history');
    await q("UPDATE scout_candidate_work SET state='operator_review' WHERE search_fingerprint='operator-history'");
    await ticket(q,{...place,displayName:{text:'Changed identity'}},'operator-successor');
    assert.deepEqual(await claims('operator-successor'),[]);
    assert.equal((await store('operator-successor').snapshot({dependencyKey:'successor'})).due,0);
  });
  await sub.test('simultaneous independent search fingerprints cannot claim the same Place twice',async()=>{
    const place=listing('race-id','Concurrent Works','concurrent',120);
    await ticket(q,place,'a');
    await ticket(q,place,'b');
    const results=await Promise.all([claims('a'),claims('b')]);
    assert.equal(results.flat().length,1);
    assert.deepEqual(await claims(results[0].length?'b':'a'),[]);
    const expired=await q(`UPDATE scout_candidate_work SET lease_until=now()-interval '1 day',
      next_attempt_at=now()-interval '1 day' WHERE search_fingerprint IN ('a','b')
      AND claim_token IS NOT NULL RETURNING candidate_key`);
    assert.deepEqual(expired,[{candidate_key:candidateKey({placeId:place.id})}]);
    assert.deepEqual(await claims('a'),[]);
    assert.deepEqual(await claims('b'),[]);
  });
}
async function legacyChecks(sub,db,ctx) {
  const {hash}=require('../../services/scoutBoundedAcquisitionBudget');
  const {check}=require('../../services/scoutUnfinishedIntake');
  const c=await db.connect();
  const q=async(s,args)=>(await c.query(s,args)).rows;
  await c.query('BEGIN');
  try {
    const place=listing('legacy-place','Oak Motors','motors',15);
    const company={name:place.displayName.text,domain:'motors.example.org',location:place.formattedAddress};
    const identity={place:hash(place.id)};
    const claim={identity,fence:'fresh-fence',stage:'first_party_qualification'};
    const run=()=>check(c,ctx,company,claim);
    const held=reason=>assert.rejects(run(),e=>e.history?.blockedBy.includes(reason));
    await sub.test('legacy pages need an exact provider match, including across fingerprints',async()=>{
      await held('missing_canonical_identity');
      await ticket(q,place,'legacy-search');
      const key=candidateKey({place_id:place.id});
      assert.equal((await run()).trace.candidateKey,key);
      await q(`INSERT INTO agent_actions(client_id,action_type,payload,status)
        VALUES(10,'scout_acquisition_operator_review',$1,'pending')`,[{candidateKey:key}]);
      await held('discovery_operator_review');
    });
    await sub.test('orphaned attempted work cannot be released by losing raw membership',async()=>{
      const id='orphan-place';
      identity.place=hash(id);
      identity.candidateKey=candidateKey({placeId:id});
      await q(`INSERT INTO scout_candidate_work(tenant_id,search_fingerprint,plan_version,ticket_version,
        candidate_key,state,attempts) VALUES('10','orphan','v1','v1',$1,'pending',1)`,[identity.candidateKey]);
      await held('discovery_work_not_unattempted_pending');
    });
  } finally {await c.query('ROLLBACK');c.release()}
}
module.exports={seed,directory,ticketReplay,legacyChecks};
