'use strict';
// Additional synthetic conversion and replay tests. All provider responses
// come from the existing local fixture, including verification.
const assert=require('node:assert/strict');
const {execFile}=require('node:child_process');
const {promisify}=require('node:util');
const authority=require('../../services/scoutAutonomousAuthority');
const recovery=require('../../services/scoutQueueRecovery');
const {createCandidateTicketStore}=require('../../services/scoutCandidateTickets');
const {loadScoutCandidateWorkSummary}=require('../../services/scoutQueueEligibilitySummary');
const fresh=require('../../utils/freshConfirmation');

function batch(maple,cedar) {
  return [...Array.from({length:5},(_,i)=>({...maple,id:'ambiguous-'+i,
    displayName:{text:i%2?'Maple Works, LLC':'Maple Works'},
    formattedAddress:i%2?'44 Elm St Ste 7, Manchester, NH 03101':'44 Elm Street Suite 7, Manchester, NH 03101'})),
    cedar,{...cedar,id:'ash',websiteUri:'https://ash.example.org/',displayName:{text:'Ash Works'},
      formattedAddress:'62 Elm Street, Manchester, NH 03101'}];
}

async function exercise({sub,db,q,local,plan,input,manager,places,tick,clock,counts,fetched}) {
  const eventRows=type=>q('SELECT * FROM acquisition_outbound_events WHERE event_type=$1 ORDER BY id',['scout_autonomous_'+type]);
  const data=async()=>({
    usage:await q('SELECT * FROM api_usage_events ORDER BY id'),
    prospects:await q('SELECT * FROM prospects ORDER BY id'),
    handoffs:await eventRows('handoff'), attempts:await eventRows('candidate'),
    holds:await eventRows('identity_hold'), admissions:await eventRows('admission'),
    queue:await q('SELECT * FROM scout_unenriched ORDER BY id'),
    outbound:await q('SELECT * FROM acquisition_outbound_items'),
  });
  const race=async day=>{
    const result=await Promise.all([tick(day),recovery.runAutonomousScheduled(db)]);
    assert.deepEqual(result.map(x=>x.status).sort(),['already_claimed','replenished']);
    const [proof]=await q(`SELECT count(*)::int n, count(DISTINCT p.id)::int prospects,
        count(DISTINCT c.id)::int businesses, count(DISTINCT h.xmin::text)::int commits
      FROM acquisition_outbound_events h
      JOIN prospects p ON p.id::text=h.payload->>'prospectId' AND p.xmin=h.xmin AND p.email_verified
      JOIN companies c ON c.id=p.company_id AND c.xmin=h.xmin
      JOIN acquisition_candidate_decisions d ON d.id=h.payload->>'decisionId' AND d.xmin=h.xmin
      JOIN acquisition_outbound_events o ON o.event_type='scout_autonomous_outcome' AND o.xmin=h.xmin
        AND o.payload->>'fence'=h.payload->>'fence' AND o.payload->>'reason'='verified_internal_handoff'
      WHERE h.event_type='scout_autonomous_handoff'`);
    const n=day+1;
    assert.deepEqual(proof,{n,prospects:n,businesses:n,commits:n});
    assert.deepEqual(counts(),[1,n,n]);
    sub.diagnostic(JSON.stringify({day,proof,calls:counts()}));
  };
  await race(0);
  assert.deepEqual((await q('SELECT name FROM companies')).map(x=>x.name),['Cedar Works']);
  assert.equal((await eventRows('candidate')).length,1);
  const holds=await eventRows('identity_hold');
  assert.equal(new Set(holds.map(x=>x.payload.identity.candidateKey)).size,5);
  assert.ok(holds.every(x=>x.payload.reason==='unresolved_provider_identity'));
  await q(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
    SELECT 'copy','10',program_id,event_type,payload FROM acquisition_outbound_events
    WHERE event_type='scout_autonomous_page'`);
  await race(1);
  assert.deepEqual(fetched,places.slice(5).flatMap(p=>[p.websiteUri,p.websiteUri]));
  const saved=await data();
  assert.deepEqual([saved.prospects.length,saved.handoffs.length,saved.attempts.length,saved.queue.length,
    saved.admissions.length,saved.outbound.length],[2,2,2,2,2,0]);

  const uri=new URL(local);
  uri.username='pulseforge_runtime';
  async function restart(at) {
    const {stdout}=await promisify(execFile)(process.execPath,[require.resolve('./scoutReplayWorker.cjs')],{
      timeout:30000,env:{...process.env,DATABASE_URL:uri.href,SCOUT_REPLAY_CLOCK:at},
    });
    return JSON.parse(stdout.match(/^REPLAY (.+)$/m)[1]);
  }
  async function replay(at) {
    const results=await Promise.all([restart(at),restart(at)]);
    assert.deepEqual(results.map(r=>r.reason || r.status).sort(),['already_claimed','scope_incomplete']);
    assert.deepEqual(await data(),saved);
  }
  await replay('2027-01-06T22:01:00Z');
  clock('2027-01-08T22:16:00Z');
  async function approve(payload,revoke=false) {
    const preview=await authority.processApproval(db,payload,null,manager,revoke);
    await q('UPDATE "session" SET sess=$1 WHERE sid=$2',[{freshConfirmation:{
      ...fresh.marker('33',preview.operation),planHash:preview.planHash}},manager.sessionId]);
    await authority.processApproval(db,payload,preview.planHash,manager,revoke);
    return preview;
  }
  await approve({authorityId:plan.authorityId},true);
  process.env.SCOUT_P0_AUTONOMOUS_ENABLED='false';
  delete process.env.SCOUT_P0_AUTONOMOUS_AUTHORITY;
  const next={...input,start:'2027-01-11',approvalRef:'SCOUT-SYNTHETIC-REPLAY',
    sectors:[{city:'Nashua',vertical:'manufacturer'}],
    prices:Object.fromEntries(Object.entries(input.prices).map(([k,v])=>[k,{...v,validUntil:'2027-01-16T00:00:00Z'}]))};
  const successor=await approve(next);
  process.env.SCOUT_P0_AUTONOMOUS_AUTHORITY=successor.authorityId;
  process.env.SCOUT_P0_AUTONOMOUS_ENABLED='true';
  await q(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
    SELECT 'successor-copy','10',$1,event_type,payload||jsonb_build_object('authority',$2::text,'sector',$3::jsonb)
    FROM acquisition_outbound_events WHERE id='copy'`,[successor.programId,successor.authorityId,next.sectors[0]]);
  await replay('2027-01-11T22:01:00Z');

  // Rebuild work under an unrelated fingerprint and change dependencies.
  // Include a different unit to prove that only the complete triple conflicts.
  const fingerprint='new-fingerprint';
  const raw=places.map(p=>({place_id:p.id,name:p.displayName.text,
    location:p.formattedAddress,website:p.websiteUri}));
  raw.push({...raw[0],place_id:'new-alias'});
  raw.push({...raw[0],place_id:'other-unit',location:'44 Elm Street Suite 8, Manchester, NH 03101'});
  const store=createCandidateTicketStore({pool:db,tenantId:'10',fingerprint,planVersion:'v1',ticketVersion:'v1'});
  await q(`INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
    VALUES('10',$1,'repeat','v1','fetched',$2::jsonb)`,[fingerprint,JSON.stringify(raw)]);
  await store.transferQuery('repeat');
  const opts={dependencyKey:'first'};
  assert.equal((await store.snapshot(opts)).due,1);
  assert.equal((await loadScoutCandidateWorkSummary(db,10)).due,1);
  const claims=await store.claimDue({...opts,limit:1});
  assert.deepEqual(claims.flatMap(c=>c.members.map(m=>m.place_id)),['other-unit']);
  assert.equal((await store.snapshot({dependencyKey:'changed'})).due,0);
  assert.deepEqual(await store.claimDue({dependencyKey:'changed'}),[]);
  assert.deepEqual(await data(),saved);
  assert.deepEqual(counts(),[1,2,2]);
}
module.exports={batch,exercise};
