'use strict';
const assert=require('node:assert/strict');
const recovery=require('../../services/scoutQueueRecovery');
const {QUERIES}=require('../../scripts/anchorScoutScorecard');

// Five different durable exclusions followed by an eligible sixth listing.
// The owner seeds historical state. Both competing workers use the restricted pool.
module.exports=async function seed({db,q,places,maple,cedar,website,ticketAPI}) {
  const held=Array.from({length:5},(_,i)=>({...maple,id:'protected-'+i,
    displayName:{text:'Protected Plant '+i},websiteUri:website('protected-'+i),
    formattedAddress:(80+i)+' Brown Street, Manchester, NH 03101'}));
  places.splice(0,places.length,...held,cedar);
  const keys=held.map(place=>ticketAPI.candidateKey({placeId:place.id}));
  await q(`INSERT INTO agent_actions(client_id,action_type,payload,status)
    VALUES(10,'scout_acquisition_operator_review',$1,'pending')`,[{candidateKey:keys[0]}]);
  for(const i of [1,2]) {
    const place=held[i],fingerprint='history-'+i;
    const store=ticketAPI.createCandidateTicketStore({pool:db,tenantId:'10',fingerprint,planVersion:'v1',ticketVersion:'v1'});
    const raw={placeId:place.id,name:place.displayName.text,location:place.formattedAddress,website:place.websiteUri};
    await q(`INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
      VALUES('10',$1,'query','v1','fetched',$2::jsonb)`,[fingerprint,JSON.stringify([raw])]);
    await store.transferQuery('query');
    if(i===1) assert.equal((await store.claimDue({dependencyKey:'old'})).length,1);
    else await q("UPDATE scout_candidate_work SET state='handled',attempts=1,reason='completed' WHERE candidate_key=$1",[keys[i]]);
  }
  await q(`INSERT INTO acquisition_candidate_decisions(id,tenant_id,candidate_id,disposition,record,record_hash)
    VALUES('historical','10',$1,'reject','{}','historical')`,[keys[3]]);
  await q(`INSERT INTO scout_unenriched(client_id,company,domain,website_url,location,vertical,source,enrichment_attempts,notes)
    VALUES(10,$1,$2,$3,$4,'manufacturer','max_buffer_replenishment',1,'Discovery | queue_terminal: exhausted')`,
    [held[4].displayName.text,new URL(held[4].websiteUri).hostname,held[4].websiteUri,held[4].formattedAddress]);
  const protectedState=async()=>({
    tickets:await q('SELECT * FROM scout_candidate_work ORDER BY search_fingerprint'),
    members:await q('SELECT * FROM scout_candidate_memberships ORDER BY search_fingerprint'),
    reviews:await q('SELECT * FROM agent_actions ORDER BY payload::text'),
    decisions:await q("SELECT * FROM acquisition_candidate_decisions WHERE id='historical'"),
    queue:await q("SELECT * FROM scout_unenriched WHERE company LIKE 'Protected%' ORDER BY id"),
  });
  const before=await protectedState();
  return async({sub,tick,fetched,counts})=>{
    const workers=await Promise.all([tick(0),recovery.runAutonomousScheduled(db)]);
    assert.deepEqual(workers.map(x=>x.status).sort(),['already_claimed','replenished']);
    const [score]=await q(QUERIES.autonomousRecovery,[10,7]);
    const exclusions=score.eligibility_exclusions;
    assert.deepEqual(exclusions.map(x=>x.identity.candidateKey).sort(),keys.slice().sort());
    assert.deepEqual([score.attempted_identities,score.completed_identities,score.candidate_rejections.length],[1,1,0]);
    const proof=await q(`SELECT c.name FROM acquisition_outbound_events h
      JOIN prospects p ON p.id::text=h.payload->>'prospectId' AND p.xmin=h.xmin AND p.email_verified
      JOIN companies c ON c.id=p.company_id AND c.xmin=h.xmin
      JOIN acquisition_candidate_decisions d ON d.id=h.payload->>'decisionId' AND d.xmin=h.xmin
      JOIN acquisition_outbound_events o ON o.xmin=h.xmin AND o.event_type='scout_autonomous_outcome'
        AND o.payload->>'fence'=h.payload->>'fence' AND o.payload->>'reason'='verified_internal_handoff'
      WHERE h.event_type='scout_autonomous_handoff'`);
    assert.deepEqual(proof,[{name:'Cedar Works'}]);
    assert.deepEqual(counts(),[1,1,1]);
    assert.deepEqual(fetched,[cedar.websiteUri,cedar.websiteUri]);
    assert.deepEqual(await protectedState(),before);
    assert.deepEqual(await q('SELECT * FROM acquisition_outbound_items'),[]);
    sub.diagnostic('DURABLE '+JSON.stringify({proof,calls:counts(),excluded:exclusions.map(x=>x.history.blockedBy)}));
  };
};
