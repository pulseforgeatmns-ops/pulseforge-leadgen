'use strict';
const assert=require('node:assert/strict');
const {hash}=require('../../services/scoutBoundedAcquisitionBudget');
const intake=require('../../services/scoutQueueIntake');

// Synthetic history is never committed. All gates run with the production DML
// grants; each independent history shape has its own savepoint.
module.exports=async function exercise({sub,db,ctx,adminQ}) {
  const c=await db.connect();
  const gateCtx={...ctx,store:new (require('../../services/governedOutboundStore').GovernedOutboundStore)(c,'10')};
  await c.query('BEGIN');
  try {
    let n=0;
    async function scenario(label,seed,expected='scout_queue_intake_history') {
      await sub.test(label,async()=>{
        await c.query('SAVEPOINT history_case');
        const company={name:'Synthetic History '+(++n),domain:'history'+n+'.example.org',
          location:(200+n)+' Pine Street, Manchester, NH 03101',website:'https://history'+n+'.example.org/'};
        const placeId='synthetic-place-'+n;
        const candidateKey=require('../../services/scoutCandidateTickets').candidateKey({placeId});
        const claim={stage:'first_party_qualification',fence:'new-reviewed-fence',identity:{
          place:hash(placeId),candidateKey,domain:hash(company.domain),name:hash(company.name),premises:hash(company.location)}};
        const q=async(s,args)=>(await c.query(s,args)).rows;
        const queue=async(attempts=0,notes='Unfinished discovery')=>(await q(`INSERT INTO scout_unenriched
          (client_id,company,domain,website_url,location,vertical,source,enrichment_attempts,notes)
          VALUES(10,$1,$2,$3,$4,'manufacturer','max_buffer_replenishment',$5,$6) RETURNING *`,
        [company.name,company.domain,company.website,company.location,attempts,notes]))[0];
        const membership=async(state='pending',attempts=0)=>{
          await q(`INSERT INTO scout_candidate_work(tenant_id,search_fingerprint,plan_version,ticket_version,candidate_key,state,attempts)
            VALUES('10',$1,'v1','v1',$2,$3,$4)`,['search'+n,candidateKey,state,attempts]);
          await q(`INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
            VALUES('10',$1,'query','v1','fetched','[]')`,['search'+n]);
          await q(`INSERT INTO scout_candidate_memberships(tenant_id,search_fingerprint,plan_version,ticket_version,
            candidate_key,query_key,payload_hash,ordinal,member_key,raw_candidate)
            VALUES('10',$1,'v1','v1',$2,'query','payload',0,'member',$3)`,
          ['search'+n,candidateKey,{placeId,name:company.name,domain:company.domain,location:company.location}]);
        };
        try {
          await seed({q,company,claim,queue,membership});
          const run=()=>intake.checkHistory(c,gateCtx,company,null,claim);
          if(expected) await assert.rejects(run(),{code:expected});
          else assert.equal((await run()).trace.stage,'first_party_qualification');
        } finally {await c.query('ROLLBACK TO SAVEPOINT history_case')}
      });
    }
    await scenario('discovery membership with pending unattempted work is eligible',async({membership})=>membership(),null);
    await scenario('untouched canonical queue row is referenced without another insert',async({queue})=>queue(),null);
    await scenario('attempted discovery is not retried under a successor',async({membership})=>membership('pending',1));
    await scenario('handled discovery cannot repeat a completed stage',async({membership})=>membership('handled'));
    await scenario('blocked discovery never becomes eligible because authority changed',async({membership})=>membership('blocked'));
    await scenario('queue provider attempt remains retired',async({queue})=>queue(1));
    await scenario('terminal queue remains excluded',async({queue})=>queue(0,'Discovery | queue_terminal: exhausted'));
    await scenario('ambiguous duplicate queue rows remain blocked',async({queue})=>{await queue();await queue()});
    await scenario('wrong premises on a shared domain cannot reuse a queue row',async({queue,q})=>{
      const row=await queue();await q("UPDATE scout_unenriched SET location='999 Other Road, Manchester, NH 03101' WHERE id=$1",[row.id]);
    });
    await scenario('a prior queue decision blocks even when its JSON omits the domain',async({queue,q})=>{
      const row=await queue();await q(`INSERT INTO acquisition_candidate_decisions(id,tenant_id,candidate_id,disposition,record,record_hash)
        VALUES($1,'10',$2,'reject','{}','historical')`,['decision-'+row.id,row.id]);
    });
    await scenario('uncertain provider reservation blocks even with zero queue counters',async({queue,q})=>{
      const row=await queue();await q(`INSERT INTO api_usage_events
        (id,tenant_id,provider,agent_name,operation,status,reserved_usd,pricing_basis,usage)
        VALUES(gen_random_uuid(),10,'hunter','fixture','domain_search','uncertain',0.0245,'fixture',$1)`,
      [{slot:String(row.id),authority:'retired'}]);
    });
    await scenario('a prior autonomous attempt is excluded without successful promotion',async({q,claim})=>{
      await q(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
        VALUES($1,'10','retired','scout_autonomous_candidate',$2)`,[hash(claim),{identity:claim.identity,fence:'retired-fence'}]);
    });
    await scenario('AO ownership stays blocked before qualification',async({q,company})=>{
      await q('INSERT INTO ao_leads(id,client_id,business_name) VALUES(9001,10,$1)',[company.name]);
    },'scout_queue_ownership');
    try {
      await scenario('uncertain quarantine stays blocked',async({queue})=>{
        await queue();
        // Quarantine is read-only to runtime. Seed this synthetic hold with
        // the fixture owner, without widening any runtime grants.
        await adminQ("INSERT INTO anchor_email_quarantines(tenant_id,item_id) VALUES('10','fixture-zero-inventory-hold')");
      },'scout_queue_quarantine');
    } finally {await adminQ("DELETE FROM anchor_email_quarantines WHERE item_id='fixture-zero-inventory-hold'")}
  } finally {await c.query('ROLLBACK');c.release()}
};
