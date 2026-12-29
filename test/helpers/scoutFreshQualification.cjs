'use strict';
// Downstream worker. Run in a separate process after each commit. No application credentials.
const assert=require('node:assert/strict');
const load=require('node:module').createRequire(process.cwd()+'/package.json');
const guard=load('./test/helpers/denyExternalProviders.cjs');
const {Client}=load('pg');
const control=load('./services/maxOutboundControlLoop');
const {GovernedOutboundStore}=load('./services/governedOutboundStore');
const {canonicalQualificationForCandidate}=load('./services/acquisitionFacilityBuyerQualification');
async function probe() {
  const url=new URL(process.env.PROBE_DATABASE);
  assert.equal(url.hostname,'127.0.0.1');
  assert.equal(url.username,'pulseforge_runtime');
  const db=new Client({connectionString:url.href});
  await db.connect();
  const rows=async(text,args)=>(await db.query(text,args)).rows;
  const count=async()=>Number((await rows('SELECT count(*) n FROM acquisition_candidate_decisions'))[0].n);
  try {
    const [env]=await rows('SELECT current_user AS role,current_setting(\'server_version\') AS version,pg_backend_pid() AS pid');
    assert.equal(env.role,'pulseforge_runtime');assert.equal(env.version,'18.7');
    const [program]=await rows("SELECT * FROM acquisition_outbound_programs WHERE tenant_id='10' AND mode='shadow'");
    const [mission]=await rows("SELECT * FROM acquisition_missions WHERE tenant_id='10' AND id=$1",[program.policy.sourceMissionId]);
    const inventory=await control.loadCleanInventory(db,new GovernedOutboundStore(db,'10'),mission,10,program.policy);
    const records=await rows(`SELECT d.*,h.payload FROM acquisition_outbound_events h
      JOIN acquisition_candidate_decisions d ON d.id=h.payload->>'decisionId' AND d.tenant_id=h.tenant_id
      WHERE h.event_type='scout_autonomous_handoff' AND h.tenant_id='10' AND h.program_id=$1 ORDER BY d.decided_at`,[program.id]);
    const before=await count(),results=[];
    for(const d of records){
      const item=inventory.clean.find(x=>x.prospectId===d.prospect_id);
      const [crm]=await rows(`SELECT p.*,p.id AS prospect_id,c.name AS company_name,c.location AS company_location,c.domain AS company_domain
         FROM prospects p JOIN companies c ON c.id=p.company_id AND c.client_id=p.client_id WHERE p.client_id=10 AND p.id=$1`,[d.prospect_id]);
      const result={original:d.candidate_id,inventory:item?.candidateId,company:crm.company_name,prospect:d.prospect_id,decision:d.id,admission:d.payload.admissionId};
      for(const id of ['original','inventory']){
        if (!result[id])continue;
        await db.query('BEGIN READ ONLY');
        try{
          const read=await canonicalQualificationForCandidate(db,{tenantId:'10',candidateId:result[id],crm,missionId:mission.id,programId:program.id});
          result[id+'Read']={ok:read.ok,code:read.code,same:read.decision?.id===d.id,disposition:read.decision?.disposition,added:(await count())-before};
        }finally{await db.query('ROLLBACK')}
        assert.equal(await count(),before);
      }
      results.push(result);
    }
    const outbound=await rows('SELECT id FROM acquisition_outbound_items');
    assert.equal(outbound.length,0);assert.equal(guard.attempts(),0);
    return {processPid:process.pid,...env,before,after:await count(),clean:inventory.clean.length,outbound:outbound.length,external:guard.attempts(),results};
  } finally {await db.end()}
}
probe().then(result=>console.log(JSON.stringify(result))).catch(e=>{console.error(e);process.exitCode=1});
