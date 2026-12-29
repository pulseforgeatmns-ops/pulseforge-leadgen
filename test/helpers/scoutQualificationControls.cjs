'use strict';
const assert=require('node:assert/strict');
const {promisify}=require('node:util');
const {execFile}=require('node:child_process');
const {Client}=require('pg');
const Q=require('../../services/acquisitionFacilityBuyerQualification');
const D=require('../../services/acquisitionCandidateDecision');
const guard=require('./denyExternalProviders.cjs');

// The ordinary queue stores a decision ID directly in the handoff.
async function fixed(db,sub) {
  const {rows}=await db.query(`SELECT d.*,p.id AS crm_id,p.company_id AS crm_company
    FROM acquisition_outbound_events h
    JOIN acquisition_candidate_decisions d ON d.id=h.payload->>'decisionId' AND d.tenant_id=h.tenant_id
    JOIN prospects p ON p.id::text=d.prospect_id AND p.client_id=10
    WHERE h.event_type='scout_queue_handoff' AND h.tenant_id='10'`);
  assert.ok(rows.length);
  const cx=await db.connect();
  try {
    await cx.query('BEGIN READ ONLY');
    assert.equal((await cx.query('SELECT current_user')).rows[0].current_user,'pulseforge_runtime');
    for(const d of rows) {
      for(const candidateId of [d.candidate_id,d.prospect_id]) {
        const read=await Q.canonicalQualificationForCandidate(cx,{
          tenantId:'10',candidateId,missionId:d.mission_id,programId:d.program_id,
          crm:{client_id:10,id:d.crm_id,company_id:d.crm_company},
        });
        assert.equal(read.ok,true,read.code);
        assert.equal(read.decision.id,d.id);
      }
    }
    sub.diagnostic('FIXED_Q '+JSON.stringify({decisions:rows.length,reads:2*rows.length}));
  } finally {await cx.query('ROLLBACK');cx.release()}
}

async function concurrent({local,sub,day,n}) {
  const location=new URL(local);
  location.username='pulseforge_runtime';
  await sub.test('concurrent read-only workers after commit '+n,async()=>{
    const freshReaders=await Promise.all([0,1].map(async()=>{
      const {stdout}=await promisify(execFile)(process.execPath,['--require','./test/helpers/denyExternalProviders.cjs',
        require.resolve('./scoutFreshQualification.cjs')],{
        timeout:30000,env:{PATH:process.env.PATH,DOTENV_CONFIG_QUIET:'true',PROBE_DATABASE:location.href}});
      return JSON.parse(stdout);
    }));
    assert.notEqual(freshReaders[0].pid,freshReaders[1].pid);
    assert.notEqual(freshReaders[0].processPid,freshReaders[1].processPid);
    for(const read of freshReaders) {
      assert.equal(read.clean,n);
      assert.equal(read.results.length,n);
      assert.equal(read.before,n*2);
      assert.equal(read.after,n*2);
      assert.equal(new Set(read.results.map(x=>x.decision)).size,n);
      assert.equal(new Set(read.results.map(x=>x.company)).size,n);
      for(const item of read.results) {
        assert.equal(item.inventory,item.prospect);
        for(const key of ['originalRead','inventoryRead'])
          assert.deepEqual(item[key],{ok:true,same:true,disposition:'pursue',added:0});
      }
    }
    assert.deepEqual(freshReaders[0].results,freshReaders[1].results);
    sub.diagnostic('CONCURRENT_Q '+JSON.stringify({day,freshReaders}));
  });
  if(day===1) await controls({local,sub});
}

// Stage each fault on the disposable fixture connection. The reader runs
// under the restricted role, and every staged mutation is rolled back.
async function controls({local,sub}){
 assert.equal(local.hostname,'127.0.0.1');
 const db=new Client({connectionString:local.href});
 const q=async(...args)=>(await db.query(...args)).rows;
 await db.connect();
 try{
  const [d,other]=await q(`SELECT * FROM acquisition_candidate_decisions WHERE prospect_id IS NOT NULL ORDER BY decided_at`);
  assert.ok(d && other);
  const [crm]=await q('SELECT p.*,p.id AS prospect_id,c.name AS company_name,c.location AS company_location,c.domain AS company_domain FROM prospects p JOIN companies c ON p.company_id=c.id AND p.client_id=c.client_id WHERE p.id=$1',[d.prospect_id]);
  const ids={candidateId:d.candidate_id,crm,tenantId:d.tenant_id,missionId:d.mission_id,programId:d.program_id};
  const [handoff]=await q("SELECT * FROM acquisition_outbound_events WHERE payload->>'decisionId'=$1 AND event_type='scout_autonomous_handoff'",[d.id]);
  const [admission]=await q('SELECT * FROM acquisition_outbound_events WHERE id=$1',[handoff.payload.admissionId]);
  assert.equal(admission.payload.queueId,d.candidate_id);
  const receipt=admission.payload;
  const remove=type=>async()=>assert.equal((await db.query("DELETE FROM acquisition_outbound_events WHERE payload->>'fence'=$1 AND event_type=$2",[receipt.fence,'scout_autonomous_'+type])).rowCount,1);
  const mutate=async(sql,values)=>assert.equal((await db.query(sql,values)).rowCount,1);
  const change=(id,field,value)=>()=>mutate('UPDATE acquisition_outbound_events SET payload=payload || $1::jsonb WHERE id=$2',[{[field]:value},id]);
  const count=async()=>Number((await q("SELECT count(*) n FROM acquisition_candidate_decisions"))[0].n);
  const expected=await count();
  const decisions=[];
  const addDecision=(disposition,extra={})=>async()=>{
    const result=await D.persistDecision(db,{...d.record,disposition,...extra,decidedAt:new Date(+d.decided_at+60000).toISOString()});
    assert.equal(result.persisted,true);
  };
  const faults=[
   ['original',{}],['inventory',{candidateId:d.prospect_id}],
   ['wrong-candidate',{candidateId:other.candidate_id}],
   ['wrong-tenant',{tenantId:'11'}],
   ['wrong-program',{programId:'different-program'}],
   ['wrong-mission',{missionId:'different-mission'}],['wrong-tenant-crm',{crm:{...crm,client_id:11}}],
   ['wrong-prospect',{crm:{...crm,id:other.prospect_id,prospect_id:other.prospect_id}}],
   ['conflicting-prospect-fields',{crm:{...crm,id:other.prospect_id}}],
   ['wrong-company',{crm:{...crm,company_id:other.company_id}}],
   ['without-admission',{},remove('admission')],['without-handoff',{},remove('handoff')],
   ['without-promotion',{},remove('promotion')],['without-outcome',{},remove('outcome')],
   ['wrong-link',{},change(handoff.id,'admissionId','unrelated')],
   ['wrong-queue',{},change(admission.id,'queueId',other.candidate_id)],
   ['wrong-decision',{},change(handoff.id,'decisionId',other.id)],
   ['bad-binding',{},()=>mutate("UPDATE knowledge_evidence SET metadata=metadata || $1::jsonb WHERE tenant_id='10' AND id=$2",[{businessBinding:'0'.repeat(64)},d.record.evidence[0].id])],
   ['bad-record-hash',{},()=>mutate("UPDATE acquisition_candidate_decisions SET record_hash=$1 WHERE id=$2",['0'.repeat(64),d.id])],
   ['revoked',{},()=>mutate("UPDATE acquisition_outbound_programs SET mode='revoked' WHERE id=$1",[d.program_id])],
   ['suppressed',{},()=>mutate("UPDATE prospects SET do_not_contact=true WHERE id=$1",[d.prospect_id])],
   ['new-review',{},()=>mutate("INSERT INTO agent_actions(client_id,action_type,status,payload) VALUES(10,'scout_acquisition_operator_review','pending',$1)",[{candidateKey:receipt.identity.candidateKey,queueId:d.candidate_id}])],
   ['wrong-admission-argument',{admissionId:'unrelated'}],
   ['wrong-queue-argument',{queueId:other.candidate_id}],
   ['wrong-decision-argument',{decisionId:other.id}],
   ['injected-subject',{admitted:{row:{client_id:10,id:d.candidate_id},decisionId:d.id}}],
   ['without-attempt',{},remove('candidate')],
   ['cross-tenant-handoff',{},()=>mutate("UPDATE acquisition_outbound_events SET tenant_id='11' WHERE id=$1",[handoff.id])],
   ['wrong-mission-receipt',{},change(handoff.id,'missionId','foreign-mission')],
   ['without-source',{},()=>mutate("DELETE FROM knowledge_evidence WHERE tenant_id='10' AND id=$1",[d.record.evidence[0].id])],
   ['missing-approval',{},()=>mutate("DELETE FROM acquisition_outbound_events WHERE event_type='scout_autonomous_approved' AND program_id=$1",[d.program_id])],
   ['outreach-review',{},()=>mutate('UPDATE prospects SET ao_outreach_review_required=true WHERE id=$1',[d.prospect_id])],
   ['lost-contact-verification',{},()=>mutate("UPDATE prospects SET email_status='invalid' WHERE id=$1",[d.prospect_id])],
   ['unverified',{},()=>mutate('UPDATE prospects SET email_verified=false WHERE id=$1',[d.prospect_id])],
   ['wrong-company-argument',{companyId:other.company_id}],
   ['wrong-prospect-argument',{prospectId:other.prospect_id}],
   ['wrong-queue-tenant',{},()=>mutate('UPDATE scout_unenriched SET client_id=11 WHERE id=$1',[d.candidate_id])],
   ['without-claim',{},remove('claim')],
   ['duplicate-handoff',{},()=>mutate(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
      SELECT 'duplicate','10',program_id,event_type,payload FROM acquisition_outbound_events WHERE id=$1`,[handoff.id])],
   ['without-admission-decision',{},()=>mutate('DELETE FROM acquisition_candidate_decisions WHERE id=$1',[receipt.decisionId])],
   ['without-promotion-decision',{},()=>mutate('DELETE FROM acquisition_candidate_decisions WHERE id=$1',[d.id])],
   ['changed-evidence',{},()=>mutate("UPDATE knowledge_evidence SET body=body || $1::jsonb WHERE tenant_id='10' AND id=$2",[{statement:'Other statement.'},d.record.evidence[0].id])],
   ['bad-admission-hash',{},()=>mutate("UPDATE acquisition_candidate_decisions SET record_hash=$1 WHERE id=$2",['0'.repeat(64),receipt.decisionId])],
   ['ownership',{},()=>mutate('UPDATE prospects SET assigned_ao_id=22 WHERE id=$1',[d.prospect_id])],
   ['lifecycle',{},()=>mutate("INSERT INTO acquisition_outbound_lifecycle SELECT '10',null,true,'dnc',$1",[crm.email])],
   ['changed-terminal',{},()=>mutate('UPDATE scout_unenriched SET notes=replace(notes,$1,$2) WHERE id=$3',[d.prospect_id,other.prospect_id,d.candidate_id])],
   ['exhausted',{},()=>mutate('UPDATE scout_unenriched SET notes=notes||$1 WHERE id=$2',[' | buyer_evidence_completion: {"attempts":3,"autonomousExhausted":true}',d.candidate_id])],
   ['wrong-premises',{},()=>mutate("UPDATE scout_unenriched SET location='Unrelated premises' WHERE id=$1",[d.candidate_id])],
   ['other-prospect-hold',{},addDecision('reject',{candidateId:d.prospect_id})],
   ['unrelated',{},addDecision('reject',{candidateId:other.candidate_id,prospectId:other.prospect_id,companyId:other.company_id})],
   ...['defer','investigate','reject','pursue'].map(disposition=>['new-'+disposition,{},addDecision(disposition)]),
   ['after-rollback',{}],
  ];
  for(const [name,changes,setup] of faults) {
    await sub.test(name,async()=>{
      await db.query('BEGIN');
      try {
        if(setup)await setup();
        await db.query('SET LOCAL ROLE pulseforge_runtime');
        assert.equal((await q('SELECT current_user'))[0].current_user,'pulseforge_runtime');
        const before=await count();
        const allow=['original','inventory','after-rollback','unrelated'].includes(name);
        for(const candidateId of setup?[d.candidate_id,d.prospect_id]:[ids.candidateId]) {
          const read=await Q.canonicalQualificationForCandidate(db,{...ids,candidateId,...changes});
          const created=(await count())-before;
          decisions.push({name,ok:read.ok,same:read.decision?.id===d.id,code:read.code,created});
          assert.equal(read.ok,allow,read.code);
          if(allow)assert.equal(read.decision?.id,d.id);
          assert.equal(created,0);
        }
      } finally {await db.query('ROLLBACK')}
      assert.equal(await count(),expected);
    });
  }
  assert.equal(guard.attempts(),0);
  sub.diagnostic('LOCAL_CONTROLS_Q '+JSON.stringify({external:guard.attempts(),decisions}));
 }finally{await db.end()}
}
module.exports={concurrent,fixed};
