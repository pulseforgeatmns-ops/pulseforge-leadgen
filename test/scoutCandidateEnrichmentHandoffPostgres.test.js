'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const {execFileSync}=require('node:child_process');
const {Pool}=require('pg');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
const {premisesKey,VERSION}=require('../services/scoutCandidateMaturity');
const {makeRecord}=require('../services/scoutCandidateMaturityImport');
const {POLICY_VERSION}=require('../services/scoutCandidateRouting');
const H=require('../services/scoutCandidateEnrichmentHandoff');
function available(){try{execFileSync('sh',['-c','command -v initdb && command -v pg_ctl'],{stdio:'ignore'});return true}catch{return false}}
const isolatedUrl=process.env.SCOUT_HANDOFF_TEST_DATABASE_URL || null;
test('isolated PostgreSQL atomically claims authority and durably records synthetic handoff',{
  skip:!available()&&!isolatedUrl,timeout:60000},async()=>{
  if(isolatedUrl){const url=new URL(isolatedUrl);assert.equal(url.pathname,'/scout_p0_037_isolated');
    assert.ok(['127.0.0.1','localhost','::1'].includes(url.hostname));}
  const instance=isolatedUrl?null:await startDisposablePostgres('scout-handoff-');
  const db=new Pool({connectionString:isolatedUrl||instance.connectionString});
  try{
    if(isolatedUrl)assert.equal((await db.query('SELECT current_database() AS name')).rows[0].name,
      'scout_p0_037_isolated');
    await db.query('DROP TABLE IF EXISTS isolated_events, isolated_receipts');
    await db.query(`CREATE TABLE isolated_receipts (authority_id text PRIMARY KEY, receipt jsonb NOT NULL);
      CREATE TABLE isolated_events (id bigserial PRIMARY KEY, authority_id text NOT NULL REFERENCES isolated_receipts,
        event jsonb NOT NULL);`);
    const store={async claim(receipt){const result=await db.query(`INSERT INTO isolated_receipts VALUES($1,$2::jsonb)
      ON CONFLICT DO NOTHING`,[receipt.authorityId,JSON.stringify(receipt)]);return result.rowCount===1},
      async append(id,event){await db.query('INSERT INTO isolated_events(authority_id,event) VALUES($1,$2::jsonb)',
        [id,JSON.stringify(event)])}};
    const c={id:500,tenant_id:'10',research_mission_id:'mission-test',company:'Granite Distribution',
      location:'100 Commerce Dr, Nashua, NH',notes:'| facility_decision: {"procurement":{"facilityId":"site:500"}}'};
    const key=premisesKey(c);const base={tenant_id:'10',research_candidate_id:'500',premises_key:key,
      evidence_record_ids:[],conflict_record_ids:[]};
    const fact=(dimension,payload)=>makeRecord({...base,kind:'evidence',dimension,finding:'supported',
      source_ref:'https://granite.example/facility',source_observed_at:'2026-12-14T00:00:00Z',
      assessment_version:null,payload});
    const records=[fact('facility_identity',{applicablePremises:['site:500']}),fact('facility_category',{category:'warehouse'}),
      fact('geography',{city:'Nashua',state:'NH'})];
    records.push(makeRecord({...base,kind:'assessment',dimension:'target_profile_fit',finding:'supported',
      source_ref:null,source_observed_at:null,assessment_version:VERSION,
      evidence_record_ids:records.map(x=>x.id),payload:{}}));
    const assessment=H.assessEnrichmentEligibility({candidate:c,records});
    const auth={id:'reconcile-500',kind:'reconciliation',tenantId:'10',candidateId:500,premisesKey:key,
      routingPolicyVersion:POLICY_VERSION,maturityVersion:VERSION,routingAssessmentRef:assessment.routingAssessmentRef,
      maturityAssessmentRef:assessment.maturityAssessmentRef,executionRef:'TEST-APPROVAL',
      expiresAt:'2099-01-01T00:00:00Z',missionId:'mission-test',planHash:'a'.repeat(64)};
    let applied=0;
    const reconciliation={async previewReconciliation(){return{candidateIds:['500'],planHash:'a'.repeat(64),blockers:[]}},
      async applyReconciliation(){applied++;await db.query(`CREATE TABLE IF NOT EXISTS isolated_queue
        (candidate_id bigint PRIMARY KEY,tenant_id text NOT NULL)`);
        await db.query('INSERT INTO isolated_queue VALUES(500,$1) ON CONFLICT DO NOTHING',['10']);
        return{queued:1,prospectsCreated:0,sent:0}}};
    const [first,second]=await Promise.allSettled([1,2].map(()=>H.executeReconciliation({candidate:c,records,
      assessment,authority:auth,missionId:'mission-test',pool:db,receiptStore:store,reconciliation,isolated:true})));
    assert.equal([first,second].filter(x=>x.status==='fulfilled').length,1);
    assert.equal([first,second].filter(x=>x.status==='rejected').length,1);
    assert.equal(applied,1);
    assert.equal((await db.query('SELECT count(*)::int AS n FROM isolated_queue')).rows[0].n,1);
    const events=(await db.query('SELECT event->>\'status\' AS status FROM isolated_events ORDER BY id')).rows;
    assert.deepEqual(events.map(x=>x.status),['completed']);
    assert.equal((await db.query('SELECT count(*)::int AS n FROM isolated_receipts')).rows[0].n,1);
  }finally{await db.end();if(instance)await instance.stop()}
});
