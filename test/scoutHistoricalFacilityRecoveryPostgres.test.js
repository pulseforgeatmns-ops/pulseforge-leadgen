'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const { startResearchOnlyHarness } = require('./helpers/scoutResearchOnlyFixture');
const recovery = require('../services/scoutHistoricalFacilityRecovery');
const { candidateKey } = require('../services/scoutCandidateTickets');
const { SOURCE_GRANT } = recovery;

test('recovery attribution cannot change a completed cycle ledger or duplicate a candidate', { timeout: 120000 }, async t => {
  const h = await startResearchOnlyHarness();
  t.after(() => h.close());
  const { pool, actor } = h;
  const missions = require('../services/scoutResearchMission');
  const preview = await missions.previewResearchMission(pool, { approvalRef: 'synthetic-historical-recovery-mission' }, actor);
  const installed = await missions.installResearchMission(pool, {
    approvalRef: 'synthetic-historical-recovery-mission', mission: preview.mission, missionHash: preview.missionHash,
  }, actor);
  const program = (await pool.query("SELECT id,source_mission_id FROM acquisition_outbound_programs WHERE tenant_id='10' ORDER BY authorized_at DESC LIMIT 1")).rows[0];
  const fp = 'f'.repeat(64), legacyCandidateKey = 'a'.repeat(64), runId = 'e'.repeat(64);
  const manifest = { version: 2, kind: 'scout_research_only', tenantId: '10', approvalRef: 'synthetic-source-grant',
    programId: program.id, missionId: program.source_mission_id, researchMissionId: installed.missionId,
    fingerprint: fp, permissions: { discovery: true, enrichment: false, verification: false, preparation: false, outbound: false },
    providers: ['google_places'], researchMissionHash: preview.missionHash,
    authorizationPolicyVersion: 'scout-research-authorization-v1',
    authorizationEvidence: { kind: 'admin_session_approval', statement: 'Synthetic exact-set recovery test.' } };
  await pool.query(`INSERT INTO scout_research_only_grants(grant_id,approval_ref,tenant_id,program_id,mission_id,
    research_mission_id,search_fingerprint,manifest,operator_id,operator_role,approver_session_hash,max_cycles,
    daily_google_usd_micros,not_before,expires_at)
    VALUES($1,'synthetic-source-grant','10',$2,$3,$4,$5,$6::jsonb,$7,'admin',$8,8,5000000,
      now()-interval '1 hour',now()+interval '1 day')`,
  [SOURCE_GRANT,program.id,program.source_mission_id,installed.missionId,fp,JSON.stringify(manifest),actor.id,'b'.repeat(64)]);
  await pool.query(`INSERT INTO scout_research_cycle_releases(release_id,grant_id,tenant_id,
    previous_allowance,released_cycles,administrator_id,approver_session_hash,approval_reference,
    authorization_statement,kind)
    VALUES($1,$2,'10',0,1,$3,$4,'synthetic-source-grant','Synthetic exact-set recovery test.','initial_install')`,
  ['c'.repeat(64),SOURCE_GRANT,actor.id,'b'.repeat(64)]);
  await pool.query(`INSERT INTO scout_research_only_cycles(grant_id,cycle_number,tenant_id,cycle_id,
    execution_token,state,lease_expires_at,finished_at,result)
    VALUES($1,1,'10',$2,gen_random_uuid(),'claimed',now()+interval '1 hour',NULL,NULL)`,
  [SOURCE_GRANT,'obj:94904f8c-1dec-4224-967e-1f9a004c626a:4']);
  await pool.query(`CREATE TABLE max_durable_execution_tasks(id uuid PRIMARY KEY,tenant_id text,
    objective_id uuid,specialist text)`);
  await pool.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,specialist)
    VALUES($1,'10',$2,'max_objective')`,
  ['94904f8c-1dec-4224-967e-1f9a004c626a','ab58c450-3faf-584b-8e6f-140aceecc6ec']);
  const queryKey = 'd'.repeat(64);
  const names = ['Merrimack Smiles','Dental Designs of New England',
    'My Merrimack Dentist - Yelena Popkova DDS','Brar Family Dentistry','Shewemi Family Dental',
    'Something To Smile About','Merrimack Dental Associates','Pleasant Smiles Dental'];
  const raw = recovery.PLACE_IDS.map((placeId, i) => ({ tenantId: '10', companyName: names[i], placeId,
    website: `https://recovered-dental-${i}.example`, source: 'google_places', facilityResearchRecovery: true,
    address: `${75 + i} Daniel Webster Hwy, Merrimack, NH 03054, USA`,
    placeTypes: i === 6 ? ['health','point_of_interest'] : ['dentist','health','point_of_interest'] }));
  await pool.query(`INSERT INTO scout_tenant_query_owners(tenant_id,query_key,root_query_key,query_text,search_fingerprint)
    VALUES('10',$1,$1,'dental office merrimack NH',$2)`, [queryKey,fp]);
  await pool.query(`INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,
    state,candidates,handled_at) VALUES('10',$1,$2,'places-market-query-v1','handled',$3::jsonb,clock_timestamp())`,
  [fp,queryKey,JSON.stringify(raw)]);
  const payloadHash = createHash('sha256').update(JSON.stringify(raw)).digest('hex');
  for (let i = 0; i < raw.length; i++) {
    const key = candidateKey(raw[i]);
    await pool.query(`INSERT INTO scout_candidate_work(tenant_id,search_fingerprint,plan_version,ticket_version,
      candidate_key,state,reason,membership_revision,attempts,outcome_evidence)
      VALUES('10',$1,'places-market-query-v1','candidate-ticket-v1',$2,'blocked',
        'business_evidence_not_authorized',1,1,$3::jsonb)`,
    [fp,key,JSON.stringify({ admissionReason: 'unclassifiable_vertical',facilityDecision: {
      version: 'anchor-facility-research-v2', recognition: { reason: 'facility_category_evidence_missing' } } })]);
    await pool.query(`INSERT INTO scout_candidate_memberships(tenant_id,search_fingerprint,plan_version,
      ticket_version,query_key,payload_hash,ordinal,member_key,candidate_key,raw_candidate)
      VALUES('10',$1,'places-market-query-v1','candidate-ticket-v1',$2,$3,$4,$5,$6,$7::jsonb)`,
    [fp,queryKey,payloadHash,i,createHash('sha256').update(`member-${i}`).digest('hex'),key,JSON.stringify(raw[i])]);
  }
  await pool.query(`UPDATE scout_research_only_cycles SET state='completed',finished_at=clock_timestamp(),
    result=$2::jsonb WHERE grant_id=$1 AND cycle_number=1`, [SOURCE_GRANT,
    JSON.stringify({ retainedCandidates: 0, providerReceipt: { providers: [{ provider: 'google_places',
      status: 'completed', queries: [{ httpStatus: 200 }] }] } })]);
  await pool.query(`INSERT INTO scout_candidate_work(tenant_id,search_fingerprint,plan_version,ticket_version,
    candidate_key,state,reason,attempts,outcome_evidence)
    VALUES('10',$1,'places-market-query-v1','candidate-ticket-v1',$2,'blocked','business_evidence_not_authorized',1,$3::jsonb)`,
  [fp,legacyCandidateKey,JSON.stringify({ facilityDecision: { version: 'anchor-facility-research-v2',
    recognition: { reason: 'facility_category_evidence_missing' } } })]);
  const unrelatedKey = 'b'.repeat(64);
  await pool.query(`INSERT INTO scout_candidate_work(tenant_id,search_fingerprint,plan_version,ticket_version,
    candidate_key,state,reason,attempts,outcome_evidence)
    VALUES('10',$1,'places-market-query-v1','candidate-ticket-v1',$2,'blocked',
      'business_evidence_not_authorized',1,'{}'::jsonb)`, [fp,unrelatedKey]);
  await pool.query(`INSERT INTO scout_historical_facility_recoveries(id,tenant_id,root_task_id,
    source_grant_id,source_cycle_number,research_mission_id,authorization_ref,manifest_hash,manifest,
    operator_id,classifier_version)
    VALUES($1,'10',$2,$3,1,$4,'synthetic-exact-eight',$1,'{}'::jsonb,$5,'anchor-facility-research-v3')`,
  [runId,'94904f8c-1dec-4224-967e-1f9a004c626a',SOURCE_GRANT,installed.missionId,actor.id]);
  const item = (await pool.query(`INSERT INTO scout_historical_facility_recovery_items(recovery_id,tenant_id,
    research_mission_id,search_fingerprint,plan_version,ticket_version,candidate_key,place_id,original_state,
    original_reason,original_outcome,original_attempts,attempt_token,classifier_version)
    VALUES($1,'10',$2,$3,'places-market-query-v1','candidate-ticket-v1',$4,'synthetic-place',
      'blocked','business_evidence_not_authorized','{}'::jsonb,1,gen_random_uuid(),'anchor-facility-research-v3') RETURNING id`,
  [runId,installed.missionId,fp,legacyCandidateKey])).rows[0];
  await assert.rejects(pool.query(`INSERT INTO scout_historical_facility_recovery_items(recovery_id,tenant_id,
    research_mission_id,search_fingerprint,plan_version,ticket_version,candidate_key,place_id,original_state,
    original_reason,original_outcome,original_attempts,attempt_token,classifier_version)
    VALUES($1,'10',$2,$3,'places-market-query-v1','candidate-ticket-v1',$4,'synthetic-place',
      'blocked','business_evidence_not_authorized','{}'::jsonb,1,gen_random_uuid(),'anchor-facility-research-v3')`,
  [runId,installed.missionId,fp,legacyCandidateKey]), 'the original ticket key can be recovered only once');
  await assert.rejects(pool.query(`INSERT INTO scout_historical_facility_recovery_items(recovery_id,tenant_id,
    research_mission_id,search_fingerprint,plan_version,ticket_version,candidate_key,place_id,original_state,
    original_reason,original_outcome,original_attempts,attempt_token,classifier_version)
    VALUES($1,'13',$2,$3,'places-market-query-v1','candidate-ticket-v1',$4,'wrong-tenant',
      'blocked','business_evidence_not_authorized','{}'::jsonb,1,gen_random_uuid(),'anchor-facility-research-v3')`,
  [runId,installed.missionId,fp,legacyCandidateKey]));
  const insertCandidate = (grant, cycle, recoveryItem) => pool.query(`INSERT INTO scout_research_candidates
    (tenant_id,research_mission_id,grant_id,cycle_number,recovery_item_id,company,name_key,domain)
    VALUES('10',$1,$2,$3,$4,'Synthetic Dental','synthetic dental','synthetic-dental.example') RETURNING id`,
  [installed.missionId,grant,cycle,recoveryItem]);
  const db = await pool.connect();
  try {
    await db.query('BEGIN');
    await db.query(`INSERT INTO scout_research_candidates(tenant_id,research_mission_id,recovery_item_id,
      company,name_key,domain) VALUES('10',$1,$2,'Synthetic Dental','synthetic dental','synthetic-dental.example')`,
    [installed.missionId,item.id]);
    await db.query(`UPDATE scout_historical_facility_recovery_items SET state='finished',final_state='handled',
      final_reason='queued',finished_at=clock_timestamp() WHERE id=$1`, [item.id]);
    await db.query('ROLLBACK');
  } finally { db.release(); }
  assert.equal((await pool.query('SELECT count(*)::int AS n FROM scout_research_candidates WHERE recovery_item_id=$1',
    [item.id])).rows[0].n, 0, 'a failed recovery transaction leaves no candidate');
  assert.equal((await pool.query('SELECT state FROM scout_historical_facility_recovery_items WHERE id=$1',
    [item.id])).rows[0].state, 'claimed', 'a failed recovery transaction leaves no partial disposition');
  const candidate = (await insertCandidate(null,null,item.id)).rows[0];
  await assert.rejects(insertCandidate(SOURCE_GRANT,1,item.id));
  await assert.rejects(insertCandidate(null,null,item.id));
  await pool.query(`UPDATE scout_historical_facility_recovery_items SET state='finished',final_state='handled',
    final_reason='queued',candidate_id=$2,finished_at=clock_timestamp() WHERE id=$1`, [item.id,candidate.id]);
  await assert.rejects(pool.query("UPDATE scout_historical_facility_recovery_items SET final_reason='already_queued' WHERE id=$1", [item.id]));
  const ledger = (await pool.query(`SELECT
    (SELECT count(*)::int FROM scout_research_candidates WHERE grant_id=$1 AND cycle_number=1) AS cycle_candidates,
    (SELECT count(*)::int FROM scout_research_candidates WHERE recovery_item_id=$2) AS recovery_candidates,
    (SELECT result->>'retainedCandidates' FROM scout_research_only_cycles WHERE grant_id=$1 AND cycle_number=1) AS published`,
  [SOURCE_GRANT,item.id])).rows[0];
  assert.deepEqual(ledger, { cycle_candidates: 0, recovery_candidates: 1, published: '0' });

  const priorFlag = process.env.SCOUT_ANCHOR_FACILITY_RECOVERY_ENABLED;
  const priorFetch = globalThis.fetch;
  process.env.SCOUT_ANCHOR_FACILITY_RECOVERY_ENABLED = 'true';
  globalThis.fetch = () => assert.fail('historical recovery must not call a provider');
  t.after(() => { if (priorFlag === undefined) delete process.env.SCOUT_ANCHOR_FACILITY_RECOVERY_ENABLED;
    else process.env.SCOUT_ANCHOR_FACILITY_RECOVERY_ENABLED = priorFlag; globalThis.fetch = priorFetch; });
  const plan = await recovery.preview(pool, { authorizationRef: 'synthetic-dental-recovery' }, actor);
  assert.equal(plan.manifest.items.length, 8);
  assert.deepEqual(new Set(plan.manifest.items.map(x => x.placeId)), new Set(recovery.PLACE_IDS));
  await require('./helpers/releaseResearchCycle').confirmCycleRelease(pool, actor, 'scout_historical_facility_recovery');
  const [first, competing] = await Promise.allSettled([
    recovery.execute(pool, { manifest: plan.manifest, manifestHash: plan.manifestHash }, actor),
    recovery.execute(pool, { manifest: plan.manifest, manifestHash: plan.manifestHash }, actor),
  ]);
  assert.ok([first,competing].some(x => x.status === 'fulfilled'));
  const recovered = await recovery.inspect(pool, plan.manifestHash);
  assert.equal(recovered.items.length, 8);
  assert.equal(recovered.finished, true);
  assert.equal(recovered.durableRetained, 8);
  assert.ok(recovered.items.every(x => x.original_reason === 'business_evidence_not_authorized'
    && x.final_state === 'handled' && x.final_reason === 'queued'));
  const replay = await recovery.execute(pool, { manifest: plan.manifest, manifestHash: plan.manifestHash }, actor);
  assert.equal(replay.idempotent, true);
  assert.equal((await pool.query('SELECT count(*)::int AS n FROM scout_research_candidates WHERE grant_id=$1 AND cycle_number=1',
    [SOURCE_GRANT])).rows[0].n, 0);
  assert.equal((await pool.query('SELECT count(*)::int AS n FROM scout_research_only_cycles WHERE grant_id=$1',
    [SOURCE_GRANT])).rows[0].n, 1);
  assert.equal((await pool.query('SELECT count(*)::int AS n FROM scout_research_google_spend WHERE grant_id=$1',
    [SOURCE_GRANT])).rows[0].n, 0);
  const unrelated = (await pool.query(`SELECT state,attempts::int AS attempts FROM scout_candidate_work
    WHERE tenant_id='10' AND candidate_key=$1`, [unrelatedKey])).rows[0];
  assert.deepEqual(unrelated, { state: 'blocked', attempts: 1 });
  assert.equal((await pool.query('SELECT count(*)::int AS n FROM scout_historical_facility_recovery_items WHERE candidate_key=$1',
    [unrelatedKey])).rows[0].n, 0);
});
