'use strict';
// Offline acceptance using the unchanged authoritative candidate snapshot.
// Mission/grant/program/ownership state below is an explicitly synthetic,
// isolated fixture; it is not evidence of production eligibility.
require('./helpers/denyExternalProviders.cjs');
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { randomUUID } = require('node:crypto');
const { Client } = require('pg');
const { startResearchOnlyHarness } = require('./helpers/scoutResearchOnlyFixture');
const { createTrackedPostgresPool, closePostgresPool } = require('./helpers/closePostgresPool');
const { buildRetainedImport, importToIsolatedStore, previewProductionImport,
  executeProductionImport, COHORT } = require('../services/scoutCandidateMaturityImport');
const { routeCandidate, POLICY_VERSION } = require('../services/scoutCandidateRouting');
const { routeRef } = require('../services/scoutCandidateEnrichmentHandoff');
const { premisesKey, VERSION } = require('../services/scoutCandidateMaturity');
const missions = require('../services/scoutResearchMission');
const agent = require('../scoutUnenrichedEnrichmentAgent');
const { hash } = require('../services/scoutBoundedAcquisitionBudget');
const { facilityBuyerSuccessorMission } = require('../scripts/activateAnchorFacilityBuyerMission');

const paths = { snapshotPath: '/workspace/work/scout-p0-032a-private/snapshot.txt',
  sourcePlanPath: '/workspace/work/scout-p0-033c-private/reconciled-source-plan.json',
  receiptPath: '/workspace/work/scout-p0-033d-private/state.json' };
const missionId = 'mission_anchor_facility_research_5f7703a7ab0a32beea61';
const grantId = 'bbc8697c7f1d858d0299169e590c6b25bbb5084d5cd7932a7d88d7777375a6cd';
const selected = [90, 93, 103, 110];

test('SCOUT-P0-038A exact retained cohort: scoped reconciliation and isolated governed enrichment',
  { skip: !Object.values(paths).every(p => fs.existsSync(p)), timeout: 240000 }, async t => {
    const bundle = buildRetainedImport(paths);
    assert.deepEqual(bundle.results.map(x => x.candidate.id).sort((a,b) => a-b), COHORT);
    const h = await startResearchOnlyHarness();
    const previousMaintenance = process.env.ANCHOR_EMAIL_RECOVERY_MAINTENANCE;
    let db;
    t.after(async () => {
      if (db) await closePostgresPool(db);
      process.env.ANCHOR_EMAIL_RECOVERY_MAINTENANCE = previousMaintenance;
      await h.close();
    });
    // Clone the release-schema disposable fixture into the importer's exact
    // local-only database identity. No production connection is used.
    await closePostgresPool(h.pool);
    const admin = new Client({ connectionString: h.postgres.connectionString });
    await admin.connect();
    try { await admin.query('CREATE DATABASE scout_p0_035_isolated TEMPLATE postgres'); }
    finally { await admin.end(); }
    const uri = new URL(h.postgres.connectionString);
    uri.pathname = '/scout_p0_035_isolated';
    db = createTrackedPostgresPool({ connectionString: uri.toString(), max: 10 });
    assert.equal((await db.query('SELECT current_database() AS name')).rows[0].name, 'scout_p0_035_isolated');
    const program = (await db.query("SELECT * FROM acquisition_outbound_programs WHERE tenant_id='10' ORDER BY authorized_at DESC LIMIT 1")).rows[0];
    const predecessor = (await db.query("SELECT * FROM acquisition_missions WHERE id=$1", [program.source_mission_id])).rows[0];
    const successor = facilityBuyerSuccessorMission(predecessor);
    await db.query(`INSERT INTO acquisition_missions(id,tenant_id,objective,target_segment,payload,stage,status,client_id)
      VALUES($1,'10',$2,'commercial_cleaning_buyers',$3,'discover','active',10)`, [successor.id,successor.objective,successor]);
    await db.query('UPDATE acquisition_outbound_programs SET source_mission_id=$2 WHERE id=$1', [program.id,successor.id]);
    const staged = missions.buildResearchMission(predecessor, new Date().toISOString());
    const payload = { ...staged, id: missionId };
    await db.query(`INSERT INTO scout_research_missions
      (id,tenant_id,program_id,predecessor_mission_id,target_successor_mission_id,approval_ref,payload,
       mission_hash,targeting_hash,operator_id,approver_session_hash)
      VALUES($1,'10',$2,$3,$4,'isolated-cohort-mission',$5,$6,$7,'71',$8)`,
    [missionId,program.id,predecessor.id,successor.id,payload,hash(payload),missions.targetingHash(payload),'a'.repeat(64)]);
    // Synthetic revoked grant and eight completed cycle FK rows preserve the
    // candidate's original grant/cycle identities without issuing authority.
    const approvalRef = 'isolated-cohort-grant';
    const manifest = { version: '2', kind: 'scout_research_only', researchMissionId: missionId,
      tenantId: '10', approvalRef, programId: program.id, missionId: predecessor.id,
      fingerprint: 'b'.repeat(64), permissions: { discovery:true,enrichment:false,verification:false,
        preparation:false,outbound:false }, providers:['google_places'],
      authorizationEvidence:{statement:'Synthetic isolated cohort schema fixture.'} };
    await db.query(`INSERT INTO scout_research_only_grants
      (grant_id,approval_ref,tenant_id,program_id,mission_id,research_mission_id,search_fingerprint,
       manifest,operator_id,operator_role,approver_session_hash,max_cycles,daily_google_usd_micros,
       not_before,expires_at)
      VALUES($1,$2,'10',$3,$4,$5,$6,$7,'71','admin',$8,8,5000000,
        now()-interval '1 hour',now()+interval '1 day')`,
    [grantId,approvalRef,program.id,predecessor.id,missionId,manifest.fingerprint,manifest,'c'.repeat(64)]);
    for (let number=1;number<=8;number++) {
      await db.query(`INSERT INTO scout_research_cycle_releases
        (release_id,grant_id,tenant_id,previous_allowance,released_cycles,administrator_id,
         approver_session_hash,approval_reference,authorization_statement,kind)
        VALUES($1,$2,'10',$3,$4,'71',$5,$6,$7,$8)`, [hash(`isolated-release-${number}`),grantId,
        number-1,number,'c'.repeat(64),number===1?approvalRef:`isolated-release-${number}`,
        'Synthetic isolated cohort schema fixture.',number===1?'initial_install':'administrative']);
      await db.query(`INSERT INTO scout_research_only_cycles
        (grant_id,cycle_number,tenant_id,cycle_id,execution_token,state,lease_expires_at)
        VALUES($1,$2,'10',$3,$4,'claimed',now()+interval '1 hour')`,
      [grantId,number,`isolated-cycle-${number}`,randomUUID()]);
      await db.query(`UPDATE scout_research_only_cycles SET state='completed',finished_at=now(),result='{}'
        WHERE grant_id=$1 AND cycle_number=$2`,[grantId,number]);
    }
    await db.query(`UPDATE scout_research_only_grants SET revoked_at=now(),
      revoke_approval_ref='isolated-revocation',revoked_by='fixture' WHERE grant_id=$1`,[grantId]);
    for (const { candidate:c } of bundle.results) await db.query(`INSERT INTO scout_research_candidates
      (id,tenant_id,research_mission_id,grant_id,cycle_number,company,name_key,domain,website_url,
       vertical,location,notes,discovered_at)
      VALUES($1,'10',$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
    [c.id,missionId,grantId,c.cycle_number,c.company,c.company.trim().toLowerCase(),c.domain,c.website_url,
      c.vertical,c.location,c.notes,c.discovered_at]);
    // Existing production qualification table represented as an empty isolated
    // schema fixture. No definitive decisions are imported or written.
    await db.query(`CREATE TABLE scout_candidate_commercial_qualifications (
      research_candidate_id bigint PRIMARY KEY, tenant_id text NOT NULL)`);
    const importContext={releaseRevision:'290bf0988334fca41bf95bf8d45a391653315402',isolatedFixture:true};
    const preview=await previewProductionImport(db,paths,importContext);
    assert.equal(preview.expectedRecords,37);
    assert.equal(preview.newRecords,37);
    assert.deepEqual(preview.candidateIds,COHORT.map(String));
    assert.equal((await db.query('SELECT count(*)::int n FROM scout_candidate_maturity_records')).rows[0].n,0);
    // Simulate bad reads at the connection boundary while retaining the real
    // isolated PostgreSQL transaction and unchanged immutable cohort rows.
    const alteredRead=(fragment,change)=>({async connect(){const client=await db.connect();return{
      async query(sql,params){const result=await client.query(sql,params);
        return sql.includes(fragment)?change(result):result;},release(){client.release();}};}});
    await assert.rejects(previewProductionImport(alteredRead("to_regclass('public.scout_candidate_maturity_records')",
      result=>({rows:[{...result.rows[0],maturity:null}]})),paths,importContext),/migration_prerequisites/);
    const candidateQuery='FROM scout_research_candidates WHERE tenant_id';
    for(const change of [result=>({rows:result.rows.slice(1)}),
      result=>({rows:result.rows.map((row,i)=>i===0?{...row,tenant_id:'11'}:row)}),
      result=>({rows:result.rows.map((row,i)=>i===0?{...row,company:'Changed Company'}:row)}),
      result=>({rows:result.rows.map((row,i)=>i===0?{...row,location:'Other Premises'}:row)})])
      await assert.rejects(previewProductionImport(alteredRead(candidateQuery,change),paths,importContext),
        /cohort_identity|candidate_identity_drift/);
    const productionIdentity=alteredRead('SELECT current_database() AS name',
      ()=>({rows:[{name:'pulseforge_production'}]}));
    productionIdentity.options=db.options;
    await assert.rejects(importToIsolatedStore(productionIdentity,paths),/isolated_database_required/);
    await assert.rejects(previewProductionImport(db,paths,{...importContext,isolatedFixture:false,
      serverAddress:preview.serverAddress}),/production_database_identity/);
    await assert.rejects(previewProductionImport(db,paths,{...importContext,releaseRevision:'bad'}),
      /release_revision_required/);
    const importAuthority={id:'isolated-cohort-import',kind:'import',tenantId:'10',missionId,grantId,
      candidateIds:preview.candidateIds,database:preview.database,serverAddress:preview.serverAddress,
      releaseRevision:preview.releaseRevision,snapshotSha256:preview.snapshotSha256,
      sourcePlanSha256:preview.sourcePlanSha256,receiptSha256:preview.receiptSha256,
      planHash:preview.planHash,executionRef:'SCOUT-P0-041-fixture',backupRef:'isolated-backup-fixture',
      releaseApprovalRef:'isolated-approval-fixture',expiresAt:'2099-01-01T00:00:00Z'};
    await assert.rejects(executeProductionImport(db,paths,importContext,{...importAuthority,planHash:'0'.repeat(64)}),
      /import_authority_invalid/);
    await assert.rejects(executeProductionImport(db,paths,importContext,undefined),/import_authority_invalid/);
    await assert.rejects(executeProductionImport(db,paths,importContext,
      {...importAuthority,releaseRevision:'0'.repeat(40)}),/import_authority_invalid/);
    assert.equal((await db.query('SELECT count(*)::int n FROM scout_candidate_maturity_records')).rows[0].n,0);
    const attempts=await Promise.allSettled([1,2].map(()=>executeProductionImport(db,paths,importContext,importAuthority)));
    assert.equal(attempts.filter(x=>x.status==='fulfilled').length,1);
    assert.equal(attempts.filter(x=>x.status==='rejected').length,1);
    assert.equal(attempts.find(x=>x.status==='fulfilled').value.inserted,37);
    const afterImport=await previewProductionImport(db,paths,importContext);
    assert.equal(afterImport.newRecords,0);
    assert.equal(afterImport.existingRecords,37);
    await assert.rejects(executeProductionImport(db,paths,importContext,importAuthority),
      /import_authority_invalid|import_authority_consumed/);
    await assert.rejects(executeProductionImport(db,paths,importContext,
      {...importAuthority,id:'stale-plan-replay'}),/import_authority_invalid/);
    assert.equal((await importToIsolatedStore(db,paths)).inserted,0);
    await db.query('ALTER TABLE anchor_email_recovery_control RENAME TO anchor_email_recovery_control_parked');
    process.env.ANCHOR_EMAIL_RECOVERY_MAINTENANCE='false';
    const before=(await db.query(`SELECT id::int,to_jsonb(c) AS row FROM scout_research_candidates c
      WHERE research_mission_id=$1 ORDER BY id`,[missionId])).rows;
    const baseline=(await db.query(`SELECT
      (SELECT count(*)::int FROM scout_unenriched WHERE client_id=10) AS queue,
      (SELECT count(*)::int FROM prospects WHERE client_id=10) AS prospects,
      (SELECT count(*)::int FROM acquisition_outbound_items WHERE tenant_id='10') AS outbound`)).rows[0];
    assert.equal(before.length,25);
    assert.equal(before.filter(x=>x.row.reconciled_at).length,0);
    const bindings=[];
    for (const id of selected) {
      const c=(await db.query('SELECT * FROM scout_research_candidates WHERE id=$1',[id])).rows[0];
      const records=(await db.query('SELECT * FROM scout_candidate_maturity_records WHERE research_candidate_id=$1',[id])).rows;
      const route=routeCandidate(c,records);
      assert.equal(route.pathway,'relationship_only');
      bindings.push({id:String(id),premisesKey:premisesKey(c),maturityAssessmentRef:route.maturityAssessmentRef,
        routingAssessmentRef:routeRef(c,route),routingPolicyVersion:POLICY_VERSION});
    }
    const scope={tenantId:'10',candidates:bindings};
    const plan=await missions.previewReconciliation(db,{researchMissionId:missionId,scope});
    assert.deepEqual(plan.blockers,[]);
    assert.deepEqual(plan.candidateIds,selected.map(String));
    const authority={id:'isolated-cohort-reconcile',kind:'reconciliation',tenantId:'10',missionId,
      planHash:plan.planHash,executionRef:'SCOUT-P0-038A-fixture',expiresAt:'2099-01-01T00:00:00Z'};
    const input={researchMissionId:missionId,scope,authority,approvalRef:authority.executionRef,confirm:plan.planHash};
    const applied=await missions.applyReconciliation(db,input);
    assert.equal(applied.queued,4);
    assert.deepEqual(await missions.applyReconciliation(db,input),applied);
    const after=(await db.query(`SELECT id::int,to_jsonb(c) AS row FROM scout_research_candidates c
      WHERE research_mission_id=$1 ORDER BY id`,[missionId])).rows;
    assert.deepEqual(after.filter(x=>!selected.includes(x.id)),before.filter(x=>!selected.includes(x.id)));
    assert.deepEqual(after.filter(x=>x.row.reconciled_at).map(x=>x.id),selected);
    assert.equal((await db.query("SELECT count(*)::int n FROM scout_candidate_execution_receipts WHERE kind='reconciliation' AND status='completed'")).rows[0].n,1);
    const first=after.find(x=>x.id===90).row;
    const firstBinding=bindings[0];
    const trialAuthority={id:'isolated-negative',kind:'enrichment',tenantId:'10',candidateId:90,
      premisesKey:firstBinding.premisesKey,missionId,queueId:first.reconciled_queue_id,
      routingPolicyVersion:POLICY_VERSION,maturityVersion:VERSION,
      routingAssessmentRef:firstBinding.routingAssessmentRef,
      maturityAssessmentRef:firstBinding.maturityAssessmentRef,
      executionRef:'SCOUT-P0-038A-fixture',expiresAt:'2099-01-01T00:00:00Z',
      objectives:['professional_role'],providers:['synthetic'],sourceTypes:['official_website'],
      maxRequests:1,maxSpendUsd:0,providerCostUsd:{synthetic:0}};
    const noCall={async request(){assert.fail('negative preflight crossed provider boundary');}};
    for(const patch of [{tenantId:'11'},{candidateId:87},{queueId:'wrong-queue'},
      {routingAssessmentRef:'stale-assessment'},{expiresAt:'2020-01-01T00:00:00Z'}])
      await assert.rejects(agent.runGovernedCandidate({db,authority:{...trialAuthority,...patch},
        provider:noCall,isolated:true}));
    await db.query(`INSERT INTO companies(id,client_id,name,domain,website)
      VALUES('isolated-owned',10,$1,$2,$3)`, [first.company,first.domain,`https://${first.domain}`]);
    await db.query(`INSERT INTO prospects(id,client_id,company_id,email,do_not_contact,is_synthetic,
      ao_outreach_review_required,assigned_ao_id,last_contacted_at)
      VALUES('isolated-owned-prospect',10,'isolated-owned',$1,false,true,false,7,now())`,
    [`synthetic-fixture@${first.domain}`]);
    await assert.rejects(agent.runGovernedCandidate({db,authority:trialAuthority,provider:noCall,isolated:true}),
      /governed_eligibility_blocked/);
    await db.query("DELETE FROM prospects WHERE id='isolated-owned-prospect'");
    await db.query("DELETE FROM companies WHERE id='isolated-owned'");
    await db.query("UPDATE scout_unenriched SET vertical='restaurant' WHERE id::text=$1",
      [first.reconciled_queue_id]);
    await assert.rejects(agent.runGovernedCandidate({db,authority:trialAuthority,provider:noCall,isolated:true}),
      /governed_queue_policy_or_identity/);
    await db.query("UPDATE scout_unenriched SET vertical='medical' WHERE id::text=$1",
      [first.reconciled_queue_id]);
    assert.equal((await db.query("SELECT count(*)::int n FROM scout_candidate_execution_receipts WHERE authority_id='isolated-negative'")).rows[0].n,0);
    let calls=0;
    for(const id of selected) {
      const c=(await db.query('SELECT * FROM scout_research_candidates WHERE id=$1',[id])).rows[0];
      const queueId=c.reconciled_queue_id;
      assert.ok(queueId);
      const binding=bindings.find(x=>Number(x.id)===id);
      const auth={id:`isolated-enrichment-${id}`,kind:'enrichment',tenantId:'10',candidateId:id,
        premisesKey:binding.premisesKey,missionId,queueId,routingPolicyVersion:POLICY_VERSION,
        maturityVersion:VERSION,routingAssessmentRef:binding.routingAssessmentRef,
        maturityAssessmentRef:binding.maturityAssessmentRef,executionRef:'SCOUT-P0-038A-fixture',
        expiresAt:'2099-01-01T00:00:00Z',objectives:['professional_role'],providers:['synthetic'],
        sourceTypes:['official_website'],maxRequests:1,maxSpendUsd:0,providerCostUsd:{synthetic:0}};
      const provider={async request(){calls++;return {provider:'synthetic',sourceType:'official_website',spendUsd:0,
        findings:[{tenantId:'10',candidateId:id,premisesKey:binding.premisesKey,
          sourceRef:'https://fixtures.example.invalid/synthetic-professional-contact',
          sourceType:'official_website',observedAt:new Date().toISOString(),
          statement:'Synthetic test data: facilities manager professional role only',
          professionalRole:'Facilities manager',organizationAffiliation:c.company,
          contactVerification:'unverified'}]};}};
      const result=id===90 ? await (async()=>{
        const attempts=await Promise.allSettled([agent.runGovernedCandidate({db,authority:auth,provider,isolated:true}),
          agent.runGovernedCandidate({db,authority:auth,provider,isolated:true})]);
        assert.equal(attempts.filter(x=>x.status==='fulfilled').length,1);
        assert.equal(attempts.filter(x=>x.status==='rejected').length,1);
        return attempts.find(x=>x.status==='fulfilled').value;
      })() : await agent.runGovernedCandidate({db,authority:auth,provider,isolated:true});
      assert.equal(result.requests,1);
      assert.equal(result.findings[0].confirmedPurchasingAuthority,'unknown');
      assert.equal(result.findings[0].buyingIntent,'unknown');
      await assert.rejects(agent.runGovernedCandidate({db,authority:auth,provider,isolated:true}),
        /authority_consumed/);
    }
    assert.equal(calls,4);
    const receipts=(await db.query(`SELECT authority_id,kind,candidate_ids,request_count,reserved_spend_usd,status,result
      FROM scout_candidate_execution_receipts ORDER BY authority_id`)).rows;
    assert.equal(receipts.length,6);
    assert.equal(receipts.filter(x=>x.kind==='import'&&x.status==='completed').length,1);
    assert.equal(receipts.filter(x=>x.kind==='enrichment'&&x.status==='completed'&&x.request_count===1
      && Number(x.reserved_spend_usd)===0).length,4);
    const final=(await db.query(`SELECT
      (SELECT count(*)::int FROM scout_unenriched WHERE client_id=10) AS queue,
      (SELECT count(*)::int FROM prospects WHERE client_id=10) AS prospects,
      (SELECT count(*)::int FROM acquisition_outbound_items WHERE tenant_id='10') AS outbound`)).rows[0];
    assert.deepEqual(final,{queue:baseline.queue+4,prospects:baseline.prospects,outbound:baseline.outbound});
    console.log('SCOUT-P0-038A isolated accounting',JSON.stringify({before:{candidates:before.length,reconciled:0},
      after:{candidates:after.length,reconciled:selected,untouched:21},queueLinks:after.filter(x=>selected.includes(x.id))
        .map(x=>({id:x.id,queueId:x.row.reconciled_queue_id})),receiptCount:receipts.length,
      queueBefore:baseline.queue,queueAfter:final.queue,prospectsBefore:baseline.prospects,
      prospectsAfter:final.prospects,outboundBefore:baseline.outbound,outboundAfter:final.outbound,
      enrichmentRequests:calls,spendUsd:0,syntheticContactData:true}));
  });
