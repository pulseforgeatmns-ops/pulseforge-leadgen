'use strict';

// Synthetic grants in one fresh cluster per scenario. Only the fixture owner
// seeds history. Preview, installation, consumption and receipts use runtime.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {createHash} = require('node:crypto');
const deny = require('./helpers/denyExternalProviders.cjs');
const {startResearchHarness, REVISION} = require('./helpers/scoutBoundedResearchFixture');
const {restrictedRuntime} = require('./helpers/scoutOrdinaryIntake.cjs');
const {createTrackedPostgresPool, closePostgresPool} = require('./helpers/closePostgresPool');
const {createBacklogRecovery, draftManifest} = require('../services/scoutBacklogRecovery')._test;
const {createCandidateTicketStore,candidateKey} = require('../services/scoutCandidateTickets');
const protection = require('../services/scoutDiscoveryProtection');
const migration = name => fs.readFileSync(path.join(__dirname,'../migrations',name+'.sql'),'utf8');

async function restrictedPool(h,cleanup) {
  const uri = new URL(h.postgres.connectionString);
  const owner = h.pool;
  await restrictedRuntime({after: fn=>cleanup.push(fn),diagnostic(){}},uri,
    async (sql,params) => (await owner.query(sql,params)).rows);
  // Like the repository runtime policy, permit row locking only on the
  // constant singleton column. Quarantine remains immutable to runtime.
  const client = await owner.connect();
  try {
    await client.query('BEGIN');
    await client.query('GRANT UPDATE(singleton) ON anchor_email_recovery_control TO pulseforge_runtime');
    await require('../scripts/database/runtime-operations.cjs').installOperations(client,'pulseforge_runtime',{quarantineOnly:true});
    await client.query('COMMIT');
  } catch (error) { await client.query('ROLLBACK'); throw error; }
  finally {client.release();}
  uri.username = 'pulseforge_runtime';
  const pool = createTrackedPostgresPool({connectionString:uri.href,max:8,connectionTimeoutMillis:1000,
    statement_timeout:30000,query_timeout:30000,lock_timeout:2000});
  cleanup.push(()=>closePostgresPool(pool));
  const {rows:[role]} = await pool.query("SELECT current_user AS login, has_table_privilege('anchor_email_quarantines','UPDATE') AS writable");
  assert.deepEqual(role,{login:'pulseforge_runtime',writable:false});
  return pool;
}

const cases = ['owned before draft','all owned','suppression','prior attempt','competing claim and changed membership',
  'unexpected provider contention','ownership committed while waiting'];
for (const mode of cases) test('restricted backlog recovery / '+mode, async t=>{
  const h = await startResearchHarness();
  const {pool:owner} = h;
  const cleanup = [];
  let holder,execution;
  try {
    await owner.query(migration('2026-10-27-scout-backlog-recovery'));
    // Model the prior synthetic program as revoked before seeding the paused program.
    await owner.query("UPDATE acquisition_outbound_programs SET mode='revoked' WHERE tenant_id='10'");
    await owner.query(migration('2026-09-18-anchor-daily-outbound').match(/CREATE UNIQUE INDEX IF NOT EXISTS acquisition_outbound_one_program[^;]+;/)[0]);
    const f = await h.newManifest();
    const {fingerprint,programId,missionId} = f.manifest;
    const pool = await restrictedPool(h,cleanup);
    const raw = f.raw[3], key = candidateKey(raw);
    const own = (db,r)=>db.query('INSERT INTO companies(id,client_id,name,domain,website) VALUES($1,10,$2,$3,$4)',
      ['owner-'+r.placeId,r.companyName,r.website,'https://'+r.website]);
    if (mode==='owned before draft') await own(owner,raw);
    const recovery = createBacklogRecovery({approvedFingerprint:fingerprint});
    const {manifest,manifestHash} = await draftManifest(pool,{approvalRef:'test-restricted-backlog',programId,missionId,
      quarantineDecisionHash:h.legacy.quarantine.decision_hash,expectedRevision:REVISION,
      notBefore:new Date(Date.now()-1000).toISOString(),expiresAt:new Date(Date.now()+1800000).toISOString(),maxCandidates:20},
      {approvedFingerprint:fingerprint});
    const early = mode==='owned before draft';
    assert.equal(manifest.candidates.length,early ? 19 : 20);
    assert.equal(manifest.candidates.some(c=>c.candidateKey===key),!early);
    await recovery.install(pool,manifest,manifestHash);
    const store = createCandidateTicketStore({pool,tenantId:'10',fingerprint});
    const outside = {...raw,placeId:'unapproved',companyName:'Other Premises',website:'outside.example',address:'90 Main St, Concord, NH 03301'};
    await owner.query("INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates) VALUES('10',$1,'later',$2,'fetched',$3)",
      [fingerprint,manifest.planVersion,JSON.stringify([outside])]);
    await store.transferQuery('later');
    if (mode==='all owned') for (const r of f.raw) await own(owner,r);
    if (mode==='suppression') await owner.query("INSERT INTO acquisition_outbound_lifecycle(tenant_id,suppressed,email) VALUES('10',true,$1)",['hold@'+raw.website]);
    if (mode==='prior attempt') await owner.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES('prior','10','scout_autonomous_candidate',$1)",
      [{identity:{candidateKey:key,place:createHash('sha256').update(JSON.stringify(raw.placeId)).digest('hex')}}]);
    const competing = mode==='competing claim and changed membership';
    if (competing) {
      assert.equal((await store.claimDue({dependencyKey:'other',limit:1,candidateKeys:[key]})).length,1);
      await owner.query('UPDATE scout_candidate_work SET membership_revision=membership_revision+1 WHERE candidate_key=$1',[candidateKey(f.raw[5])]);
    }
    const untouched = async () => (await owner.query('SELECT * FROM scout_candidate_work WHERE candidate_key=ANY($1) ORDER BY candidate_key',
      [[key,candidateKey(outside),...(competing?[candidateKey(f.raw[5])]:[])]] )).rows;
    const before = await untouched();
    const history = await h.historySnapshot();
    const preview = await recovery.preview(pool,manifest);
    const late = mode==='ownership committed while waiting';
    const busy = mode==='unexpected provider contention';
    const all = mode==='all owned';
    assert.equal(preview.eligibleCandidates,all ? 0 : competing ? 18 : (busy || late) ? 20 : 19);
    if (busy || late) {
      holder = await owner.connect();
      await holder.query('BEGIN');
      if (busy) await holder.query('SELECT pg_advisory_xact_lock(261024,hashtext($1))',[key]);
      else { await protection.lock(holder); await own(holder,raw); }
    }
    const execute = () => recovery.execute({pool,manifest,confirmationHash:manifestHash});
    execution = execute();
    if (late) {
      const start = Date.now();
      let waiting = false;
      do {
        waiting = (await holder.query("SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND classid=261025 AND objid=10 AND NOT granted) AS waiting")).rows[0].waiting;
        if (!waiting) await new Promise(resolve=>setTimeout(resolve,5));
      } while (!waiting && Date.now()-start<1500);
      await holder.query('COMMIT');
      holder.release(); holder=null;
      assert.equal(waiting,true);
    }
    if (busy || all) {
      await assert.rejects(execution,{code:busy?'backlog_recovery_claim_unconfirmed':'backlog_recovery_no_eligible_candidates'});
      assert.equal((await recovery.inspect(pool,manifest)).outcome,'not_started');
      assert.equal((await owner.query('SELECT FROM scout_candidate_work WHERE attempts>0 OR claim_token IS NOT NULL')).rowCount,0);
    } else {
      const result=await execution;
      const receipt=await recovery.inspect(pool,manifest);
      const expected=competing?18:19;
      assert.equal(result.status,'completed');
      assert.equal(result.admitted,expected);
      for (const n of ['claimed','completed','queued','queuedVerifiedDownstream']) assert.equal(receipt.totals[n],expected);
      assert.equal(result.providerCalls,0);
      assert.deepEqual(receipt.skipped.map(x=>x.reason).sort(),early?[]:competing?['claimed_elsewhere','membership_revision_changed']:
        [late?'ownership':mode==='suppression'?'suppression':'prior_attempt_or_intake']);
      if (!early && !competing) assert.equal(receipt.skipped[0].candidateKey,key);
      await assert.rejects(execute(),{code:'backlog_recovery_already_consumed'});
    }
    const queued = (await owner.query('SELECT domain FROM scout_unenriched')).rows;
    assert.equal(queued.length,(busy || all)?0:competing?18:19);
    assert.ok(!queued.some(q=>q.domain===raw.website || q.domain===outside.website));
    assert.deepEqual(await untouched(),before);
    assert.deepEqual(await h.historySnapshot(),history);
    assert.equal(deny.attempts(),0);
    t.diagnostic('RECOVERY_T '+JSON.stringify({mode,approved:manifest.candidates.length,preview:preview.eligibleCandidates,
      queued:queued.length,external:deny.attempts()}));
  } finally {
    if (holder) { await holder.query('ROLLBACK');holder.release(); }
    if (execution) await Promise.allSettled([execution]);
    for (const close of cleanup.reverse()) await close();
    await h.close();
  }
});
