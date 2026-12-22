'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const lessons = require('../utils/agentLessons');
const capacity = require('../services/emmettTenantMailboxCapacity');
const phases = [
  { name: 'agent_lessons',
    action: db => lessons.ensureAgentLessonsSchema(db,{ownerPreparation:true}),
    prepared: db => lessons.ensureAgentLessonsSchema(db),
    objects: ['agent_lessons','idx_agent_lessons_active','idx_agent_lessons_dedupe_scope'],
    absent: ['idx_agent_lessons_dedupe'], count: 'agent_lessons',
    insert: `INSERT INTO agent_lessons(agent,client_id,window_start,window_end,category,
      lesson,guardrail_text) VALUES('synthetic',901,now(),now(),'tone','Synthetic','Synthetic guard')
      RETURNING id`, sequence: true },
  { name: 'tenant_mailbox_capacity',
    action: db => capacity.ensureCapacitySchema(db,{ownerPreparation:true}),
    prepared: db => capacity.ensureCapacitySchema(db),
    objects: ['emmett_tenant_mailbox_capacity_envelopes',
      'emmett_tenant_mailbox_capacity_reservations',
      'emmett_tmb_capacity_envelopes_identity_date_idx',
      'emmett_tmb_capacity_envelopes_valid_idx',
      'emmett_tmb_capacity_reservations_schedule_idx'],
    count: 'emmett_tenant_mailbox_capacity_envelopes',
    insert: `INSERT INTO emmett_tenant_mailbox_capacity_envelopes
      (id,tenant_id,mailbox_integration_id,sending_identity_id,sender_email,
        local_date,computed_at,valid_from,valid_until,max_sends_per_day,governor_state)
      VALUES('synthetic','901','integration-synthetic','identity-synthetic',
        'synthetic@example.invalid',CURRENT_DATE,now(),now(),now()+interval '1 day',1,'active')` },
];

test('005R lesson and capacity cached helpers recover without stale readiness',
  {timeout:25000},async t=>{
    const pg=await startDisposablePostgres('005r-complex-');
    assert.equal(pg.serverMajor,18);
    const owner=new Pool({connectionString:pg.connectionString}); owner.on('error',()=>{});
    t.after(async()=>{await owner.end();await pg.stop();});
    const keys=['PF_SCHEMA_PREPARATION_APPROVED','PF_PREPARED_RUNTIME_SCHEMA','PF_SCHEMA_PREPARATION_EXPECTED_ROLE'];
    const prior=keys.map(key=>process.env[key]);
    process.env.PF_SCHEMA_PREPARATION_APPROVED='1';
    process.env.PF_PREPARED_RUNTIME_SCHEMA='0';
    process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE='postgres';
    t.after(()=>keys.forEach((key,i)=>{if(prior[i]===undefined)delete process.env[key];else process.env[key]=prior[i];}));
    const args={pool:owner,receiptRevision:'f'.repeat(40),
      ensureUsersTable:async()=>{},ensureClientArchitecture:async()=>{}};
    for(const phase of phases) await t.test(phase.name,async()=>{
      const run=action=>prepare({...args,steps:[[phase.name,action,{transactional:true}]]});
      await assert.rejects(run(async db=>{await phase.action(db);throw new Error('synthetic_post_ddl_failure');}),
        /synthetic_post_ddl_failure/);
      for(const object of phase.objects) assert.equal((await owner.query('SELECT to_regclass($1) AS value',
        [`public.${object}`])).rows[0].value,null,object);
      const failed=(await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
        WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,[phase.name])).rows[0];
      assert.equal(failed.outcome,'failed');assert.equal(failed.committed_at,null);
      await run(phase.action);
      const committed=(await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
        WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,[phase.name])).rows[0];
      assert.equal(committed.outcome,'committed');assert.ok(committed.committed_at);
      assert.equal(committed.retry_of,failed.receipt_id);
      for(const object of phase.objects) assert.equal((await owner.query('SELECT to_regclass($1) AS value',
        [`public.${object}`])).rows[0].value,object,object);
      for(const object of phase.absent||[]) assert.equal((await owner.query('SELECT to_regclass($1) AS value',
        [`public.${object}`])).rows[0].value,null,object);
      const inserted=await owner.query(phase.insert);
      if(phase.sequence)assert.equal(inserted.rows[0].id,1);
      await run(phase.action);
      assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${phase.count}`)).rows[0].n,1);
      if(phase.sequence){
        await assert.rejects(owner.query(`INSERT INTO agent_lessons(agent,client_id,window_start,
          window_end,category,lesson,guardrail_text) VALUES('synthetic',901,now(),now(),
          'tone','Duplicate','Synthetic guard')`),{code:'23505'});
        assert.equal((await owner.query(`INSERT INTO agent_lessons(agent,client_id,window_start,
          window_end,category,lesson,guardrail_text) VALUES('synthetic',901,now(),now(),
          'tone','Next','Next guard') RETURNING id`)).rows[0].id,3);
      }
    });
    await owner.query(`CREATE ROLE lw_005r_complex_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005r_complex_runtime;
      GRANT USAGE ON SCHEMA public TO lw_005r_complex_runtime`);
    const runtime=new Pool({connectionString:pg.connectionString.replace('postgres@','lw_005r_complex_runtime@')});
    runtime.on('error',()=>{});t.after(async()=>runtime.end());
    process.env.PF_PREPARED_RUNTIME_SCHEMA='1';
    for(const phase of phases)await phase.prepared(runtime);
    assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed`)).rows[0].allowed,false);
  });
