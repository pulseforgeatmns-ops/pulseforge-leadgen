'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {Pool}=require('pg');
const {startDisposablePostgres}=require('./helpers/disposablePostgres');
const {prepare}=require('../scripts/prepareRuntimeSchema005d');
const {TABLE}=require('../scripts/lib/runtimePreparationReceipts005k');
const phases=[
 {name:'emmett_autosend',
  action:db=>require('../utils/emmettAutosend').ensureEmmettAutosendSchema(db.query.bind(db)),
  objects:['emmett_warmup_config','emmett_schema_migrations'],
  columns:[['clients','warmup_start_date'],['clients','autosend_enabled'],
    ['prospects','next_touch_at'],['prospects','email_sequence_completed_at']],
  count:'emmett_warmup_config', expected:5,
  insert:async db=>db.query(`UPDATE emmett_warmup_config SET daily_cap=3 WHERE business_day_start=1`)},
 {name:'scout_memory',
  action:db=>require('../packages/scout/memory/MemoryStore').createPostgresIntelligenceStore(db).ensureSchema(),
  objects:['scout_intelligence_memory','scout_intelligence_memory_edges',
    'scout_intelligence_memory_tenant_type_idx','scout_intelligence_memory_tenant_market_idx'],
  count:'scout_intelligence_memory',expected:1,
  insert:async db=>db.query(`INSERT INTO scout_intelligence_memory
    (id,tenant_id,memory_type,entity_key) VALUES('synthetic','901','fact','synthetic')`)},
 {name:'acquisition_intelligence',
  action:db=>require('../packages/max/scoutAcquisition/AcquisitionState').createPostgresAcquisitionState(db).ensureSchema(),
  objects:['acquisition_intelligence_state'],count:'acquisition_intelligence_state',expected:1,
  insert:async db=>db.query(`INSERT INTO acquisition_intelligence_state(tenant_id,summary)
    VALUES('901','Synthetic summary')`)},
];

test('005S Emmett and intelligence stores recover with populated state', {timeout:30000},async t=>{
  const pg=await startDisposablePostgres('005s-stores-');assert.equal(pg.serverMajor,18);
  const owner=new Pool({connectionString:pg.connectionString});owner.on('error',()=>{});
  t.after(async()=>{await owner.end();await pg.stop();});
  const keys=['PF_SCHEMA_PREPARATION_APPROVED','PF_PREPARED_RUNTIME_SCHEMA','PF_SCHEMA_PREPARATION_EXPECTED_ROLE'];
  const prior=keys.map(key=>process.env[key]);
  process.env.PF_SCHEMA_PREPARATION_APPROVED='1';process.env.PF_PREPARED_RUNTIME_SCHEMA='0';
  process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE='postgres';
  t.after(()=>keys.forEach((key,i)=>{if(prior[i]===undefined)delete process.env[key];else process.env[key]=prior[i];}));
  await owner.query(`CREATE TABLE clients(id INTEGER PRIMARY KEY);
    CREATE TABLE prospects(id UUID PRIMARY KEY,client_id INTEGER);
    INSERT INTO clients VALUES(901);
    INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000001',901)`);
  const args={pool:owner,receiptRevision:'4'.repeat(40),
    ensureUsersTable:async()=>{},ensureClientArchitecture:async()=>{}};
  for(const phase of phases)await t.test(phase.name,async()=>{
    const run=action=>prepare({...args,steps:[[phase.name,action,{transactional:true}]]});
    await assert.rejects(run(async db=>{await phase.action(db);throw new Error('synthetic_post_ddl_failure');}),
      /synthetic_post_ddl_failure/);
    for(const object of phase.objects)assert.equal((await owner.query('SELECT to_regclass($1) AS value',
      [`public.${object}`])).rows[0].value,null,object);
    for(const [table,column] of phase.columns||[])assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM information_schema.columns WHERE table_schema='public' AND table_name=$1 AND column_name=$2`,
      [table,column])).rows[0].n,0,column);
    const failed=(await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
      WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,[phase.name])).rows[0];
    assert.equal(failed.outcome,'failed');assert.equal(failed.committed_at,null);
    await run(phase.action);
    const committed=(await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
      WHERE component=$1 ORDER BY started_at DESC LIMIT 1`,[phase.name])).rows[0];
    assert.equal(committed.outcome,'committed');assert.ok(committed.committed_at);
    assert.equal(committed.retry_of,failed.receipt_id);
    for(const object of phase.objects)assert.equal((await owner.query('SELECT to_regclass($1) AS value',
      [`public.${object}`])).rows[0].value,object,object);
    await phase.insert(owner);
    await run(phase.action);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM ${phase.count}`)).rows[0].n,phase.expected);
    if(phase.name==='emmett_autosend'){
      assert.equal((await owner.query(`SELECT daily_cap FROM emmett_warmup_config
        WHERE business_day_start=1`)).rows[0].daily_cap,3);
      assert.equal((await owner.query(`SELECT count(*)::int AS n FROM emmett_schema_migrations`)).rows[0].n,1);
      assert.equal((await owner.query(`SELECT autosend_enabled FROM clients WHERE id=901`)).rows[0].autosend_enabled,false);
    }
    if(phase.name==='scout_memory'){
      assert.equal((await owner.query(`SELECT entity_key FROM scout_intelligence_memory
        WHERE id='synthetic'`)).rows[0].entity_key,'synthetic');
      await assert.rejects(owner.query(`INSERT INTO scout_intelligence_memory
        (id,tenant_id,memory_type,entity_key) VALUES('duplicate','901','fact','synthetic')`),{code:'23505'});
    }
    if(phase.name==='acquisition_intelligence')assert.equal((await owner.query(`SELECT summary
      FROM acquisition_intelligence_state WHERE tenant_id='901'`)).rows[0].summary,'Synthetic summary');
  });
  await owner.query(`CREATE ROLE lw_005s_store_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT CONNECT ON DATABASE postgres TO lw_005s_store_runtime;
    GRANT USAGE ON SCHEMA public TO lw_005s_store_runtime;
    GRANT SELECT(business_day_start) ON emmett_warmup_config TO lw_005s_store_runtime;
    GRANT SELECT(name) ON emmett_schema_migrations TO lw_005s_store_runtime`);
  const runtime=new Pool({connectionString:pg.connectionString.replace('postgres@','lw_005s_store_runtime@')});
  runtime.on('error',()=>{});t.after(async()=>runtime.end());
  process.env.PF_PREPARED_RUNTIME_SCHEMA='1';
  for(const phase of phases)await phase.action(runtime);
  assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed`)).rows[0].allowed,false);
});
