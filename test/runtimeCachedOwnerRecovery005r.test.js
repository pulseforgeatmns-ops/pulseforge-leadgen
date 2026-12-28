'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');

const phaseSpecs = [
  { name: 'setter_visibility',
    action: db => require('../utils/setterVisibility').ensureSetterVisibilitySchema(db,{ ownerPreparation: true }),
    table: 'prospects', columns: ['setter_visibility_reason'],
    insert: `UPDATE prospects SET setter_visibility_reason='synthetic' WHERE client_id=901`,
    data: `SELECT setter_visibility_reason AS value FROM prospects WHERE client_id=901` },
  { name: 'command_deck_priority',
    action: db => require('../services/commandDeckPriority').ensureTable(db,{ ownerPreparation: true }),
    table: 'command_deck_domain_priority', newTable: true,
    insert: `INSERT INTO command_deck_domain_priority(tenant_id,domain_id,priority_state)
      VALUES('901','synthetic','normal')`,
    data: `SELECT priority_state AS value FROM command_deck_domain_priority WHERE tenant_id='901'` },
  { name: 'mission_bound_crm',
    action: db => require('../utils/missionBoundCrmSchema').ensureMissionBoundCrmSchema(db,{ ownerPreparation: true }),
    table: 'companies', columns: ['google_place_id'], index: 'companies_client_google_place_id_idx',
    insert: `UPDATE companies SET google_place_id='synthetic-place' WHERE client_id=901`,
    data: `SELECT google_place_id AS value FROM companies WHERE client_id=901` },
  { name: 'email_event_identity',
    action: db => require('../utils/emailEventIdentitySchema').ensureSenderIdentityEventSchema(db,{ ownerPreparation: true }),
    table: 'email_events', columns: ['sender_identity_status','sender_identity_reason'],
    insert: `UPDATE email_events SET sender_identity_status='verified',sender_identity_reason='synthetic'
      WHERE client_id=901`,
    data: `SELECT sender_identity_status AS value FROM email_events WHERE client_id=901` },
];

test('005R cached owner helpers retain rollback and retry integrity', { timeout: 25000 }, async t => {
  const pg = await startDisposablePostgres('005r-cached-');
  assert.equal(pg.serverMajor,18);
  const owner = new Pool({ connectionString: pg.connectionString });
  owner.on('error',()=>{});
  t.after(async()=>{ await owner.end(); await pg.stop(); });
  const keys=['PF_SCHEMA_PREPARATION_APPROVED','PF_PREPARED_RUNTIME_SCHEMA','PF_SCHEMA_PREPARATION_EXPECTED_ROLE'];
  const prior=keys.map(key=>process.env[key]);
  process.env.PF_SCHEMA_PREPARATION_APPROVED='1';
  process.env.PF_PREPARED_RUNTIME_SCHEMA='0';
  process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE='postgres';
  t.after(()=>keys.forEach((key,i)=>{ if(prior[i]===undefined) delete process.env[key]; else process.env[key]=prior[i]; }));
  await owner.query(`CREATE TABLE prospects(id UUID PRIMARY KEY,client_id INTEGER);
    CREATE TABLE companies(id UUID PRIMARY KEY,client_id INTEGER);
    CREATE TABLE email_events(id INTEGER PRIMARY KEY,client_id INTEGER);
    INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000001',901);
    INSERT INTO companies VALUES('90100000-0000-4000-8000-000000000002',901);
    INSERT INTO email_events VALUES(1,901)`);
  const args={pool:owner,receiptRevision:'e'.repeat(40),
    ensureUsersTable:async()=>{},ensureClientArchitecture:async()=>{}};
  for(const phase of phaseSpecs) await t.test(phase.name, async()=>{
    const run=action=>prepare({...args,steps:[[phase.name,action,{transactional:true}]]});
    await assert.rejects(run(async db=>{await phase.action(db);throw new Error('synthetic_post_ddl_failure');}),
      /synthetic_post_ddl_failure/);
    if(phase.newTable) assert.equal((await owner.query('SELECT to_regclass($1) AS value',
      [`public.${phase.table}`])).rows[0].value,null);
    for(const column of phase.columns||[]) assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM information_schema.columns WHERE table_schema='public' AND table_name=$1
      AND column_name=$2`,[phase.table,column])).rows[0].n,0);
    if(phase.index) assert.equal((await owner.query('SELECT to_regclass($1) AS value',
      [`public.${phase.index}`])).rows[0].value,null);
    let receipts=(await owner.query(`SELECT receipt_id,outcome,committed_at,retry_of FROM ${TABLE}
      WHERE component=$1 ORDER BY started_at,receipt_id`,[phase.name])).rows;
    assert.equal(receipts.length,1);
    assert.equal(receipts[0].outcome,'failed');
    assert.equal(receipts[0].committed_at,null);
    await run(phase.action);
    receipts=(await owner.query(`SELECT receipt_id,outcome,committed_at,retry_of FROM ${TABLE}
      WHERE component=$1 ORDER BY started_at,receipt_id`,[phase.name])).rows;
    assert.equal(receipts.length,2);
    assert.equal(receipts[1].outcome,'committed');
    assert.equal(receipts[1].retry_of,receipts[0].receipt_id);
    assert.ok(receipts[1].committed_at);
    for(const column of phase.columns||[]) assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM information_schema.columns WHERE table_schema='public' AND table_name=$1
      AND column_name=$2`,[phase.table,column])).rows[0].n,1);
    if(phase.index) assert.equal((await owner.query('SELECT to_regclass($1) AS value',
      [`public.${phase.index}`])).rows[0].value,phase.index);
    await owner.query(phase.insert);
    await run(phase.action);
    assert.ok((await owner.query(phase.data)).rows[0].value);
    if(phase.name==='mission_bound_crm'){
      await owner.query(`INSERT INTO companies VALUES('90100000-0000-4000-8000-000000000003',901)`);
      await assert.rejects(owner.query(`UPDATE companies SET google_place_id='synthetic-place'
        WHERE id='90100000-0000-4000-8000-000000000003'`),{code:'23505'});
    }
  });
  await owner.query(`CREATE ROLE lw_005r_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT CONNECT ON DATABASE postgres TO lw_005r_runtime;
    GRANT USAGE ON SCHEMA public TO lw_005r_runtime`);
  const runtime=new Pool({connectionString:pg.connectionString.replace('postgres@','lw_005r_runtime@')});
  runtime.on('error',()=>{});
  t.after(async()=>runtime.end());
  process.env.PF_PREPARED_RUNTIME_SCHEMA='1';
  for(const phase of phaseSpecs){
    if(phase.name==='email_event_identity') {
      await require('../utils/emailEventIdentitySchema').ensureSenderIdentityEventSchema(runtime);
    } else await phase.action(runtime);
  }
  assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed`)).rows[0].allowed,false);
});
