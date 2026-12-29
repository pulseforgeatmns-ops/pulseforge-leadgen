'use strict';

// Additional checks in a disposable copy of the release's complete
// runtime-role rehearsal, after the four protected migrations.
const assert = require('node:assert/strict');
const {provision,installEmmettMarker} = require('../../scripts/database/runtime-role.cjs');
const {verifyRuntime,ROLE} = require('../../scripts/database/runtime-policy.cjs');
const ready = require('../../utils/preparedRuntimeSchema');
const guard = require('./denyExternalProviders.cjs');

async function prepare(owner, migration) {
  // The runtime fixture already installs the lifecycle and event tables.
  const end = migration.indexOf('CREATE TABLE IF NOT EXISTS acquisition_outbound_envelopes');
  assert.ok(end > 0 && migration.slice(0,end).includes('acquisition_outbound_one_program'));
  await owner.query(migration.slice(0,end)+'COMMIT;');
}

async function verify(t,owner,runtime,config) {
  const prepared = {...config,PF_PREPARED_RUNTIME_SCHEMA:'1'};
  assert.equal(new URL(config.DATABASE_URL).hostname,'127.0.0.1');
  const name = 'runtime_fixture';
  const db = await owner.connect();
  let plan;
  try {
    await assert.rejects(verifyRuntime(runtime,prepared), /Missing required Emmett marker operation/);
    await installEmmettMarker(db,name);
    plan = await provision(db,name);
    for (const key of ['missingRequired','blockers','operationsToInstall','changes'])
      assert.deepEqual(plan[key],[],key);
  } finally { db.release(); }
  const auth = await verifyRuntime(runtime,prepared);
  assert.equal(auth.login,ROLE);
  assert.equal(auth.database,name);
  assert.equal(auth.read_only,'on');
  const {rows:[role]} = await runtime.query(`SELECT current_user AS login,
    current_setting('server_version') AS version,
    has_schema_privilege(current_user,'public','CREATE') AS ddl,
    has_table_privilege(current_user,'acquisition_outbound_events','UPDATE,DELETE') AS alter_events,
    (SELECT bool_and(has_table_privilege(current_user,'acquisition_outbound_programs',p))
       FROM unnest(ARRAY['SELECT','INSERT','UPDATE']) p) AS programs,
    public.pf_runtime_emmett_autosend_marker_present() AS marker`);
  assert.deepEqual(role,{login:ROLE,version:'18.7',ddl:false,alter_events:false,programs:true,marker:true});
  for (const sql of ['SELECT * FROM emmett_schema_migrations','DELETE FROM emmett_schema_migrations WHERE false',
    'UPDATE anchor_email_quarantines SET id=id WHERE false'])
    await assert.rejects(runtime.query(sql),{code:'42501'});
  const indexes=['idx_scout_unenriched_client','idx_scout_unenriched_domain'];
  for(const index of indexes) await ready.requireIndex(runtime,'scout_unenriched',index);
  const columns=['business_name_short','business_name_short_confidence','business_name_short_flags'];
  await ready.requireColumns(runtime,'companies',columns);
  await ready.requireColumns(runtime,'scout_unenriched',['id','client_id','company','website_url','domain',
    'vertical','location','source','enrichment_attempts','last_attempt_at','notes']);
  const unique='acquisition_outbound_one_program';
  await ready.requireUniqueIndexColumns(runtime,'acquisition_outbound_programs',unique,['tenant_id']);
  const {rows:[idx]}=await runtime.query(`SELECT pg_get_expr(indpred,indrelid) AS predicate FROM pg_index
    WHERE indexrelid='public.acquisition_outbound_one_program'::regclass`);
  assert.match(idx.predicate,/mode <> 'revoked'/);
  // Transactional, synthetic negative test only. No program is activated.
  const cx=await owner.connect();
  try {
    await cx.query('BEGIN');
    await cx.query(`INSERT INTO acquisition_missions(id,tenant_id,stage,status,objective)
      VALUES('scope-check','10','ready','paused','disposable constraint')`);
    const insert = (id,mode)=>cx.query(`INSERT INTO acquisition_outbound_programs
      (id,tenant_id,source_mission_id,policy,policy_hash,scope_hash,authorized_by,mode)
      VALUES($1,'10','scope-check','{}','test','test','fixture',$2)`,[id,mode]);
    await insert('past','revoked');
    await insert('first','paused');
    await assert.rejects(insert('second','paused'),{code:'23505',constraint:unique});
  } finally { await cx.query('ROLLBACK');cx.release(); }
  const hash = 'a'.repeat(64);
  const lock = await runtime.connect();
  try {
    await owner.query("INSERT INTO anchor_email_quarantines(id,tenant_id,decision_hash) VALUES($1,'10',$2)",['quarantine_'+hash,hash]);
    await lock.query('BEGIN');
    const {rows:[held]}=await lock.query('SELECT public.pf_runtime_lock_quarantine($1) AS held',[hash]);
    assert.equal(held.held,true);
    await assert.rejects(owner.query('SELECT id FROM anchor_email_quarantines WHERE decision_hash=$1 FOR UPDATE NOWAIT',[hash]),{code:'55P03'});
  } finally {
    await lock.query('ROLLBACK');
    lock.release();
    await owner.query('DELETE FROM anchor_email_quarantines WHERE decision_hash=$1',[hash]);
  }
  assert.equal(guard.attempts(),0);
  t.diagnostic('PREPARED_S '+JSON.stringify({role,indexes,columns,predicate:idx.predicate,
    duplicate:'23505',quarantineLock:'55P03',directMarker:'42501',prepared:prepared.PF_PREPARED_RUNTIME_SCHEMA,
    plan:{missing:plan.missingRequired,changes:plan.changes,blockers:plan.blockers,operations:plan.operationsToInstall},external:guard.attempts()}));
}
module.exports={prepare,verify};
