'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const { ensureWebsiteOpportunitySchema } = require('../services/websiteOpportunityPersistence');
const { ensureStudioSubstralScoutSchema } = require('../utils/studioSubstralScoutSchema');
const action = db => ensureStudioSubstralScoutSchema(db,{ownerPreparation:true});
const columns=['studio_fit_score','studio_category','website_pain_summary',
  'business_strength_signals','proof_gap_summary','recommended_outreach_angle',
  'studio_outreach_status','studio_reject_reason','studio_confidence','studio_scout_intelligence'];

test('005R Studio Substral owner retry preserves a populated prospect', {timeout:25000},async t=>{
  const pg=await startDisposablePostgres('005r-studio-');
  assert.equal(pg.serverMajor,18);
  const owner=new Pool({connectionString:pg.connectionString});owner.on('error',()=>{});
  t.after(async()=>{await owner.end();await pg.stop();});
  const keys=['PF_SCHEMA_PREPARATION_APPROVED','PF_PREPARED_RUNTIME_SCHEMA','PF_SCHEMA_PREPARATION_EXPECTED_ROLE'];
  const prior=keys.map(key=>process.env[key]);
  process.env.PF_SCHEMA_PREPARATION_APPROVED='1';process.env.PF_PREPARED_RUNTIME_SCHEMA='0';
  process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE='postgres';
  t.after(()=>keys.forEach((key,i)=>{if(prior[i]===undefined)delete process.env[key];else process.env[key]=prior[i];}));
  await owner.query(`CREATE TABLE clients(id INTEGER PRIMARY KEY);
    CREATE TABLE companies(id UUID PRIMARY KEY,client_id INTEGER);
    CREATE TABLE prospects(id UUID PRIMARY KEY,client_id INTEGER);
    INSERT INTO clients VALUES(901);
    INSERT INTO companies VALUES('90100000-0000-4000-8000-000000000001',901);
    INSERT INTO prospects VALUES('90100000-0000-4000-8000-000000000002',901)`);
  await ensureWebsiteOpportunitySchema(owner);
  const args={pool:owner,receiptRevision:'1'.repeat(40),
    ensureUsersTable:async()=>{},ensureClientArchitecture:async()=>{}};
  const run=fn=>prepare({...args,steps:[['studio_substral',fn,{transactional:true}]]});
  await assert.rejects(run(async db=>{await action(db);throw new Error('synthetic_post_ddl_failure');}),
    /synthetic_post_ddl_failure/);
  for(const column of columns) assert.equal((await owner.query(`SELECT count(*)::int AS n
    FROM information_schema.columns WHERE table_schema='public' AND table_name='prospects'
    AND column_name=$1`,[column])).rows[0].n,0);
  assert.equal((await owner.query(`SELECT to_regclass('public.prospects_studio_substral_fit_idx') AS value`)).rows[0].value,null);
  const failed=(await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
    WHERE component='studio_substral' ORDER BY started_at DESC LIMIT 1`)).rows[0];
  assert.equal(failed.outcome,'failed');assert.equal(failed.committed_at,null);
  await run(action);
  const committed=(await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
    WHERE component='studio_substral' ORDER BY started_at DESC LIMIT 1`)).rows[0];
  assert.equal(committed.outcome,'committed');assert.equal(committed.retry_of,failed.receipt_id);
  assert.ok(committed.committed_at);
  for(const column of columns) assert.equal((await owner.query(`SELECT count(*)::int AS n
    FROM information_schema.columns WHERE table_schema='public' AND table_name='prospects'
    AND column_name=$1`,[column])).rows[0].n,1);
  assert.equal((await owner.query(`SELECT to_regclass('public.prospects_studio_substral_fit_idx') AS value`)).rows[0].value,'prospects_studio_substral_fit_idx');
  await owner.query(`UPDATE prospects SET studio_fit_score=80,studio_category='synthetic' WHERE client_id=901`);
  await run(action);
  const row=(await owner.query(`SELECT studio_fit_score,studio_category FROM prospects WHERE client_id=901`)).rows[0];
  assert.equal(row.studio_fit_score,80);assert.equal(row.studio_category,'synthetic');
  assert.equal((await owner.query('SELECT count(*)::int AS n FROM prospects')).rows[0].n,1);
  await owner.query(`CREATE ROLE lw_005r_studio_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT CONNECT ON DATABASE postgres TO lw_005r_studio_runtime;
    GRANT USAGE ON SCHEMA public TO lw_005r_studio_runtime`);
  const runtime=new Pool({connectionString:pg.connectionString.replace('postgres@','lw_005r_studio_runtime@')});
  runtime.on('error',()=>{});t.after(async()=>runtime.end());
  process.env.PF_PREPARED_RUNTIME_SCHEMA='1';
  await ensureStudioSubstralScoutSchema(runtime);
  assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed`)).rows[0].allowed,false);
});
