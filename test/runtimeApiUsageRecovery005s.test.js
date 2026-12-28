'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { prepare } = require('../scripts/prepareRuntimeSchema005d');
const { TABLE } = require('../scripts/lib/runtimePreparationReceipts005k');
const { ensureApiUsageSchema } = require('../utils/apiSpendControl');
const action=db=>ensureApiUsageSchema(db,{ownerPreparation:true});
const objects=['api_usage_events','api_spend_policies','api_spend_policy_changes',
  'api_usage_events_provider_time_idx','api_usage_events_tenant_time_idx'];

test('005S API usage migration recovers atomically and retains policy', {timeout:25000},async t=>{
  const pg=await startDisposablePostgres('005s-usage-');assert.equal(pg.serverMajor,18);
  const owner=new Pool({connectionString:pg.connectionString});owner.on('error',()=>{});
  t.after(async()=>{await owner.end();await pg.stop();});
  const keys=['PF_SCHEMA_PREPARATION_APPROVED','PF_PREPARED_RUNTIME_SCHEMA','PF_SCHEMA_PREPARATION_EXPECTED_ROLE'];
  const prior=keys.map(key=>process.env[key]);
  process.env.PF_SCHEMA_PREPARATION_APPROVED='1';process.env.PF_PREPARED_RUNTIME_SCHEMA='0';
  process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE='postgres';
  t.after(()=>keys.forEach((key,i)=>{if(prior[i]===undefined)delete process.env[key];else process.env[key]=prior[i];}));
  const args={pool:owner,receiptRevision:'3'.repeat(40),
    ensureUsersTable:async()=>{},ensureClientArchitecture:async()=>{}};
  const run=fn=>prepare({...args,steps:[['api_usage',fn,{transactional:true}]]});
  await assert.rejects(run(async db=>{await action(db);throw new Error('synthetic_post_ddl_failure');}),
    /synthetic_post_ddl_failure/);
  for(const object of objects)assert.equal((await owner.query('SELECT to_regclass($1) AS value',
    [`public.${object}`])).rows[0].value,null,object);
  const failed=(await owner.query(`SELECT receipt_id,outcome,committed_at FROM ${TABLE}
    WHERE component='api_usage' ORDER BY started_at DESC LIMIT 1`)).rows[0];
  assert.equal(failed.outcome,'failed');assert.equal(failed.committed_at,null);
  await run(action);
  const committed=(await owner.query(`SELECT outcome,committed_at,retry_of FROM ${TABLE}
    WHERE component='api_usage' ORDER BY started_at DESC LIMIT 1`)).rows[0];
  assert.equal(committed.outcome,'committed');assert.equal(committed.retry_of,failed.receipt_id);
  assert.ok(committed.committed_at);
  for(const object of objects)assert.equal((await owner.query('SELECT to_regclass($1) AS value',
    [`public.${object}`])).rows[0].value,object,object);
  assert.equal((await owner.query(`SELECT count(*)::int AS n FROM api_spend_policies
    WHERE provider='bouncer'`)).rows[0].n,1);
  assert.equal((await owner.query(`SELECT count(*)::int AS n FROM api_spend_policies
    WHERE provider='openai'`)).rows[0].n,0);
  await owner.query(`INSERT INTO api_spend_policies(provider,daily_request_limit,paused,updated_by)
    VALUES('anthropic',1,TRUE,'operator-synthetic');
    INSERT INTO api_usage_events(id,provider,agent_name,operation,status,pricing_basis)
    VALUES('90100000-0000-4000-8000-000000000001','hunter','synthetic',
      'synthetic','reserved','synthetic');
    INSERT INTO api_spend_policy_changes(provider,actor,after_policy)
    VALUES('anthropic','operator-synthetic','{}'::jsonb)`);
  await run(action);
  const policy=(await owner.query(`SELECT daily_request_limit,paused,updated_by
    FROM api_spend_policies WHERE provider='anthropic'`)).rows[0];
  assert.equal(policy.daily_request_limit,1);assert.equal(policy.paused,true);
  assert.equal(policy.updated_by,'operator-synthetic');
  assert.equal((await owner.query('SELECT count(*)::int AS n FROM api_usage_events')).rows[0].n,1);
  assert.equal((await owner.query('SELECT count(*)::int AS n FROM api_spend_policy_changes')).rows[0].n,1);
  assert.equal((await owner.query(`INSERT INTO api_spend_policy_changes(provider,actor,after_policy)
    VALUES('anthropic','operator-synthetic','{}'::jsonb) RETURNING id`)).rows[0].id,'2');
  await assert.rejects(owner.query(`INSERT INTO api_usage_events
    (id,provider,agent_name,operation,status,pricing_basis)
    VALUES('90100000-0000-4000-8000-000000000002','invalid','synthetic',
      'synthetic','reserved','synthetic')`),{code:'23514'});
  await owner.query(`CREATE ROLE lw_005s_usage_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT CONNECT ON DATABASE postgres TO lw_005s_usage_runtime;
    GRANT USAGE ON SCHEMA public TO lw_005s_usage_runtime;
    GRANT SELECT ON api_usage_events,api_spend_policies TO lw_005s_usage_runtime`);
  const runtime=new Pool({connectionString:pg.connectionString.replace('postgres@','lw_005s_usage_runtime@')});
  runtime.on('error',()=>{});t.after(async()=>runtime.end());
  process.env.PF_PREPARED_RUNTIME_SCHEMA='1';
  await ensureApiUsageSchema(runtime);
  assert.equal((await runtime.query(`SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed`)).rows[0].allowed,false);
});
