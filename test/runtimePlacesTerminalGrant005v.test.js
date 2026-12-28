'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const spend = require('../utils/apiSpendControl');
const places = require('../utils/placesCostAttribution');
const { legacyTextSearch } = require('../utils/placesApi');

test('005V bounded Places stub reaches restricted ledger and attribution SQL',
  { timeout: 30000 }, async t => {
    const pg = await startDisposablePostgres('005v-places-');
    assert.equal(pg.serverMajor, 18);
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    const previous = process.env.PF_PREPARED_RUNTIME_SCHEMA;
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '0';
    t.after(() => {
      if (previous === undefined) delete process.env.PF_PREPARED_RUNTIME_SCHEMA;
      else process.env.PF_PREPARED_RUNTIME_SCHEMA = previous;
    });
    await spend.ensureApiUsageSchema(owner);
    await places.ensurePlacesAttributionSchema(owner, { ownerPreparation: true });
    await spend.updateApiPolicy('google_places', {
      daily_request_limit: 5, monthly_request_limit: 50,
      daily_usd_limit: 10, monthly_usd_limit: 100,
    }, { db: owner });
    await owner.query(`CREATE ROLE lw_005v_places LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005v_places;
      GRANT USAGE ON SCHEMA public TO lw_005v_places;
      GRANT SELECT ON api_spend_policies,api_usage_events,places_api_requests TO lw_005v_places`);
    const runtime = new Pool({ connectionString: pg.connectionString.replace(
      'postgres@', 'lw_005v_places@') });
    runtime.on('error', () => {});
    t.after(async () => runtime.end());
    process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    const calls = [];
    const fetchImpl = async url => {
      calls.push('stub');
      const failed = url.includes('failure');
      return { status: failed ? 503 : 200, ok: !failed,
        json: async () => ({ status: failed ? 'UNKNOWN_ERROR' : 'OK', results: [] }) };
    };
    const deps = { db: runtime, existingSchemaOnly: true, strictAttribution: true,
      reserveApiCall: (metadata, options) => spend.reserveApiCall(metadata,
        { ...options, existingSchemaOnly: true }),
      settleApiCall: spend.settleApiCall };
    const call = query => places.withPlacesContext({ tenantId: 901,
      caller: 'Synthetic', feature: 'Discovery' }, () => legacyTextSearch({
      query, apiKey: 'synthetic', useCache: false, fetchImpl,
    }, deps));
    await assert.rejects(call('synthetic denied'), { code: '42501' });
    assert.equal(calls.length, 0, 'required SQL grant is checked before provider stub');
    await owner.query(`GRANT INSERT(id,provider,agent_name,tenant_id,mission_id,operation,
        requested_model,model,status,reserved_usd,pricing_basis,usage)
        ON api_usage_events TO lw_005v_places;
      GRANT UPDATE(status,estimated_usd,usage,http_status,model,finished_at)
        ON api_usage_events TO lw_005v_places`);
    // Attribution is a terminal write, after the transport. Test an explicit
    // grant, then a denial after the stub to preserve the current fail-closed contract.
    const attributionGrant = `GRANT INSERT(caller,feature,mission_id,mission_stage,tenant_id,
      execution_id,operator_id,trigger_mode,endpoint,is_autocomplete,
      is_nearby_search,is_find_place,cost_class,http_status,google_status,
      latency_ms,hypothesis_id,hypothesis_label,evidence_requirement,
      investigation_task,provider_id,cache_hit,cache_miss,cache_age,
      cache_key,cache_strategy,original_query,normalized_query,
      businesses_returned,businesses_accepted,candidates_created,qualified_candidates)
      ON places_api_requests TO lw_005v_places`;
    await owner.query(attributionGrant);
    await owner.query(`GRANT USAGE ON SEQUENCE places_api_requests_id_seq TO lw_005v_places`);
    const result = await call('synthetic success');
    assert.equal(result.ok, true);
    assert.equal(calls.length, 1);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM places_api_requests`))
      .rows[0].n, 1);
    assert.equal((await owner.query(`SELECT status FROM api_usage_events ORDER BY created_at DESC LIMIT 1`))
      .rows[0].status, 'ok');
    const failed = await call('synthetic provider failure');
    assert.equal(failed.ok, false);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM places_api_requests`))
      .rows[0].n, 2);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM api_usage_events WHERE status <> 'reserved'`))
      .rows[0].n, 2);
    assert.equal((await owner.query(`SELECT status FROM api_usage_events
      WHERE operation = 'text_search' AND http_status = 503 LIMIT 1`))
      .rows[0].status, 'error');
    await owner.query(`REVOKE INSERT ON places_api_requests FROM lw_005v_places`);
    await assert.rejects(call('synthetic terminal denial'),
      /places_attribution_unconfirmed/);
    assert.equal(calls.length, 3);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM places_api_requests`))
      .rows[0].n, 2);
    await owner.query(attributionGrant);
    const retry = await call('synthetic terminal denial');
    assert.equal(retry.ok, true);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM places_api_requests`))
      .rows[0].n, 3);
    assert.equal((await runtime.query(`SELECT has_schema_privilege(
      current_user,'public','CREATE') AS allowed`)).rows[0].allowed, false);
  });
