'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { applyCanonicalAoFixture } = require('./helpers/canonicalAoPostgres');
const { PostgresStateStore } = require('../packages/max/stateIngestion');
const { PostgresDecisionStore, evaluateOperationalDecision } =
  require('../packages/max/decisionExecution');

test('005U bounded Max decision DML denies missing INSERT and retries without runtime DDL',
  { timeout: 30000 }, async t => {
    const pg = await startDisposablePostgres('005u-max-grant-');
    assert.equal(pg.serverMajor, 18);
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    await applyCanonicalAoFixture(owner);
    const prospectId = randomUUID();
    await owner.query(`INSERT INTO prospects(id,client_id,status)
      VALUES($1,1,'cold')`, [prospectId]);
    await owner.query(`CREATE ROLE lw_005u_max LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
      REVOKE CREATE ON SCHEMA public FROM PUBLIC;
      GRANT CONNECT ON DATABASE postgres TO lw_005u_max;
      GRANT USAGE ON SCHEMA public TO lw_005u_max;
      GRANT SELECT ON prospects,companies,max_operational_decisions TO lw_005u_max;
      GRANT UPDATE(execution_status,verification_status,resolved_at,
        superseded_by,telemetry) ON max_operational_decisions TO lw_005u_max`);
    const runtime = new Pool({ connectionString: pg.connectionString.replace(
      'postgres@', 'lw_005u_max@') });
    runtime.on('error', () => {});
    t.after(async () => runtime.end());
    const stateStore = new PostgresStateStore(runtime, { clientId: 1 });
    const decisionStore = new PostgresDecisionStore(runtime, { clientId: 1 });
    const evaluate = () => evaluateOperationalDecision({
      clientId: 1, trigger: { type: 'NEW_EVIDENCE', payload: { prospect_id: prospectId } },
      stateStore, decisionStore, now: new Date('2026-10-05T08:05:00Z'),
    });
    await assert.rejects(evaluate(), { code: '42501' });
    assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM max_operational_decisions`)).rows[0].n, 0);
    await owner.query(`GRANT INSERT(id,client_id,trigger_type,trigger_payload,
      triggering_evidence,canonical_state_snapshot,subject_type,subject_id,
      decision_type,candidate_actions,selected_action,not_selected,rationale,
      supporting_evidence,assumptions,confidence,priority,owner,
      authority_class,execution_status,verification_status,idempotency_key,
      reevaluate_after,receipt_summary,superseded_by,telemetry,created_at,resolved_at)
      ON max_operational_decisions TO lw_005u_max`);
    const result = await evaluate();
    assert.equal(result.decision.client_id, 1);
    assert.equal(result.decision.subject_id, prospectId);
    assert.notEqual(result.decision.execution_status, 'EXECUTED');
    assert.equal((await owner.query(`SELECT count(*)::int AS n
      FROM max_operational_decisions WHERE client_id=1 AND subject_id=$1`,
    [prospectId])).rows[0].n, 1);
    assert.equal((await runtime.query(`SELECT has_schema_privilege(
      current_user,'public','CREATE') AS allowed`)).rows[0].allowed, false);
    assert.equal((await owner.query(`SELECT count(*)::int AS n FROM max_operational_action_intents`))
      .rows[0].n, 0);
  });
