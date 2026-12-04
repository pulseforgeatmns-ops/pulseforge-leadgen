'use strict';

// Disposable loopback PostgreSQL only. Proves the audited retirement of the tenant-10 recovery maintenance posture:
// the latch is never modified, protections survive retirement, and every unsafe precondition fails closed.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const quarantine = require('../services/anchorEmailQuarantine');
const recovery = require('../services/anchorEmailRecovery');
const integration = require('../services/anchorEmailRecoveryIntegration');
const retirement = require('../services/anchorEmailRecoveryRetirement');
const cli = require('../scripts/anchorEmailRecoveryRetire.cjs');

const proposal = fs.readFileSync(path.resolve(__dirname, '../docs/sql/anchor-email-recovery-schema-proposal.sql'), 'utf8');
const decision = Object.freeze({ tenantId: '10', itemId: 'test-old-item', envelopeId: 'test-old-envelope',
  programId: 'test-program', missionId: 'test-old-mission', canonicalId: 'test-old-canonical',
  candidateId: 'test-candidate', prospectId: 'test-crm-contact', companyId: 'test-company', expectedRevision: 'test-revision',
  attemptToken: '2026-10-12 12:34:56.123456+00', recipientEmail: 'held@held-business.test',
  companyNameKey: 'heldbusiness', companyDomain: 'held-business.test',
  expectedStatus: 'uncertain', expectedReason: 'test_missing_column', approvalRef: 'local-synthetic-quarantine-approval' });
const OPEN = { ANCHOR_EMAIL_RECOVERY_MAINTENANCE: 'false' };

test('recovery latch retirement on native PostgreSQL', { timeout: 180000 }, async t => {
  const instance = await startDisposablePostgres('anchor-retirement-');
  const pool = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 8 });
  t.after(() => closePostgresFixture(pool, instance));

  async function reset() {
    await pool.query(`DROP SCHEMA public CASCADE; CREATE SCHEMA public;
      CREATE TABLE companies(id text PRIMARY KEY,client_id integer NOT NULL,name text,domain text,website text);
      CREATE TABLE prospects(id text PRIMARY KEY,client_id integer NOT NULL,company_id text,email text,ao_outreach_review_required boolean);
      CREATE TABLE acquisition_outbound_envelopes(id text PRIMARY KEY,tenant_id text,program_id text,mission_id text,revision text,local_day date,created_at timestamptz DEFAULT now());
      CREATE TABLE acquisition_outbound_items(id text PRIMARY KEY,tenant_id text,envelope_id text,candidate_id text,prospect_id text,company_id text,email text,status text,reason text,attempted_at timestamptz,provider_message_id text);
      CREATE TABLE acquisition_mission_outbound_executions(id text PRIMARY KEY,tenant_id text,mission_id text,prospect_id text,status text,prepared_artifact_revision text,provider_message_id text,sent_at timestamptz,attempted_at timestamptz,payload jsonb);
      INSERT INTO companies VALUES('test-company',10,'Held Business LLC','held-business.test','https://www.held-business.test'),('fresh-company',10,'Fresh Business Inc','fresh-business.test','https://fresh-business.test');
      INSERT INTO prospects(id,client_id,company_id,email) VALUES('test-crm-contact',10,'test-company','held@held-business.test'),('fresh-contact',10,'fresh-company','fresh@fresh-business.test');
      INSERT INTO acquisition_outbound_envelopes VALUES('test-old-envelope','10','test-program','test-old-mission','test-revision');
      INSERT INTO acquisition_outbound_items VALUES('test-old-item','10','test-old-envelope','test-candidate','test-crm-contact','test-company','held@held-business.test','uncertain','test_missing_column','2026-10-12 12:34:56.123456+00',NULL);
      INSERT INTO acquisition_mission_outbound_executions VALUES('test-old-canonical','10','test-old-mission','test-candidate','attempted','test-revision',NULL,NULL,'2026-10-12 12:34:56.123+00','{"email":"held@held-business.test"}');`);
    const db = await pool.connect();
    try {
      await db.query("SELECT set_config('anchor_email_recovery.maintenance_armed','true',false),set_config('anchor_email_recovery.provider_gate_verified','closed',false),set_config('anchor_email_recovery.verified_source_revision',$1,false)", ['a'.repeat(40)]);
      await db.query(proposal);
    } finally { await db.query('ROLLBACK'); db.release(); }
  }
  const snapshot = async () => JSON.stringify([
    (await pool.query('SELECT * FROM anchor_email_recovery_control')).rows,
    (await pool.query('SELECT * FROM anchor_email_quarantines ORDER BY id')).rows,
    (await pool.query('SELECT * FROM anchor_email_recovery_reservations')).rows,
    (await pool.query('SELECT * FROM acquisition_outbound_items ORDER BY id')).rows]);
  const apply = (confirm, extra = {}) => retirement.applyRetirement(pool, { operatorId: '3', operatorRole: 'admin', approvalRef: 'retire-test-1', confirm, ...extra });
  const rejects = (promise, code) => assert.rejects(promise, e => (assert.equal(e.code, code), true));

  await t.test('an unquarantined historical attempt blocks retirement and the latch stays closed', async () => {
    await reset();
    assert.deepEqual(await recovery.loadRecoveryState(pool, { env: OPEN }), { mode: 'maintenance', reason: 'recovery_manifest_missing' });
    const plan = await retirement.planRetirement(pool);
    assert.deepEqual(plan.blockers, ['unresolved_attempts_not_quarantined']);
    assert.deepEqual(plan.blockingItemIds, ['test-old-item']);
    await rejects(apply(plan.planHash), 'retirement_blocked');
    assert.equal((await pool.query("SELECT to_regclass('public.anchor_email_recovery_retirements') AS t")).rows[0].t, null, 'no table created on refusal');
    assert.equal((await recovery.loadRecoveryState(pool, { env: OPEN })).mode, 'maintenance');
  });

  await t.test('control table absent is reported, never created or bypassed', async () => {
    await pool.query('DROP SCHEMA public CASCADE; CREATE SCHEMA public');
    const plan = await retirement.planRetirement(pool);
    assert.deepEqual(plan.blockers, ['recovery_control_absent']);
    await reset();
  });

  await t.test('operator, approval reference and exact plan hash are required; drift is refused', async () => {
    await quarantine.applyQuarantine(pool, decision);
    const plan = await retirement.planRetirement(pool);
    assert.deepEqual(plan.blockers, []);
    assert.equal(plan.evidence.unresolvedQuarantined, 1);
    await rejects(apply(plan.planHash, { operatorRole: 'viewer' }), 'retirement_operator_required');
    await rejects(apply(plan.planHash, { operatorId: '' }), 'retirement_operator_required');
    await rejects(apply(plan.planHash, { approvalRef: '' }), 'retirement_approval_ref_required');
    await rejects(apply('x'), 'retirement_confirm_required');
    await rejects(apply('0'.repeat(64)), 'retirement_plan_changed');
    // A new unresolved attempt after the plan changes the evidence, so the old confirm hash is refused.
    await pool.query("INSERT INTO acquisition_outbound_items VALUES('new-uncertain','10','test-old-envelope','c2','fresh-contact','fresh-company','fresh@fresh-business.test','uncertain','x','2026-12-01 12:00:00.5+00',NULL)");
    await rejects(apply(plan.planHash), 'retirement_plan_changed');
    await pool.query("DELETE FROM acquisition_outbound_items WHERE id='new-uncertain'");
  });

  await t.test('apply preserves the latch, quarantines and history, and reports retired legacy', async () => {
    const before = await snapshot();
    const plan = await retirement.planRetirement(pool);
    const result = await apply(plan.planHash);
    assert.equal(result.applied, true);
    assert.equal(await snapshot(), before, 'control, quarantine, reservations and items are byte-identical');
    const control = (await pool.query('SELECT * FROM anchor_email_recovery_control')).rows[0];
    assert.equal(control.maintenance_armed, true);
    assert.equal(control.manifest, null);
    const state = await recovery.loadRecoveryState(pool, { env: OPEN });
    assert.equal(state.mode, 'legacy');
    assert.equal(state.retired, true);
    assert.equal(state.retirement.approvalRef, 'retire-test-1');
    assert.equal(state.retirement.operatorId, '3');
    await rejects(apply(plan.planHash), 'retirement_plan_changed');
    const again = await retirement.planRetirement(pool);
    assert.deepEqual(again.blockers, ['retirement_already_recorded']);
    await rejects(apply(again.planHash), 'retirement_blocked');
  });

  await t.test('the record, latch and quarantine are permanent', async () => {
    for (const sql of ['DELETE FROM anchor_email_recovery_retirements', 'TRUNCATE anchor_email_recovery_retirements',
      "UPDATE anchor_email_recovery_retirements SET approval_ref='x'", 'DELETE FROM anchor_email_recovery_control',
      'TRUNCATE anchor_email_recovery_control', 'DELETE FROM anchor_email_quarantines', "UPDATE anchor_email_quarantines SET approval_ref='x'"]) {
      await assert.rejects(pool.query(sql), /anchor_recovery_permanent_record/, sql);
    }
    await assert.rejects(pool.query('UPDATE anchor_email_recovery_control SET maintenance_armed=false'), /check constraint|violates/i);
  });

  await t.test('the environment kill switch re-closes tenant 10 and outranks retirement', async () => {
    for (const value of ['true', '1', 'yes']) {
      const state = await recovery.loadRecoveryState(pool, { env: { ANCHOR_EMAIL_RECOVERY_MAINTENANCE: value } });
      assert.deepEqual(state, { mode: 'maintenance', reason: 'recovery_kill_switch' });
    }
    assert.equal((await recovery.loadRecoveryState(pool, { env: {} })).mode, 'legacy');
  });

  await t.test('quarantine, alias and company holds still apply after retirement; fresh identities pass', async () => {
    const held = { tenantId: '10', prospectId: 'test-crm-contact', companyId: 'test-company', email: 'held@held-business.test' };
    await assert.rejects(integration.assertNotQuarantinedWhenInstalled(pool, held), e => e.code === 'anchor_email_quarantined');
    await assert.rejects(integration.assertNotQuarantinedWhenInstalled(pool, { ...held, prospectId: 'p2', email: 'other@held-business.test' }), e => e.code === 'anchor_email_quarantined');
    await pool.query("INSERT INTO companies VALUES('alias-company',10,'Held Business Inc','held-business.test',NULL)");
    await assert.rejects(integration.assertNotQuarantinedWhenInstalled(pool, { tenantId: '10', prospectId: 'p3', companyId: 'alias-company', email: 'x@held-business.test' }), e => /anchor_email_quarantined/.test(e.code));
    assert.equal((await integration.assertNotQuarantinedWhenInstalled(pool, { tenantId: '10', prospectId: 'fresh-contact', companyId: 'fresh-company', email: 'fresh@fresh-business.test' })).mode, 'legacy');
  });

  await t.test('the historical uncertain row is isolated; a NEW unquarantined attempt blocks again', async () => {
    const program = { id: 'new-program' };
    let counts = await integration.uncertaintyState(pool, '10', { programId: program.id });
    assert.equal(counts.recovery_mode, 'retired');
    assert.equal(counts.uncertain, 1);
    assert.equal(counts.quarantined_uncertain, 1);
    assert.equal(counts.blocking_uncertain, 0);
    await pool.query("INSERT INTO acquisition_outbound_items VALUES('new-uncertain','10','test-old-envelope','c2','fresh-contact','fresh-company','fresh@fresh-business.test','uncertain','x','2026-12-01 12:00:00.5+00',NULL)");
    counts = await integration.uncertaintyState(pool, '10', { programId: program.id });
    assert.equal(counts.blocking_uncertain, 1);
    await pool.query("DELETE FROM acquisition_outbound_items WHERE id='new-uncertain'");
  });

  await t.test('other tenants are untouched and an installed manifest still outranks retirement', async () => {
    assert.equal(await integration.uncertaintyState(pool, '13', {}), null);
    await pool.query(`UPDATE anchor_email_recovery_control SET manifest='{"version":2}'::jsonb`);
    assert.deepEqual(await recovery.loadRecoveryState(pool, { env: OPEN }), { mode: 'maintenance', reason: 'recovery_preparation_only' });
    await pool.query('UPDATE anchor_email_recovery_control SET manifest=NULL');
  });

  await t.test('a tampered retirement record fails closed', async () => {
    await pool.query('ALTER TABLE anchor_email_recovery_retirements DISABLE TRIGGER anchor_retirement_permanent');
    await pool.query(`UPDATE anchor_email_recovery_retirements SET evidence=jsonb_set(evidence,'{unresolvedBlocking}','1')`);
    const state = await recovery.loadRecoveryState(pool, { env: OPEN });
    assert.deepEqual(state, { mode: 'maintenance', reason: 'recovery_retirement_invalid' });
  });

  await t.test('CLI plan is read-only and apply passes through the same guarded transaction', async () => {
    await reset();
    await quarantine.applyQuarantine(pool, decision);
    const noEnd = { query: pool.query.bind(pool), connect: pool.connect.bind(pool) };
    const plan = await cli.run(['plan'], { pool: noEnd });
    assert.deepEqual(plan.blockers, []);
    assert.equal((await pool.query("SELECT to_regclass('public.anchor_email_recovery_retirements') AS t")).rows[0].t, null, 'plan wrote nothing');
    await assert.rejects(cli.run(['apply', '--operator', '3', '--approval-ref', 'retire-cli-1', '--confirm', '1'.repeat(64)], { pool: noEnd }), e => e.code === 'retirement_plan_changed');
    const applied = await cli.run(['apply', '--operator', '3', '--approval-ref', 'retire-cli-1', '--confirm', plan.planHash], { pool: noEnd });
    assert.equal(applied.applied, true);
    assert.equal((await recovery.loadRecoveryState(pool, { env: OPEN })).retired, true);
  });
});
