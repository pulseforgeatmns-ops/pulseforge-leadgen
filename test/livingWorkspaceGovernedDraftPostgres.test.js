'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const contract = require('../packages/living-workspace/GovernedDraftContract');
const { createGovernedDraftService } = require('../services/livingWorkspaceGovernedDraftService');
const { findValidExecutionApproval } = require('../packages/acquisition-mission/ExecutionApproval');
const { buildExecutionBundle } = require('../packages/acquisition-mission/OutboundExecution');

const root = path.join(__dirname, '..');
const GOOD = '20000000-0000-4000-8000-000000000001';
const OTHER = '20000000-0000-4000-8000-000000000002';
const BAD_TENANT = '20000000-0000-4000-8000-000000000003';
const content = { subject: 'A practical introduction', greeting: 'Hello Mara,',
  bodyBlocks: [{ id: 'first', text: 'An operator wrote this.' },
    { id: 'second', text: 'Please keep the block order.' }],
  signature: { closing: 'Best,', senderName: 'Alex' } };
const manager = { source: 'server_session', authenticated: true, activeTenantId: '10',
  user: { id: 2, client_id: 10, role: 'manager', active: true } };
const reviewer = { ...manager, humanControl: true };
let counter = 0;
const key = () => `lw-test-${++counter}`;

async function seed(db) {
  await db.query(`
    CREATE TABLE clients(id INTEGER PRIMARY KEY, active BOOLEAN NOT NULL, operator_switchable BOOLEAN NOT NULL);
    CREATE TABLE users(id INTEGER PRIMARY KEY, client_id INTEGER, role TEXT, active BOOLEAN);
    CREATE TABLE companies(id UUID PRIMARY KEY, client_id INTEGER NOT NULL, domain TEXT, website TEXT);
    CREATE TABLE prospects(
      id UUID PRIMARY KEY, client_id INTEGER NOT NULL, company_id UUID,
      email TEXT, email_verified BOOLEAN, email_status TEXT, do_not_contact BOOLEAN,
      is_synthetic BOOLEAN, enrichment_provenance JSONB, acquisition_metadata JSONB,
      ao_outreach_review_required BOOLEAN DEFAULT false
    );
    CREATE TABLE acquisition_missions(id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL);
  `);
  await db.query(`INSERT INTO clients VALUES (10,true,true),(11,true,true);
    INSERT INTO users VALUES (1,NULL,'admin',true),(2,10,'manager',true),
      (3,10,'viewer',true),(4,10,'client',true),(5,11,'manager',true);
    INSERT INTO acquisition_missions VALUES ('m10','10'),('m11','11');`);
  await db.query(`INSERT INTO companies VALUES
    ('10000000-0000-4000-8000-000000000001',10,'northgatebakery.com','https://northgatebakery.com'),
    ('10000000-0000-4000-8000-000000000002',11,'foreignbakery.com','https://foreignbakery.com')`);
  const meta = JSON.stringify({ contactResolution: { finalState: 'VERIFIED_FOUNDER_EMAIL', bestEmail: 'mara@northgatebakery.com' } });
  const provenance = JSON.stringify({ email: { source: 'existing_crm' } });
  await db.query(`INSERT INTO prospects(id,client_id,company_id,email,email_verified,
      email_status,do_not_contact,is_synthetic,enrichment_provenance,acquisition_metadata)
    VALUES ($1,10,'10000000-0000-4000-8000-000000000001','mara@northgatebakery.com',true,
      'verified',false,false,$4::jsonb,$5::jsonb),
      ($2,10,'10000000-0000-4000-8000-000000000001','unknown@northgatebakery.com',false,
      'unknown',false,false,$4::jsonb,'{}'::jsonb),
      ($3,11,'10000000-0000-4000-8000-000000000002','other@foreignbakery.com',true,
      'verified',false,false,$4::jsonb,'{}'::jsonb)`, [GOOD, OTHER, BAD_TENANT, provenance, meta]);
}

async function create(service, context = manager, missionRef = null, idempotencyKey = key()) {
  return service.createDraft({ context, missionRef, idempotencyKey });
}
async function append(service, artifact, { context = manager, expectedRevisionId = null,
  recipientRef = GOOD, body = content, idempotencyKey = key() } = {}) {
  return service.appendRevision({ context, artifactId: artifact.id,
    expectedRevisionId, recipientRef, content: body, idempotencyKey });
}
async function review(service, artifact, revision, evidenceVersion, evidenceDigest,
  extras = {}) {
  return service.submitContentReview({ context: reviewer, artifactId: artifact.id,
    expectedRevisionId: revision.id, expectedContentDigest: revision.contentDigest,
    expectedRecipientRef: GOOD, expectedEvidenceVersion: evidenceVersion,
    expectedEvidenceDigest: evidenceDigest, decision: 'approved',
    action: 'approve_content_review', idempotencyKey: key(), ...extras });
}
function digest(evidence) {
  const { createHash } = require('node:crypto');
  return createHash('sha256').update(contract.canonicalJson({
    domain: 'living_workspace_recipient_evidence.v1', evidence }), 'utf8').digest('hex');
}

test('004C governed drafts use only disposable PostgreSQL', async t => {
  const pg = await startDisposablePostgres('lw-004c-');
  const db = new Pool({ connectionString: pg.connectionString, max: 8 });
  t.after(async () => { await db.end(); await pg.stop(); });
  await seed(db);
  await db.query(fs.readFileSync(path.join(root,
    'migrations/2026-12-14-living-workspace-governed-drafts.sql'), 'utf8'));
  const service = createGovernedDraftService({ pool: db });

  await t.test('pre-mission and recipient-unknown drafts are durable and blocked', async () => {
    const made = await create(service);
    assert.equal(made.ok, true, JSON.stringify(made));
    assert.equal(made.artifact.missionRef, null);
    const saved = await append(service, made.artifact, { recipientRef: null });
    assert.equal(saved.ok, true, JSON.stringify(saved));
    assert.equal(saved.revision.recipientEvidence.verification, 'missing');
    assert.equal((await service.getDraft({ context: manager, artifactId: made.artifact.id })).revision.id,
      saved.revision.id);
    assert.equal((await service.getReadiness({ context: manager, artifactId: made.artifact.id })).readiness.state,
      'missing_information');
    assert.equal((await service.listDrafts({ context: manager })).artifacts.some(a => a.id === made.artifact.id), true);
    assert.equal((await service.listRevisions({ context: manager, artifactId: made.artifact.id })).revisions.length, 1);
  });

  await t.test('tenant, role, actor, mission and CRM references fail closed', async () => {
    const made = await create(service);
    assert.equal((await service.getDraft({ context: { ...manager, activeTenantId: '11' },
      artifactId: made.artifact.id })).ok, false);
    assert.equal((await service.getDraft({ context: { ...manager, user: { ...manager.user, role: 'client' } },
      artifactId: made.artifact.id })).code, 'forbidden');
    assert.equal((await create(service, { ...manager, user: { ...manager.user, role: 'viewer' } })).code, 'forbidden');
    assert.equal((await create(service, { ...manager, source: 'client_body' })).code, 'unauthenticated');
    assert.equal((await create(service, { ...manager, impersonation: { active: true } })).code, 'forbidden');
    await db.query("UPDATE users SET role='viewer' WHERE id=2");
    assert.equal((await create(service)).code, 'forbidden');
    await db.query("UPDATE users SET role='manager' WHERE id=2");
    assert.equal((await create(service, manager, '11:executable_mission:m11')).ok, false);
    assert.equal((await create(service, manager, '10:executable_mission:m11')).code, 'unavailable_reference');
    assert.equal((await append(service, made.artifact, { recipientRef: BAD_TENANT })).code,
      'recipient_unavailable');
    assert.equal((await service.listDrafts({ context: { ...manager, activeTenantId: '11',
      user: { id: 5, client_id: 11, role: 'manager', active: true } } })).artifacts.length, 0);
  });

  await t.test('revision CAS, ordering, digest and idempotent retry', async () => {
    const creationKey = key();
    const made = await create(service, manager, null, creationKey);
    const replay = await create(service, manager, null, creationKey);
    assert.equal(replay.replayed, true);
    assert.equal(replay.artifact.id, made.artifact.id);
    assert.equal((await create(service, manager, '10:executable_mission:m10', creationKey)).code,
      'idempotency_conflict');
    const mutationKey = key();
    const first = await append(service, made.artifact, { idempotencyKey: mutationKey });
    assert.equal(first.ok, true, JSON.stringify(first));
    assert.equal(first.revision.number, 1);
    assert.equal(first.revision.contentDigest, contract.contentDigest(content));
    assert.deepEqual(first.revision.content.bodyBlocks, content.bodyBlocks);
    const repeat = await append(service, made.artifact, { idempotencyKey: mutationKey });
    assert.equal(repeat.replayed, true);
    assert.equal(repeat.revision.id, first.revision.id);
    const changed = structuredClone(content); changed.bodyBlocks[0].text = 'Edited by operator.';
    assert.equal((await append(service, made.artifact, { idempotencyKey: mutationKey, body: changed })).code,
      'idempotency_conflict');
    const [a, b] = await Promise.all([
      append(service, first.artifact, { expectedRevisionId: first.revision.id, body: changed }),
      append(service, first.artifact, { expectedRevisionId: first.revision.id, body: changed }),
    ]);
    assert.deepEqual([a.ok, b.ok].sort(), [false, true]);
    assert.equal((a.ok ? b : a).code, 'stale_revision');
    const latest = await service.getDraft({ context: manager, artifactId: made.artifact.id });
    assert.equal(latest.revision.number, 2);
    assert.equal(latest.revision.previousRevisionId, first.revision.id);
    const preserved = await service.appendRevision({ context: manager,
      artifactId: made.artifact.id, expectedRevisionId: latest.revision.id,
      content: { ...changed, subject: 'Operator update' }, idempotencyKey: key() });
    assert.equal(preserved.ok, true);
    assert.equal(preserved.artifact.recipientRef, GOOD);
    assert.equal(preserved.revision.number, 3);
    assert.equal((await service.listRevisions({ context: manager,
      artifactId: made.artifact.id })).revisions.length, 3);
    assert.equal((await service.listRevisions({ context: manager,
      artifactId: made.artifact.id, beforeNumber: 3 })).revisions.length, 2);
  });

  await t.test('database rejects history rewrite, bad receipt authority and cross-tenant FK', async () => {
    const made = await create(service);
    const first = await append(service, made.artifact);
    await assert.rejects(db.query(`UPDATE living_workspace_email_revisions SET content='{}'::jsonb
      WHERE tenant_id=10 AND artifact_id=$1`, [made.artifact.id]), /living_workspace_history_immutable/);
    await assert.rejects(db.query(`DELETE FROM living_workspace_email_revisions
      WHERE tenant_id=10 AND artifact_id=$1`, [made.artifact.id]), /living_workspace_history_immutable/);
    await assert.rejects(db.query(`INSERT INTO living_workspace_email_content_reviews
      (tenant_id,artifact_id,id,revision_id,content_digest,recipient_ref,
        recipient_evidence_version,recipient_evidence_digest,reviewer_actor_id,
        reviewer_role,reviewed_at,send_authority,review_request_key)
      VALUES (10,$1,$2,$3,$4,$5,'x',$6,2,'manager',now(),true,'bad')`,
    [made.artifact.id, 'a'.repeat(64), first.revision.id,
      first.revision.contentDigest, GOOD, 'b'.repeat(64)]), /send_authority/);
    await assert.rejects(db.query(`INSERT INTO living_workspace_email_revisions
      (tenant_id,artifact_id,id,revision_number,content,content_digest,
        recipient_evidence,author_actor_id,created_at,provenance,mutation_key,mutation_digest)
      VALUES (11,$1,$2,1,'{}'::jsonb,$3,'{}'::jsonb,5,now(),'{}'::jsonb,'x',$3)`,
    [made.artifact.id, 'a'.repeat(64), 'b'.repeat(64)]), /foreign key/);
  });

  await t.test('verified, unverified and DNC recipient readiness uses canonical CRM', async () => {
    const made = await create(service);
    const good = await append(service, made.artifact);
    assert.equal(good.ok, true, JSON.stringify(good));
    assert.equal(good.revision.recipientEvidence.verification, 'verified');
    const ready = await service.getReadiness({ context: manager, artifactId: made.artifact.id });
    assert.equal(ready.readiness.state, 'ready_for_content_review', JSON.stringify({ ready, evidence: good.revision.recipientEvidence }));
    const other = await create(service);
    const unverified = await append(service, other.artifact, { recipientRef: OTHER });
    assert.equal(unverified.ok, true);
    assert.equal(unverified.revision.recipientEvidence.verification, 'unverified');
    assert.equal((await service.getReadiness({ context: manager, artifactId: other.artifact.id })).readiness.state,
      'missing_information');
    await db.query('UPDATE prospects SET do_not_contact=true WHERE id=$1', [GOOD]);
    assert.equal((await service.getReadiness({ context: manager, artifactId: made.artifact.id })).readiness.state,
      'missing_information');
    const refreshed = await service.refreshRecipientEvidence({ context: manager,
      artifactId: made.artifact.id, expectedRevisionId: good.revision.id, idempotencyKey: key() });
    assert.equal(refreshed.ok, true, JSON.stringify(refreshed));
    assert.equal(refreshed.revision.number, 2);
    assert.equal(refreshed.revision.recipientEvidence.eligibility, 'blocked');
    assert.deepEqual(refreshed.revision.content, good.revision.content);
    await db.query('UPDATE prospects SET do_not_contact=false WHERE id=$1', [GOOD]);
  });

  await t.test('human review binds exact evidence; stale and duplicate attempts audit refusal', async () => {
    const made = await create(service);
    const first = await append(service, made.artifact);
    assert.equal(first.ok, true);
    const ev = first.revision.recipientEvidence;
    const denied = await review(service, first.artifact, first.revision,
      ev.evidenceVersion, digest(ev), { context: manager });
    assert.equal(denied.code, 'unauthorized_review');
    const stale = await review(service, first.artifact, first.revision,
      'wrong-version', digest(ev));
    assert.equal(stale.code, 'stale_review');
    const approved = await review(service, first.artifact, first.revision,
      ev.evidenceVersion, digest(ev));
    assert.equal(approved.ok, true, JSON.stringify({ approved, evidence: ev,
      readiness: await service.getReadiness({ context: manager, artifactId: made.artifact.id }) }));
    assert.equal(approved.receipt.authorityScope, 'content_review_only');
    assert.equal(approved.receipt.sendAuthority, false);
    const duplicate = await review(service, first.artifact, first.revision,
      ev.evidenceVersion, digest(ev));
    assert.equal(duplicate.code, 'duplicate_review');
    assert.equal((await service.getReadiness({ context: manager, artifactId: made.artifact.id })).readiness.state,
      'content_review_approved');
    assert.equal((await service.listContentReviews({ context: manager, artifactId: made.artifact.id })).reviews.length, 1);
    await assert.rejects(db.query(`UPDATE living_workspace_email_content_reviews
      SET decision='approved' WHERE tenant_id=10 AND artifact_id=$1`, [made.artifact.id]),
    /living_workspace_history_immutable/);
    const audit = (await db.query(`SELECT event,actor_id,revision_id,receipt_id,reason_code
      FROM living_workspace_email_audit WHERE tenant_id=10 AND artifact_id=$1`, [made.artifact.id])).rows;
    assert.equal(audit.filter(row => row.event === 'review_approved').length, 1);
    assert.deepEqual(audit.filter(row => row.event === 'review_refused').map(row => row.reason_code).sort(),
      ['duplicate_review', 'stale_review']);
    await assert.rejects(db.query(`DELETE FROM living_workspace_email_audit
      WHERE tenant_id=10 AND artifact_id=$1`, [made.artifact.id]),
    /living_workspace_history_immutable/);
    assert.equal(findValidExecutionApproval([{ specialist: 'operator', kind: 'approval',
      payload: approved.receipt }], 'mission-1'), null);
    assert.equal(buildExecutionBundle({ mission: { id: 'mission-1', tenantId: '10' },
      contributions: [], approval: approved.receipt }).ok, false);
    await db.query('UPDATE prospects SET email=$2 WHERE id=$1', [GOOD, 'changed@northgatebakery.com']);
    assert.equal((await service.getReadiness({ context: manager, artifactId: made.artifact.id })).readiness.state,
      'missing_information');
    assert.equal((await review(service, first.artifact, first.revision,
      ev.evidenceVersion, digest(ev))).code, 'duplicate_review');
    await db.query('UPDATE prospects SET email=$2 WHERE id=$1', [GOOD, 'mara@northgatebakery.com']);
  });

  await t.test('concurrent human reviews produce one receipt and one deterministic refusal', async () => {
    const made = await create(service);
    const first = await append(service, made.artifact);
    const ev = first.revision.recipientEvidence;
    const [a, b] = await Promise.all([
      review(service, first.artifact, first.revision, ev.evidenceVersion, digest(ev)),
      review(service, first.artifact, first.revision, ev.evidenceVersion, digest(ev)),
    ]);
    assert.deepEqual([a.ok, b.ok].sort(), [false, true]);
    assert.equal((a.ok ? b : a).code, 'duplicate_review');
    const count = await db.query(`SELECT count(*)::integer AS n FROM living_workspace_email_content_reviews
      WHERE tenant_id=10 AND artifact_id=$1`, [made.artifact.id]);
    assert.equal(count.rows[0].n, 1);
  });

  await t.test('changed CRM evidence and unavailable CRM refuse review without a receipt', async () => {
    const made = await create(service);
    const first = await append(service, made.artifact);
    const ev = first.revision.recipientEvidence;
    await db.query('UPDATE prospects SET do_not_contact=true WHERE id=$1', [GOOD]);
    const stale = await review(service, first.artifact, first.revision,
      ev.evidenceVersion, digest(ev));
    assert.equal(stale.code, 'stale_review');
    await db.query('UPDATE prospects SET do_not_contact=false WHERE id=$1', [GOOD]);
    const unavailable = createGovernedDraftService({ pool: db,
      evidenceReader: async () => { throw new Error('CRM outage'); } });
    assert.equal((await unavailable.getReadiness({ context: manager,
      artifactId: made.artifact.id })).code, 'crm_evidence_unavailable');
    assert.equal((await unavailable.submitContentReview({ context: reviewer,
      artifactId: made.artifact.id, expectedRevisionId: first.revision.id,
      expectedContentDigest: first.revision.contentDigest,
      expectedRecipientRef: GOOD, expectedEvidenceVersion: ev.evidenceVersion,
      expectedEvidenceDigest: digest(ev), decision: 'approved',
      action: 'approve_content_review', idempotencyKey: key() })).code,
    'crm_evidence_unavailable');
    assert.equal((await service.listContentReviews({ context: manager,
      artifactId: made.artifact.id })).reviews.length, 0);
  });

  await t.test('evidence refresh is no-op when unchanged and conflict-safe when changed', async () => {
    const made = await create(service);
    const first = await append(service, made.artifact);
    const unchanged = await service.refreshRecipientEvidence({ context: manager,
      artifactId: made.artifact.id, expectedRevisionId: first.revision.id,
      idempotencyKey: key() });
    assert.equal(unchanged.unchanged, true);
    await db.query('UPDATE prospects SET do_not_contact=true WHERE id=$1', [GOOD]);
    const refreshKey = key();
    const changed = await service.refreshRecipientEvidence({ context: manager,
      artifactId: made.artifact.id, expectedRevisionId: first.revision.id,
      idempotencyKey: refreshKey });
    assert.equal(changed.ok, true);
    assert.equal(changed.revision.number, 2);
    const replay = await service.refreshRecipientEvidence({ context: manager,
      artifactId: made.artifact.id, expectedRevisionId: first.revision.id,
      idempotencyKey: refreshKey });
    assert.equal(replay.replayed, true);
    const conflict = await service.refreshRecipientEvidence({ context: manager,
      artifactId: made.artifact.id, expectedRevisionId: changed.revision.id,
      idempotencyKey: refreshKey });
    assert.equal(conflict.code, 'idempotency_conflict');
    await db.query('UPDATE prospects SET do_not_contact=false WHERE id=$1', [GOOD]);
  });

  await t.test('audit failure rolls back draft creation; rollback refuses nonempty history', async () => {
    const existing = await create(service);
    await db.query(`CREATE FUNCTION lw_test_reject_audit() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'audit_test_failure'; END $$`);
    await db.query(`CREATE TRIGGER lw_test_reject_audit BEFORE INSERT ON living_workspace_email_audit
      FOR EACH ROW EXECUTE FUNCTION lw_test_reject_audit()`);
    const before = Number((await db.query('SELECT count(*)::integer AS n FROM living_workspace_email_drafts')).rows[0].n);
    const failed = await create(service);
    assert.equal(failed.code, 'storage_unavailable');
    const after = Number((await db.query('SELECT count(*)::integer AS n FROM living_workspace_email_drafts')).rows[0].n);
    assert.equal(after, before);
    const failedRevision = await append(service, existing.artifact);
    assert.equal(failedRevision.code, 'storage_unavailable');
    const stillEmpty = await service.getDraft({ context: manager, artifactId: existing.artifact.id });
    assert.equal(stillEmpty.artifact.currentRevisionId, null);
    assert.equal(stillEmpty.revision, null);
    await db.query('DROP TRIGGER lw_test_reject_audit ON living_workspace_email_audit');
    await db.query('DROP FUNCTION lw_test_reject_audit()');
    await assert.rejects(db.query(fs.readFileSync(path.join(root,
      'migrations/2026-12-14-living-workspace-governed-drafts.rollback.sql'), 'utf8')),
    /living_workspace_history_exists/);
    assert.equal((await service.listDrafts({ context: manager })).ok, true);
  });

  await t.test('no live routes, network or outbound side effects are installed', async () => {
    const src = fs.readFileSync(path.join(root,
      'services/livingWorkspaceGovernedDraftService.js'), 'utf8');
    assert.doesNotMatch(src, /fetch\(|axios|brevo|sendEmail|OutboundExecution|AmoOperatorApproval/);
    for (const file of ['routes/commandDeck.js', 'routes/maxWorkspace.js', 'server.js']) {
      assert.doesNotMatch(fs.readFileSync(path.join(root, file), 'utf8'),
        /livingWorkspaceGovernedDraftService/);
    }
  });
});

test('004C empty disposable installation can roll back without touching other tables', async t => {
  const pg = await startDisposablePostgres('lw-004c-rollback-');
  const db = new Pool({ connectionString: pg.connectionString });
  t.after(async () => { await db.end(); await pg.stop(); });
  await seed(db);
  await db.query(fs.readFileSync(path.join(root,
    'migrations/2026-12-14-living-workspace-governed-drafts.sql'), 'utf8'));
  await db.query(fs.readFileSync(path.join(root,
    'migrations/2026-12-14-living-workspace-governed-drafts.rollback.sql'), 'utf8'));
  const tables = await db.query(`SELECT to_regclass('living_workspace_email_drafts') AS draft,
    to_regclass('prospects') AS crm`);
  assert.equal(tables.rows[0].draft, null);
  assert.equal(tables.rows[0].crm, 'prospects');
});
