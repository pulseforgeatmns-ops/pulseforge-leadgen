'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const contract = require('../packages/living-workspace/GovernedDraftContract');
const { findValidExecutionApproval } = require('../packages/acquisition-mission/ExecutionApproval');
const { buildExecutionBundle } = require('../packages/acquisition-mission/OutboundExecution');

const T0 = '2026-12-14T00:00:00.000Z';
const T1 = '2026-12-14T00:01:00.000Z';
const T2 = '2026-12-14T00:02:00.000Z';
const provenance = { kind: 'operator_authored', sourceRef: null };
const content = { subject: 'A practical conversation', greeting: 'Hello Mara,',
  bodyBlocks: [{ id: 'opening', text: 'I noticed your new location.' },
    { id: 'detail', text: 'A local introduction may be useful.' }],
  signature: { closing: 'Best,', senderName: 'Alex' } };
const missing = { tenantId: '10', crmProspectId: null, address: null,
  verification: 'missing', eligibility: 'unknown', eligibilityReason: null,
  evidenceVersion: null, source: 'canonical_crm_read' };
const verified = { tenantId: '10', crmProspectId: 'crm-p1', address: 'mara@example.test',
  verification: 'verified', eligibility: 'eligible', eligibilityReason: null,
  evidenceVersion: 'crm-p1-v3', source: 'canonical_crm_read' };
const reviewer = { tenantId: '10', actorId: 'operator-2', role: 'manager',
  authorized: true, source: 'authenticated_human_control' };
const create = () => contract.createDraftArtifact({ id: 'lwd:operator-1:abc', tenantId: '10',
  originActorId: 'operator-1', createdAt: T0, provenance });
const append = (artifact, previousRevision, evidence = verified, body = content, at = T1) =>
  contract.appendDraftRevision({ artifact, previousRevision, content: body,
    recipientEvidence: evidence, authorActorId: 'operator-1', createdAt: at, provenance });
const approve = (artifact, revision, evidence = verified, extras = {}) =>
  contract.createContentReviewReceipt({ artifact, revision, currentEvidence: evidence,
    reviewer, reviewedAt: T2, existingReceipts: [], action: 'approve_content_review', ...extras });

test('pre-mission and unknown-recipient drafts remain valid, with explicit blockers', () => {
  const artifact = create();
  assert.equal(artifact.missionRef, null);
  assert.equal(artifact.recipientRef, null);
  const first = append(artifact, null, missing);
  assert.ok(first);
  assert.equal(contract.validArtifact(first.artifact), true);
  assert.equal(contract.validRevision(first.revision, first.artifact), true);
  assert.equal(first.artifact.recipientRef, null);
  assert.deepEqual(contract.deriveDraftReadiness({ artifact: first.artifact, revision: first.revision,
    currentEvidence: missing }), { state: 'missing_information', blockers: ['verified_eligible_recipient_required'] });
  assert.equal(approve(first.artifact, first.revision, missing).ok, false);
  assert.equal(contract.createDraftArtifact({ id: 'lwd:mission-draft', tenantId: '10',
    originActorId: 'operator-1', missionRef: '10:executable_mission:m1',
    createdAt: T0, provenance }).missionRef, '10:executable_mission:m1');
});

test('canonical digest is deterministic, ordered in arrays, and preserves authored content', () => {
  const first = append(create(), null, verified);
  const reordered = { signature: { senderName: 'Alex', closing: 'Best,' },
    bodyBlocks: [{ text: content.bodyBlocks[0].text, id: 'opening' },
      { text: content.bodyBlocks[1].text, id: 'detail' }], greeting: content.greeting, subject: content.subject };
  const second = append(create(), null, { source: 'canonical_crm_read', evidenceVersion: 'crm-p1-v3',
    eligibilityReason: null, eligibility: 'eligible', verification: 'verified',
    address: 'mara@example.test', crmProspectId: 'crm-p1', tenantId: '10' }, reordered);
  assert.equal(first.revision.contentDigest, second.revision.contentDigest);
  assert.equal(first.revision.id, second.revision.id);
  assert.deepEqual(first.revision.content, content);
  assert.equal(Object.isFrozen(first.revision.content.bodyBlocks[0]), true);
  const changed = structuredClone(content);
  changed.bodyBlocks.reverse();
  assert.notEqual(contract.contentDigest(changed), first.revision.contentDigest);
  assert.equal(contract.validRevision({ ...first.revision, content: changed }, first.artifact), false);
  assert.equal(contract.validRevision({ ...first.revision, id: 'a'.repeat(64) }, first.artifact), false);
  assert.equal(contract.validRevision({ ...first.revision, contentDigest: 'a'.repeat(64) }, first.artifact), false);
});

test('current verified CRM evidence permits human content review and duplicate refusal', () => {
  const { artifact, revision } = append(create(), null);
  assert.equal(contract.deriveDraftReadiness({ artifact, revision, currentEvidence: verified }).state,
    'ready_for_content_review');
  const approved = approve(artifact, revision);
  assert.equal(approved.ok, true);
  assert.equal(contract.validReviewReceipt(approved.receipt), true);
  assert.equal(approved.receipt.authorityScope, 'content_review_only');
  assert.equal(approved.receipt.sendAuthority, false);
  assert.equal(contract.receiptApplies(approved.receipt, { artifact, revision, currentEvidence: verified }), true);
  assert.equal(contract.deriveDraftReadiness({ artifact, revision, currentEvidence: verified,
    receipts: [approved.receipt] }).state, 'content_review_approved');
  assert.equal(approve(artifact, revision, verified, { existingReceipts: [approved.receipt] }).reason,
    'duplicate_review');
  assert.equal(contract.validReviewReceipt({ ...approved.receipt, approved: true }), false);
  assert.equal(contract.validReviewReceipt({ ...approved.receipt, sendAuthority: true }), false);
});

test('new content or changed recipient evidence makes old review inapplicable', () => {
  const first = append(create(), null);
  const receipt = approve(first.artifact, first.revision).receipt;
  const changedContent = structuredClone(content);
  changedContent.bodyBlocks[0].text = 'An operator edited the opening.';
  const second = append(first.artifact, first.revision, verified, changedContent, T2);
  assert.ok(second);
  assert.equal(contract.receiptApplies(receipt, { artifact: second.artifact,
    revision: second.revision, currentEvidence: verified }), false);
  assert.equal(contract.deriveDraftReadiness({ artifact: second.artifact, revision: second.revision,
    currentEvidence: verified, receipts: [receipt] }).state, 'ready_for_content_review');
  const newEvidence = { ...verified, evidenceVersion: 'crm-p1-v4' };
  assert.equal(contract.receiptApplies(receipt, { artifact: first.artifact,
    revision: first.revision, currentEvidence: newEvidence }), false);
  assert.deepEqual(contract.deriveDraftReadiness({ artifact: first.artifact,
    revision: first.revision, currentEvidence: newEvidence, receipts: [receipt] }),
  { state: 'missing_information', blockers: ['recipient_evidence_changed_revision_required'] });
  const third = append(first.artifact, first.revision, newEvidence, content, T2);
  assert.notEqual(third.revision.id, first.revision.id);
  assert.equal(contract.deriveDraftReadiness({ artifact: third.artifact, revision: third.revision,
    currentEvidence: newEvidence, receipts: [receipt] }).state, 'ready_for_content_review');
});

test('tenant, actor, stale revision, fixture evidence, and conversation cannot authorize review', () => {
  const first = append(create(), null);
  assert.equal(approve(first.artifact, first.revision, verified,
    { reviewer: { ...reviewer, tenantId: '11' } }).ok, false);
  assert.equal(approve(first.artifact, first.revision, verified,
    { reviewer: { ...reviewer, role: 'viewer' } }).ok, false);
  assert.equal(approve(first.artifact, first.revision, verified,
    { reviewer: { ...reviewer, authorized: false } }).ok, false);
  assert.equal(approve(first.artifact, first.revision, verified,
    { reviewer: { ...reviewer, source: 'conversation' } }).ok, false);
  assert.equal(approve(first.artifact, first.revision, verified,
    { action: 'I approve this email' }).ok, false);
  assert.equal(approve(first.artifact, first.revision,
    { ...verified, source: 'fixture_verified' }).ok, false);
  assert.equal(approve({ ...first.artifact, currentRevisionId: 'stale' }, first.revision).ok, false);
  assert.equal(append({ ...first.artifact, tenantId: '11' }, first.revision), null);
  assert.equal(append(first.artifact, null), null);
  assert.equal(contract.deriveDraftReadiness({ artifact: first.artifact, revision: first.revision,
    currentEvidence: { ...verified, eligibility: 'blocked', eligibilityReason: 'do_not_contact' } }).state,
  'missing_information');
});

test('draft receipt cannot satisfy AMO execution approval or build a send bundle', () => {
  const first = append(create(), null);
  const receipt = approve(first.artifact, first.revision).receipt;
  assert.equal(findValidExecutionApproval([receipt], 'mission-1'), null);
  assert.equal(findValidExecutionApproval([{ specialist: 'operator', kind: 'approval',
    payload: receipt }], 'mission-1'), null);
  const mission = { id: 'mission-1', tenantId: '10', stage: 'execute' };
  const bundle = buildExecutionBundle({ mission, tenantId: '10', contributions: [], approval: receipt });
  assert.equal(bundle.ok, false);
  const root = path.join(__dirname, '..');
  for (const filename of ['packages/acquisition-mission/ExecutionApproval.js',
    'packages/max/workspace/AmoOperatorApproval.js', 'packages/acquisition-mission/OutboundExecution.js',
    'routes/maxWorkspace.js', 'routes/commandDeck.js']) {
    const source = fs.readFileSync(path.join(root, filename), 'utf8');
    assert.doesNotMatch(source, /GovernedDraftContract|living_workspace_content_review\.v1/);
  }
});
