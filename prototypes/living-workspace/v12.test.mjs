import test from 'node:test';
import assert from 'node:assert/strict';
import { fixtures } from './fixtures.mjs';
import { createWorkspace } from './store.mjs';
import { currentEmailRevision, deriveEmailReadiness, initialEmailGreeting, migrateOperationsV2, serializeEmailContent, transformEmailContent, validateOperationsV2 } from './email-artifacts.mjs';
import { deriveWorkContext, planMaxTurn, resolveMaxIntent } from './max-sim.mjs';

const memory = () => { const values = new Map(); return { getItem: key => values.get(key) ?? null, setItem: (key, value) => values.set(key, value), removeItem: key => values.delete(key), values }; };
const send = (store, type, fields = {}, source = 'human', scope = store.scope()) => store.dispatch({ ...scope, source, type, ...fields });
const run = (store, text) => { const plan = planMaxTurn(text, store.getState(), fixtures[store.getState().tenantId]);
  const authorization = plan.explicitLayout ? store.authorizeMaxLayout(plan.steps) : undefined;
  const ok = plan.steps.length ? send(store, 'batch', { commands: plan.steps, authorization }, plan.actor || 'max') : true;
  return { plan, ok, reply: plan.report(store.getState(), ok).text };
};
function setup(storage = memory()) {
  const store = createWorkspace(fixtures, 'harbor', { storage });
  send(store, 'select_entity', { recordId: 'harbor-acquisition-1' });
  send(store, 'create_email_cell', { recordId: 'harbor-acquisition-1' }, 'max');
  return { store, storage };
}

test('initial draft addresses the supported tenant contact and keeps an evidence-safe fallback', () => {
  const { store } = setup(), state = store.getState();
  const artifact = state.emailArtifacts['email-artifact:harbor-acquisition-1'];
  assert.equal(currentEmailRevision(artifact).content.greeting, 'Hello Mara Venn,');
  assert.equal(artifact.intendedRecipient.contactId, 'contact:northgate:mara-venn');
  const contact = state.contacts[artifact.intendedRecipient.contactId];
  assert.equal(initialEmailGreeting({ ...contact, tenantId: 'cedar' }, 'harbor', artifact.entityId, 'Hello Northgate Bakery team,'), 'Hello Northgate Bakery team,');
  assert.equal(initialEmailGreeting({ ...contact, decisionRelevance: { status: 'unknown' } }, 'harbor', artifact.entityId, 'Hello Northgate Bakery team,'), 'Hello Northgate Bakery team,');
  store.switchTenant('cedar'); assert.deepEqual(store.getState().contacts, {}); assert.deepEqual(store.getState().emailArtifacts, {});
});

test('migration removes only an adjacent identical introduction and preserves later repetition', () => {
  const body = 'Hi Mara,\n\nIntroductory observation.\n\nIntroductory observation.\n\nDistinct operator detail.\n\nIntroductory observation.\n\nBest,\nHarbor Works';
  const legacyCells = { email: { id: 'email', type: 'email', tenantId: 'harbor', context: { recordId: 'harbor-acquisition-1' }, subject: 'Subject', body,
    revisions: [], createdAt: '2026-12-01T00:00:00Z', updatedAt: '2026-12-02T00:00:00Z' } };
  const artifact = migrateOperationsV2({ tenantId: 'harbor', fixture: fixtures.harbor, legacyCells }).emailArtifacts['email-artifact:harbor-acquisition-1'];
  const content = currentEmailRevision(artifact).content;
  assert.deepEqual(content.bodyBlocks.map(block => block.text), ['Introductory observation.', 'Distinct operator detail.', 'Introductory observation.']);
  assert.match(serializeEmailContent(content), /Distinct operator detail\.\n\nIntroductory observation\.\n\nBest,\nHarbor Works$/);
});

test('V1 migration recovers malformed content into a validated structured artifact', () => {
  const legacy = { 'email:harbor-acquisition-1': { id: 'email:harbor-acquisition-1', type: 'email', tenantId: 'harbor', context: { recordId: 'harbor-acquisition-1' },
    subject: 'Legacy subject', body: 'Hi Mara,\n\nCore message.\n\nBest,\nHarbor Works\n\nRecovered trailing detail.', recipient: 'operator@example.test', revision: 4,
    createdAt: '2026-12-01T00:00:00Z', updatedAt: '2026-12-02T00:00:00Z', revisions: [] } };
  const operations = migrateOperationsV2({ tenantId: 'harbor', fixture: fixtures.harbor, legacyCells: legacy });
  assert.equal(validateOperationsV2(operations, 'harbor'), true);
  const artifact = operations.emailArtifacts['email-artifact:harbor-acquisition-1'], revision = currentEmailRevision(artifact);
  assert.deepEqual(revision.content.bodyBlocks.map(block => block.text), ['Core message.', 'Recovered trailing detail.']);
  assert.match(serializeEmailContent(revision.content), /Recovered trailing detail\.\n\nBest,\nHarbor Works$/);
  assert.equal(revision.recipientContext.verificationAtRevision, 'operator_entered_unverified');
});

test('structured transformations are section-aware and suppress duplicate accumulation', () => {
  const base = { subject: 'Subject', greeting: 'Hello Mara,', bodyBlocks: [{ id: 'body-1', text: 'I noticed the expansion.' }], closing: '', signOff: { phrase: 'Best,', senderName: 'Harbor Works' } };
  const long = transformEmailContent(base, 'longer'), longAgain = transformEmailContent(long, 'longer');
  assert.deepEqual(longAgain, long); assert.equal(long.bodyBlocks.filter(block => block.id === 'max-practical-detail').length, 1);
  const warm = transformEmailContent(long, 'warmer'), warmAgain = transformEmailContent(warm, 'warmer');
  assert.deepEqual(warmAgain, warm); assert.equal(warm.bodyBlocks.filter(block => block.id === 'max-warmth').length, 0);
  assert.deepEqual(transformEmailContent(warmAgain, 'longer'), warmAgain);
  assert.deepEqual(warmAgain.bodyBlocks.filter(block => /expansion/i.test(block.text)).map(block => block.text), ['I was glad to notice the expansion.']);
  assert.match(serializeEmailContent(warm), /Best,\nHarbor Works$/);
});

test('readiness distinguishes known contact, verified channel, approval and changed revision', () => {
  const { store } = setup(); let state = store.getState(), artifact = state.emailArtifacts['email-artifact:harbor-acquisition-1'];
  assert.equal(deriveEmailReadiness(artifact, state.contacts, state.emailApprovals).state, 'needs_information');
  assert.equal(run(store, 'Get this ready for me to review.').ok, true);
  state = store.getState(); artifact = state.emailArtifacts[artifact.id];
  assert.equal(deriveEmailReadiness(artifact, state.contacts, state.emailApprovals).state, 'ready_for_approval');
  const approvedRevision = currentEmailRevision(artifact).number;
  const approval = run(store, 'I approve this email.'); assert.equal(approval.plan.actor, 'human'); assert.equal(approval.ok, true);
  state = store.getState(); assert.equal(deriveEmailReadiness(state.emailArtifacts[artifact.id], state.contacts, state.emailApprovals).state, 'approved');
  assert.equal(run(store, 'Make it warmer.').ok, true);
  state = store.getState(); assert.equal(currentEmailRevision(state.emailArtifacts[artifact.id]).number, approvedRevision + 1);
  assert.equal(deriveEmailReadiness(state.emailArtifacts[artifact.id], state.contacts, state.emailApprovals).state, 'ready_for_approval');
  assert.equal(Object.keys(state.emailApprovals).length, 1);
});

test('approval is stale-safe, duplicate-safe, human-only and independent of geometry', () => {
  const { store } = setup(); run(store, 'Get this ready for me to review.'); let state = store.getState();
  const artifact = state.emailArtifacts['email-artifact:harbor-acquisition-1'], revision = currentEmailRevision(artifact), readiness = deriveEmailReadiness(artifact, state.contacts, state.emailApprovals);
  const fields = { artifactId: artifact.id, revisionId: revision.id, expectedRevisionNumber: revision.number, expectedContactId: readiness.contact.id, expectedChannelId: readiness.channel.id };
  assert.equal(send(store, 'approve_email_revision', fields, 'max'), false);
  assert.equal(send(store, 'approve_email_revision', { ...fields, revisionId: 'stale' }), false);
  assert.equal(send(store, 'approve_email_revision', fields), true);
  assert.equal(send(store, 'approve_email_revision', fields), false);
  send(store, 'open_tool', { toolId: 'email', recordId: 'harbor-acquisition-1' });
  const panel = store.getState().panels.find(item => item.toolId === 'email'), beforeRevision = currentEmailRevision(store.getState().emailArtifacts[artifact.id]).number;
  assert.equal(send(store, 'resize_panel', { panelId: panel.id, x: 20, y: 20, width: 520, height: 440 }), true);
  state = store.getState(); assert.equal(currentEmailRevision(state.emailArtifacts[artifact.id]).number, beforeRevision);
  assert.equal(deriveEmailReadiness(state.emailArtifacts[artifact.id], state.contacts, state.emailApprovals).state, 'approved');
  assert.equal(send(store, 'edit_email_draft', { cellId: artifact.workingCellId, field: 'recipient', value: 'operator-entered@example.test' }), true);
  state = store.getState(); assert.equal(currentEmailRevision(state.emailArtifacts[artifact.id]).number, beforeRevision + 1);
  assert.equal(deriveEmailReadiness(state.emailArtifacts[artifact.id], state.contacts, state.emailApprovals).state, 'needs_information');
  assert.equal(Object.keys(state.emailApprovals).length, 1);
  assert.equal(send(store, 'approve_email_revision', fields, 'human', { tenantId: 'cedar', generation: store.scope().generation }), false);
});

test('V2 state persists by tenant and Max uses one normalized workflow boundary', () => {
  const { store, storage } = setup(); run(store, 'Get this ready for me to review.'); run(store, 'I approve this email.');
  const persisted = JSON.parse(storage.getItem('pulseforge.fixture.operations.v2.harbor'));
  assert.equal(validateOperationsV2(persisted, 'harbor'), true); assert.equal(Object.keys(persisted.emailApprovals).length, 1);
  const reloaded = createWorkspace(fixtures, 'harbor', { storage }); const work = deriveWorkContext({ ...reloaded.getState(), selected: 'harbor-acquisition-1' }, fixtures.harbor);
  assert.equal(work.readiness.state, 'approved'); reloaded.switchTenant('cedar'); assert.deepEqual(reloaded.getState().contacts, {}); assert.deepEqual(reloaded.getState().emailArtifacts, {});
  const state = { ...store.getState(), activeWorkingCellId: 'email:harbor-acquisition-1' };
  for (const [phrase, family] of [['Get this ready for me to review.', 'email_readiness'], ['Do we have her email?', 'recipient_context'], ['I approve this email.', 'email_approval'], ['Show me the contact evidence.', 'dependency_navigation']])
    assert.equal(resolveMaxIntent(phrase, state, fixtures.harbor).family, family);
  assert.equal(resolveMaxIntent('Make the email wider.', state, fixtures.harbor).family, 'workspace_manipulation');
});
