'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createHermeticWorkspaceEngine } = require('./workspaceTestHarness');
const { createTestAmoRuntime } = require('./amoTestRuntime');
const { getSessionState, REASONING_MODES, OPERATING_MODES, CONVERSATION_STYLES } = require('../SessionState');
const { parseSpatialNavigation } = require('../SpatialNavigationLanguage');
const { hydrateLivingWorkspaceMaxContext } = require('../../../../services/livingWorkspaceMaxContext');
const amo = require('../../../acquisition-mission');

async function spatialContext() {
  const record = {
    id: '10:prospect:p1', tenantId: '10', type: 'prospect', title: 'Teaching mode',
    state: 'active', lifecycle: { status: 'active' }, verification: 'unsupported',
    source: { system: 'prospect_workspace', recordId: 'p1', provenance: 'stored_record' },
    related: [], missing: [], uncertainty: [],
  };
  const req = { session: { active_client_id: 10, user: { id: 73, role: 'manager', client_id: 10 } } };
  return hydrateLivingWorkspaceMaxContext(req, {
    tenantId: '10', page: 'command-deck',
    livingWorkspaceSelection: {
      version: 'living_workspace_selection.v1', selectedId: record.id, tenantId: '10',
      mode: 'spatial', layoutLocked: true, lens: 'entities', fieldDomain: 'acquisition',
      panels: [{ id: 'details', pinned: true, recordId: record.id, visible: true, dock: 'left' }],
    },
  }, 10, {
    pool: {}, buildProjection: async () => ({
      version: 'living_workspace_projection.v1', tenantId: '10',
      objects: [record], sources: { prospects: { status: 'available' } },
    }),
  });
}

async function open() {
  const runtime = createTestAmoRuntime();
  const engine = createHermeticWorkspaceEngine({ acquisitionMissionRuntime: runtime });
  const { sessionId } = await engine.open({ tenantId: '10' });
  const state = () => getSessionState(engine._sessions.get(sessionId));
  const ask = (question, context) => engine.ask({ sessionId, question, context });
  return { engine, runtime, state, ask };
}

function sessionOnly(result) {
  assert.notEqual(result.workspaceOwnership?.owner, 'spatial_navigation');
  assert.equal(result.metadata?.navigationStatus, undefined);
  assert.equal(result.uiAction ?? null, null);
  assert.deepEqual(amo.listExecutionRouterAudit(), []);
}

test('session switch persists reasoning across inspection and stays scoped to one conversation', async () => {
  const { engine, state, ask } = await open();
  const other = await engine.open({ tenantId: '10' });
  sessionOnly(await ask('Switch to Teaching mode.'));
  assert.equal(state().reasoningMode, REASONING_MODES.TEACHING);
  assert.equal(state().operatingMode, OPERATING_MODES.BUSINESS_OPERATION);
  const inspected = await ask('What reasoning mode are you using?');
  sessionOnly(inspected);
  assert.match(inspected.prose, /teaching/i);
  const independent = await engine.ask({ sessionId: other.sessionId, question: 'What reasoning mode are you using?' });
  assert.doesNotMatch(independent.prose, /teaching/i);
  assert.equal(getSessionState(engine._sessions.get(other.sessionId)).reasoningMode, REASONING_MODES.NATURAL);
});

test('authenticated selection preserves the whole SPEC-151 turn and configuration precedes inspection', async t => {
  const { engine, state, ask } = await open();
  const context = await spatialContext();
  const question = 'Switch to Teaching mode.\n\nWhat operating mode are you using?';
  const calls = [];
  const original = engine.ask;
  t.mock.method(engine, 'ask', function (input) {
    calls.push([input.question, state()?.reasoningMode]);
    return original.call(this, input);
  });
  const result = await ask(question, context);
  sessionOnly(result);
  assert.equal(result.metadata.miep, true);
  assert.ok(result.prose.length > 10);
  assert.match(result.prose, /teaching/i);
  assert.deepEqual(calls, [[question, undefined], ['What operating mode are you using?', REASONING_MODES.TEACHING]]);
  assert.deepEqual(result.miep.stepResults.map(row => row.step.kind),
    ['apply_session_configuration', 'persist_session', 'refresh_runtime', 'session_inspection']);
  assert.ok(result.miep.stepResults.every(row => row.completed && !row.blocked));
  assert.equal(state().reasoningMode, REASONING_MODES.TEACHING);
  assert.equal(state().operatingMode, OPERATING_MODES.BUSINESS_OPERATION);
  assert.equal(context.spatialWorkspace.presentation.mode, 'spatial');
});

test('registry-owned switches keep reasoning, operating mode and conversation style independent', async () => {
  const { state, ask } = await open();
  sessionOnly(await ask('Please switch to Teaching reasoning mode.'));
  sessionOnly(await ask('Change to Learning mode.'));
  sessionOnly(await ask('Switch to technical mode.'));
  assert.equal(state().reasoningMode, REASONING_MODES.TEACHING);
  assert.equal(state().operatingMode, OPERATING_MODES.LEARNING);
  assert.equal(state().conversationStyle, CONVERSATION_STYLES.TECHNICAL);
  sessionOnly(await ask('Answer naturally.'));
  assert.equal(state().reasoningMode, REASONING_MODES.NATURAL);
});

test('presentation switches and pinned names cannot change session directives', async () => {
  const { ask, state } = await open();
  const context = await spatialContext();
  for (const mode of ['Explore', 'Focus', 'Spatial']) {
    const result = await ask('Switch to ' + mode + ' mode.', context);
    assert.equal(result.metadata.navigationStatus, 'requested');
    assert.equal(result.uiAction.mode, mode.toLowerCase());
    assert.equal(result.uiAction.presentationOnly, true);
  }
  const pinned = await ask('Reveal pinned Teaching mode.', context);
  assert.equal(pinned.uiAction.targetId, '10:prospect:p1');
  for (const question of [
    'Never switch to Teaching mode.', 'Switch to Focus mode.\n\nSwitch to Teaching mode.',
    'Switch to Teaching mode.\n\nReveal the selected record in Focus.',
    'Switch to unknown mode.', 'Switch to anything but Teaching mode.',
  ]) {
    const result = await ask(question, context);
    assert.equal(result.workspaceOwnership.owner, 'spatial_navigation', question);
    assert.equal(result.uiAction, null);
    assert.notEqual(result.metadata.navigationStatus, 'requested');
  }
  assert.equal(state(), null);
});

test('mixed operational instructions preserve the blocked mission clause exactly once', async () => {
  const { ask, runtime } = await open();
  assert.equal(parseSpatialNavigation('Switch to Focus mode and execute the mission.'), null);
  assert.equal(parseSpatialNavigation('Reveal pinned Details then send email.'), null);
  const result = await ask('Disable execution.\n\nCreate a mission.', await spatialContext());
  sessionOnly(result);
  assert.equal(result.metadata.miep, true);
  assert.equal(result.executionPlan.blocked, true);
  const blocked = result.miep.stepResults.filter(row => row.blocked);
  assert.equal(blocked.length, 1);
  assert.equal(blocked[0].step.segment, 'Create a mission.');
  assert.equal(runtime.engine().list('10').length, 0);
});
