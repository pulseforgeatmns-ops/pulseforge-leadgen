'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { createDefaultCapabilityRegistry } = require('../packages/max/specialistDelegation/CapabilityRegistry');
const { validateDelegationAuthority } = require('../packages/max/specialistDelegation/Authority');
const { APPROVED_SPECIALISTS, APPROVED_ACTION_CLASSES } = require('../packages/max/objectiveOrchestration/ObjectiveContract');
const { createExecutionRequest, EXECUTION_INTENTS } = require('../packages/acquisition-mission/ExecutionRequest');
const { routeExecutionRequest } = require('../packages/acquisition-mission/ExecutionRouter');
const { fingerprintSketchRequest, validateSketchExecutionRequestV1, validateSketchResultV1 } = require('../packages/max/sketch/Contract');
const { runSketchAdapter } = require('../packages/max/sketch/Adapter');

const H = 'a'.repeat(64);
const FUTURE = '2030-01-01T00:00:00.000Z';
const clone = (v) => JSON.parse(JSON.stringify(v));
function request(overrides = {}) {
  const r = {
    schemaVersion: 'sketch.execution.v1', requestId: 'cer_sketch_test', delegationId: 'delegation-1',
    taskId: 'task-1', tenantId: '1',
    objective: { id: 'objective-1', contractVersion: 1, instruction: 'Create a site for the approved brand.', successPredicateRefs: ['predicate-1'], deadlineAt: FUTURE },
    actor: { id: 'operator-1', role: 'admin', authorizedTenantId: '1' }, source: 'workspace',
    capability: 'site_design', authority: 'draft',
    target: { siteId: 'site-1', canonicalDestinationId: 'destination-1', routeSet: ['/'], environmentId: 'preview' },
    baseline: { siteRevisionId: null, contentHash: null, parentArtifactId: null },
    context: { brandSnapshotRef: 'brand-1', brandSnapshotHash: H, paigeMessageRefs: [{ id: 'copy-1', revision: '1', hash: H }],
      evidenceRefs: [{ id: 'evidence-1', tenantId: '1', hash: H, sourceKind: 'operator_instruction', observedAt: FUTURE }],
      operatorDirectionRef: null, constraintsRef: 'constraints-1' },
    limits: { budgetAuthorizationRef: 'budget-1', currency: 'USD', maximumChargeMicros: '0', maximumProviderCalls: 0,
      maximumRevisionIterations: 0, deadlineAt: FUTURE },
    publication: null, idempotency: { logicalKey: 'sketch:site-1:design:1', requestFingerprint: H },
    ...overrides,
  };
  r.idempotency.requestFingerprint = fingerprintSketchRequest(r);
  return r;
}
function cer(r = request()) {
  return createExecutionRequest({ id: r.requestId, reuseId: true, source: r.source,
    intent: EXECUTION_INTENTS.SKETCH_ADMISSION, operatorId: r.actor.id,
    objective: r.objective.id, payload: { sketch: r }, metadata: { tenantId: r.tenantId } });
}

test('Sketch capability declarations are least-authority, non-callable and closed to Max objective selection', () => {
  const registry = createDefaultCapabilityRegistry();
  const levels = { site_design: 'draft', site_revision: 'draft', visual_evaluation: 'observe',
    publication_preparation: 'draft', approved_publication: 'execute_after_approval' };
  for (const [name, authority] of Object.entries(levels)) {
    const entry = registry.get('sketch', name);
    assert.deepEqual(entry.authoritySupported, [authority]);
    assert.equal(entry.callable, false);
    assert.equal(entry.adapter, null);
    assert.equal(validateDelegationAuthority({ delegation: { specialist: 'sketch', capability: name, authority: 'execute' }, capability: entry }).ok, false);
  }
  assert.equal(APPROVED_SPECIALISTS.includes('sketch'), false);
  assert.deepEqual(APPROVED_ACTION_CLASSES, []);
  const delegationSource = fs.readFileSync(path.join(__dirname, '../packages/max/specialistDelegation/index.js'), 'utf8');
  assert.doesNotMatch(delegationSource.slice(delegationSource.indexOf('const ADAPTERS ='), delegationSource.indexOf('function toPublicDelegation')), /sketch/i);
});

test('execution request validates, deep-freezes and fingerprints exact binding fields', () => {
  const r = validateSketchExecutionRequestV1(request());
  assert.equal(Object.isFrozen(r), true);
  assert.equal(Object.isFrozen(r.context.paigeMessageRefs[0]), true);
  assert.equal(r.idempotency.requestFingerprint, fingerprintSketchRequest(r));
  const changed = clone(r); changed.target.siteId = 'site-2';
  assert.throws(() => validateSketchExecutionRequestV1(changed), /idempotency.requestFingerprint/);
  const same = clone(r);
  assert.deepEqual(validateSketchExecutionRequestV1(same), r);
});

test('request rejects cross-tenant, authority escalation, unknown fields and executable accessors', () => {
  const badTenant = request(); badTenant.context.evidenceRefs[0].tenantId = '2';
  assert.throws(() => validateSketchExecutionRequestV1(badTenant), /tenantId/);
  const badActor = request(); badActor.actor.authorizedTenantId = '2';
  assert.throws(() => validateSketchExecutionRequestV1(badActor), /authorizedTenantId/);
  const escalated = request({ authority: 'execute' });
  assert.throws(() => validateSketchExecutionRequestV1(escalated), /authority/);
  const extra = request(); extra.providerKey = 'secret';
  assert.throws(() => validateSketchExecutionRequestV1(extra), /request/);
  const getter = request(); Object.defineProperty(getter.target, 'siteId', { get() { throw new Error('executed'); } });
  assert.throws(() => validateSketchExecutionRequestV1(getter), /target.siteId/);
});

test('revision and publication require exact baseline and approval binding', () => {
  const revision = request({ capability: 'site_revision', baseline: { siteRevisionId: 'rev-1', contentHash: H, parentArtifactId: 'artifact-1' } });
  assert.equal(validateSketchExecutionRequestV1(revision).authority, 'draft');
  const noParent = request({ capability: 'site_revision' });
  assert.throws(() => validateSketchExecutionRequestV1(noParent), /baseline/);
  const publication = request({ capability: 'approved_publication', authority: 'execute_after_approval',
    baseline: { siteRevisionId: 'rev-1', contentHash: H, parentArtifactId: 'artifact-1' },
    publication: { operation: 'publish', approvalId: 'approval-1', approvedManifestHash: H,
      approvedArtifactHash: H, approvedDestinationId: 'destination-1', expiresAt: FUTURE } });
  assert.equal(validateSketchExecutionRequestV1(publication).publication.operation, 'publish');
  publication.publication.approvedDestinationId = 'another-destination';
  assert.throws(() => validateSketchExecutionRequestV1(publication), /approvedDestinationId/);
});

test('result binds request and never reports unverified work as completed', () => {
  const r = request();
  const blocked = runSketchAdapter(r);
  assert.equal(blocked.status, 'blocked');
  assert.deepEqual(blocked.artifactRefs, []);
  assert.deepEqual(blocked.metering, []);
  assert.equal(blocked.verification.state, 'pending');
  const forged = clone(blocked); forged.status = 'completed';
  assert.throws(() => validateSketchResultV1(forged, r), /verification.state/);
  const crossTenant = clone(blocked); crossTenant.tenantId = '2';
  assert.throws(() => validateSketchResultV1(crossTenant, r), /result.binding/);
});

test('canonical router reviews Sketch once, without specialist dispatch, tasks or provider effects', async () => {
  const r = request();
  let calls = 0;
  const result = await routeExecutionRequest(cer(r), { tenantId: '1', authorizedTenantId: '1',
    handlers: new Proxy({}, { get() { calls++; throw new Error('dispatched'); } }) });
  assert.equal(result.routed, true);
  assert.equal(result.runtimeOwner, 'max_objective');
  assert.equal(result.executionResult.admitted, false);
  assert.equal(result.executionResult.reason, 'sketch_phase1_noncallable');
  assert.equal(calls, 0);
  const replay = await routeExecutionRequest(cer(r), { tenantId: '1', authorizedTenantId: '1' });
  assert.deepEqual(replay.executionResult, result.executionResult);
});

test('canonical ingress rejects unauthenticated tenant, cross-tenant and direct wrong-runtime requests', async () => {
  const c = cer();
  await assert.rejects(routeExecutionRequest(c, { tenantId: '1' }), /tenant/);
  await assert.rejects(routeExecutionRequest(c, { tenantId: '2', authorizedTenantId: '2' }), /binding/);
  const wrong = createExecutionRequest({ id: c.id, reuseId: true, source: c.source,
    intent: EXECUTION_INTENTS.SKETCH_ADMISSION, missionId: 'mission_legacy',
    operatorId: c.operatorId, payload: c.payload });
  await assert.rejects(routeExecutionRequest(wrong, { tenantId: '1', authorizedTenantId: '1' }), /runtimeOwner/);
  const missingObjective = createExecutionRequest({ id: c.id, reuseId: true, source: c.source,
    intent: EXECUTION_INTENTS.SKETCH_ADMISSION, operatorId: c.operatorId,
    payload: c.payload, metadata: { tenantId: '1' } });
  await assert.rejects(routeExecutionRequest(missingObjective, { tenantId: '1', authorizedTenantId: '1' }), /binding/);
  const missingMetadata = createExecutionRequest({ id: c.id, reuseId: true, source: c.source,
    intent: EXECUTION_INTENTS.SKETCH_ADMISSION, operatorId: c.operatorId,
    objective: c.objective, payload: c.payload });
  await assert.rejects(routeExecutionRequest(missingMetadata, { tenantId: '1', authorizedTenantId: '1' }), /binding/);
  const pilot = request({ tenantId: '21', actor: { id: 'operator-1', role: 'admin', authorizedTenantId: '21' } });
  await assert.rejects(routeExecutionRequest(cer(pilot), { tenantId: '21', authorizedTenantId: '21' }), /prospecting-only pilot/);
});

test('legacy dashboard and cron dispatch reject direct Sketch invocation before side effects', () => {
  const api = fs.readFileSync(path.join(__dirname, '../routes/api.js'), 'utf8');
  const cron = fs.readFileSync(path.join(__dirname, '../routes/cron.js'), 'utf8');
  const dashboard = api.slice(api.indexOf("router.post('/api/run/:agent'"), api.indexOf("router.post('/api/run/:agent'") + 1200);
  const cronDispatch = cron.slice(cron.indexOf('async function runCronAgent('), cron.indexOf('async function runCronAgent(') + 950);
  assert.match(dashboard, /if \(agent === 'sketch'\)[\s\S]*?sketch_direct_invocation_forbidden/);
  assert.ok(dashboard.indexOf('sketch_direct_invocation_forbidden') < dashboard.indexOf('isAgentEnabledForClient('));
  assert.doesNotMatch(dashboard, /sketch: '\.\.\/sketchAgent'/);
  assert.match(cronDispatch, /if \(agent === 'sketch'\)[\s\S]*?sketch_direct_invocation_forbidden/);
  assert.ok(cronDispatch.indexOf('sketch_direct_invocation_forbidden') < cronDispatch.indexOf('isAgentEnabledForClient('));
  assert.doesNotMatch(cron.slice(cron.indexOf('const CRON_MODULES ='), cron.indexOf('async function runCronAgent(')), /sketch: '\.\.\/sketchAgent'/);
});
