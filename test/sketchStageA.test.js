'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { createExecutionRequest, EXECUTION_INTENTS } = require('../packages/acquisition-mission/ExecutionRequest');
const { routeExecutionRequest } = require('../packages/acquisition-mission/ExecutionRouter');
const {
  createSketchAdmissionProposalV1, validateSketchAdmissionProposalV1,
  createSketchAdmissionContextSnapshotV1, validateSketchAdmissionContextSnapshotV1,
} = require('../packages/max/sketch/StageAContracts');
const { createStageAService } = require('../packages/max/sketch/StageAAdmission');

const H = 'a'.repeat(64);
const FUTURE = '2030-01-01T00:00:00.000Z';
const clone = value => JSON.parse(JSON.stringify(value));
function proposal(tenantId = '1', logicalRequestKey = 'sketch:site-1:turn-1') {
  return createSketchAdmissionProposalV1({
    tenantId, objective: { id: 'objective-1', contractVersion: 1, instruction: 'Create a site', successPredicateRefs: ['predicate-1'], deadlineAt: FUTURE },
    actor: { id: 'operator-1', role: 'admin', authorizedTenantId: tenantId }, source: 'workspace', capability: 'site_design', authority: 'draft',
    target: { siteId: 'site-1', canonicalDestinationId: 'destination-1', routeSet: ['/'], environmentId: 'preview' },
    baseline: { siteRevisionId: null, contentHash: null, parentArtifactId: null },
    context: { brandSnapshotRef: 'brand-1', brandSnapshotHash: H, paigeMessageRefs: [{ id: 'copy-1', revision: '1', hash: H }],
      evidenceRefs: [{ id: 'evidence-1', tenantId, hash: H, sourceKind: 'operator_instruction', observedAt: FUTURE }],
      operatorDirectionRef: null, constraintsRef: 'constraints-1', pins: { operatorDirectionHash: null, constraintsHash: H, parentArtifactHash: null, targetHash: H } },
    limits: { budgetAuthorizationRef: 'budget-1', currency: 'USD', maximumChargeMicros: '0', maximumProviderCalls: 0, maximumRevisionIterations: 0, deadlineAt: FUTURE },
    logicalRequestKey,
  });
}
function cer(p, id = 'cer_untrusted_input') {
  return createExecutionRequest({ id, reuseId: true, intent: EXECUTION_INTENTS.SKETCH_ADMISSION, source: p.source,
    operatorId: p.actor.id, objective: p.objective.id, runtimeOwner: 'max_objective', missionId: null,
    payload: { sketchProposal: p }, metadata: { tenantId: p.tenantId } });
}
function ctx(p, service) {
  return { tenantId: p.tenantId, authorizedTenantId: p.tenantId, authenticatedActorId: p.actor.id,
    sketchStageAFixtureService: service, handlers: new Proxy({}, { get() { throw new Error('specialist dispatched'); } }) };
}
function fixtureService(db) {
  return createStageAService({ db, fixtureOnly: true,
    authorize: async ({ context, proposal: p }) => context.tenantId === p.tenantId && context.authenticatedActorId === p.actor.id,
    resolveContext: async ({ proposal: p }) => ({ authoritative: true, synthetic: true,
      snapshot: createSketchAdmissionContextSnapshotV1(p, { synthetic: true }) }),
  });
}

test('Stage A proposal is closed, pinned, least-authority and canonically hashed', () => {
  const p = proposal();
  assert.equal(Object.isFrozen(p.context.pins), true);
  assert.deepEqual(validateSketchAdmissionProposalV1(clone(p)), p);
  assert.equal(createSketchAdmissionProposalV1({ ...clone(p), admissionFingerprint: 'b'.repeat(64) }).admissionFingerprint, p.admissionFingerprint);
  const changed = clone(p); changed.target.siteId = 'site-2';
  assert.throws(() => validateSketchAdmissionProposalV1(changed), /admissionFingerprint/);
  const escalated = clone(p); escalated.authority = 'execute';
  assert.throws(() => validateSketchAdmissionProposalV1(escalated), /capability/);
  const extra = clone(p); extra.childTaskId = 'task-forbidden';
  assert.throws(() => validateSketchAdmissionProposalV1(extra), /proposal/);
  const getter = clone(p); Object.defineProperty(getter.target, 'siteId', { get() { throw new Error('executed'); } });
  assert.throws(() => validateSketchAdmissionProposalV1(getter), /target.siteId/);
  assert.throws(() => createSketchAdmissionProposalV1(getter), /target.siteId/);
  const s = createSketchAdmissionContextSnapshotV1(p, { synthetic: true });
  assert.equal(validateSketchAdmissionContextSnapshotV1(clone(s)).canonicalHash, s.canonicalHash);
  const tampered = clone(s); tampered.context.pins.targetHash = 'b'.repeat(64);
  assert.throws(() => validateSketchAdmissionContextSnapshotV1(tampered), /canonicalHash/);
});

test('production routing fails closed without approved authoritative readers', async () => {
  const p = proposal();
  const result = await routeExecutionRequest(cer(p), ctx(p));
  assert.equal(result.executionResult.admitted, false);
  assert.equal(result.executionResult.reason, 'sketch_stage_a_sources_unavailable');
  assert.equal(result.executionResult.cerId, undefined);
  assert.throws(() => createStageAService({ db: {}, authorize() {}, resolveContext() {} }), /dependencies_unavailable/);
  const wrongTenant = { ...ctx(p), tenantId: '2', authorizedTenantId: '2' };
  await assert.rejects(routeExecutionRequest(cer(p), wrongTenant), /unauthorized/);
  const wrongActor = { ...ctx(p), authenticatedActorId: 'other' };
  await assert.rejects(routeExecutionRequest(cer(p), wrongActor), /unauthorized/);
  const wrongPayload = createExecutionRequest({ intent: EXECUTION_INTENTS.SKETCH_ADMISSION, source: p.source,
    operatorId: p.actor.id, objective: p.objective.id, runtimeOwner: 'max_objective', payload: { sketchProposal: p, sketch: {} }, metadata: { tenantId: p.tenantId } });
  await assert.rejects(routeExecutionRequest(wrongPayload, ctx(p)), /payload/);
});

const url = process.env.SKETCH_TEST_DATABASE_URL;
const local = url && /^postgres(?:ql)?:\/\/(?:[^@/]+@)?(?:localhost|127\.0\.0\.1)(?::\d+)?\//.test(url);
test('isolated PostgreSQL Stage A identity, replay, conflict, tenant and immutable history', { skip: !local && 'requires localhost SKETCH_TEST_DATABASE_URL' }, async () => {
  const db = new Pool({ connectionString: url });
  try {
    await db.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-12-10-sketch-stage-a-admission.sql'), 'utf8'));
    const service = fixtureService(db);
    const p = proposal();
    const incoming = cer(p);
    const [a, b] = await Promise.all([routeExecutionRequest(incoming, ctx(p, service)), routeExecutionRequest(cer(p, 'cer_second_untrusted'), ctx(p, service))]);
    assert.equal(a.executionResult.admitted, false);
    assert.equal(b.executionResult.admitted, false);
    assert.equal(a.executionResult.cerId, b.executionResult.cerId);
    assert.notEqual(a.executionResult.cerId, incoming.id);
    assert.deepEqual([a.executionResult.replay, b.executionResult.replay].sort(), [false, true]);
    const identity = (await db.query('SELECT * FROM sketch_cer_admission_identities WHERE tenant_id=$1 AND logical_request_key=$2', ['1', p.logicalRequestKey])).rows[0];
    assert.equal(identity.state, 'proposal_recorded');
    assert.equal(identity.admission_fingerprint, p.admissionFingerprint);
    assert.equal(identity.child_task_id, null);
    assert.equal(identity.delegation_id, null);
    assert.equal(identity.execution_fingerprint, null);
    assert.equal(identity.finalized_request_hash, null);
    assert.equal((await db.query('SELECT count(*)::int AS n FROM sketch_cer_admission_events')).rows[0].n, 1);
    const changed = createSketchAdmissionProposalV1({ ...clone(p), target: { ...p.target, siteId: 'changed' } });
    await assert.rejects(routeExecutionRequest(cer(changed), ctx(changed, service)), /sketch_admission_identity_conflict/);
    const p2 = proposal('2');
    const other = await routeExecutionRequest(cer(p2), ctx(p2, service));
    assert.notEqual(other.executionResult.cerId, a.executionResult.cerId);
    const rows = (await db.query('SELECT tenant_id, count(*)::int AS n FROM sketch_cer_admission_identities GROUP BY tenant_id')).rows;
    assert.deepEqual(rows.map(r => [r.tenant_id, r.n]).sort(), [['1', 1], ['2', 1]]);
    const revoked = createStageAService({ db, fixtureOnly: true, authorize: async () => false,
      resolveContext: async () => { throw new Error('must not resolve'); } });
    const p3 = proposal('1', 'revoked-key');
    await assert.rejects(routeExecutionRequest(cer(p3), ctx(p3, revoked)), /unauthorized/);
    assert.equal((await db.query('SELECT count(*)::int AS n FROM sketch_cer_admission_identities')).rows[0].n, 2);
    const p4 = proposal('1', 'commit-unknown-key');
    let commitLost = false;
    const uncertainDb = { async connect() {
      const client = await db.connect();
      return { release: () => client.release(), async query(sql, args) {
        const result = await client.query(sql, args);
        if (sql === 'COMMIT' && !commitLost) { commitLost = true; throw new Error('commit acknowledgement lost'); }
        return result;
      } };
    } };
    await assert.rejects(routeExecutionRequest(cer(p4), ctx(p4, fixtureService(uncertainDb))), /commit acknowledgement lost/);
    const durable = (await db.query('SELECT cer_id FROM sketch_cer_admission_identities WHERE tenant_id=$1 AND logical_request_key=$2', ['1', p4.logicalRequestKey])).rows[0];
    const recovered = await routeExecutionRequest(cer(p4), ctx(p4, service));
    assert.equal(recovered.executionResult.cerId, durable.cer_id);
    assert.equal(recovered.executionResult.replay, true);
    assert.equal((await db.query('SELECT count(*)::int AS n FROM sketch_cer_admission_events WHERE logical_request_key=$1', [p4.logicalRequestKey])).rows[0].n, 1);
    const p5 = proposal('1', 'interrupted-key');
    let interrupted = false;
    const interruptedDb = { async connect() {
      const client = await db.connect();
      return { release: () => client.release(), async query(sql, args) {
        if (!interrupted && sql.includes('INSERT INTO sketch_cer_admission_events')) { interrupted = true; throw new Error('transaction interrupted'); }
        return client.query(sql, args);
      } };
    } };
    await assert.rejects(routeExecutionRequest(cer(p5), ctx(p5, fixtureService(interruptedDb))), /transaction interrupted/);
    assert.equal((await db.query('SELECT count(*)::int AS n FROM sketch_cer_admission_identities WHERE logical_request_key=$1', [p5.logicalRequestKey])).rows[0].n, 0);
    const retry = await routeExecutionRequest(cer(p5), ctx(p5, service));
    assert.equal(retry.executionResult.replay, false);
    assert.equal(retry.executionResult.status, 'proposal_recorded');
    await assert.rejects(db.query('UPDATE sketch_cer_admission_identities SET state=$1 WHERE tenant_id=$2', ['blocked', '1']), /immutable/);
    await assert.rejects(db.query('DELETE FROM sketch_admission_context_snapshots WHERE tenant_id=$1', ['1']), /immutable/);
    // Simulate storage corruption only in the disposable database, then verify
    // replay fails closed rather than returning the old CER identity as sound.
    await db.query('ALTER TABLE sketch_admission_context_snapshots DISABLE TRIGGER sketch_admission_context_snapshots_immutable');
    try {
      await db.query(`UPDATE sketch_admission_context_snapshots SET snapshot=jsonb_set(snapshot,'{target,siteId}','"corrupt"')
        WHERE tenant_id=$1 AND snapshot_hash=$2`, ['1', identity.snapshot_hash]);
    } finally { await db.query('ALTER TABLE sketch_admission_context_snapshots ENABLE TRIGGER sketch_admission_context_snapshots_immutable'); }
    await assert.rejects(routeExecutionRequest(cer(p), ctx(p, service)), /canonicalHash/);
  } finally { await db.end(); }
});
