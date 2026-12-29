'use strict';
// SPEC-SCOUT-P0-003 unit contract: manifest shape, CLI invocation and pause wiring.
const test = require('node:test'), assert = require('node:assert/strict');
const grants = require('../services/scoutResearchOnlyGrant');
const { invocation } = require('../scripts/scout-research-only/run.cjs');

const H = 'a'.repeat(64);
function manifest() {
  return { version: 2, kind: 'scout_research_only', approvalRef: 'synthetic-ref', tenantId: '10', programId: 'p', missionId: 'm',
    programHash: H, sourceHash: H, researchMissionId: 'mission_anchor_facility_research_' + 'c'.repeat(20), researchMissionHash: H, fingerprint: H, expectedRevision: 'b'.repeat(40), quarantineDecisionHash: H, recoveryControlHash: H,
    operator: { id: '71', role: 'admin', accountClientId: 10, sessionHash: H },
    authorizationEvidence: { kind: 'admin_session_approval', statement: 'Approved.' }, maxCycles: 8, dailyGoogleUsdMicros: 5000000,
    notBefore: '2026-10-28T00:00:00.000Z', expiresAt: '2026-10-29T00:00:00.000Z',
    permissions: { discovery: true, enrichment: false, verification: false, preparation: false, outbound: false }, providers: ['google_places'] };
}

test('only the exact research-only manifest validates', () => {
  assert.equal(grants.validateManifest(manifest()).maxCycles, 8);
  for (const mutate of [m => { m.maxCycles = 9; }, m => { m.maxCycles = 7; }, m => { m.dailyGoogleUsdMicros = 5000001; },
    m => { m.permissions.preparation = true; }, m => { m.permissions.outbound = true; }, m => { m.permissions.verification = true; },
    m => { m.permissions.discovery = false; }, m => { m.providers.push('prospeo'); }, m => { m.tenantId = '13'; },
    m => { m.operator.role = 'manager'; }, m => { m.authorizationEvidence.kind = 'cli'; }, m => { m.extra = true; },
    m => { m.expiresAt = '2026-11-05T00:00:01.000Z'; }, m => { m.expiresAt = m.notBefore; }, m => { m.expectedRevision = 'x'; },
    m => { m.version = 1; }, m => { m.researchMissionId = 'synthetic-anchor-mission'; }, m => { m.researchMissionHash = 'x'; },
    m => { delete m.researchMissionId; }])
  { const m = manifest(); mutate(m); assert.throws(() => grants.validateManifest(m), { code: 'research_only_manifest_invalid' }); }
});

test('scheduler branch is default-off and needs the closed environment', () => {
  assert.equal(grants.schedulerEnabled({}), false);
  const env = { SCOUT_RESEARCH_ONLY_GRANTS_ENABLED: 'true', ANCHOR_EMAIL_RECOVERY_MAINTENANCE: 'true', ANCHOR_RESEARCH_PROVIDERS_PAUSED: 'true',
    ANCHOR_GOVERNED_OUTBOUND_ENABLED: 'false', SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED: 'true', RAILWAY_GIT_COMMIT_SHA: 'b'.repeat(40) };
  assert.doesNotThrow(() => grants.assertEnvironment(grants.validateManifest(manifest()), env));
  for (const [key, value] of [['ANCHOR_GOVERNED_OUTBOUND_ENABLED', 'true'], ['ANCHOR_RESEARCH_PROVIDERS_PAUSED', 'false'],
    ['ANCHOR_EMAIL_RECOVERY_MANIFEST_ID', 'x'], ['SCOUT_RESEARCH_ONLY_GRANTS_ENABLED', 'false'], ['RAILWAY_GIT_COMMIT_SHA', 'c'.repeat(40)]])
    assert.throws(() => grants.assertEnvironment(grants.validateManifest(manifest()), { ...env, [key]: value }));
});

test('policy-version grants survive routine deployments and fail closed on policy changes', () => {
  const current = { ...manifest(), authorizationPolicyVersion: grants.RESEARCH_AUTHORIZATION_POLICY_VERSION };
  delete current.expectedRevision;
  grants.validateManifest(current);
  const env = { SCOUT_RESEARCH_ONLY_GRANTS_ENABLED: 'true', ANCHOR_EMAIL_RECOVERY_MAINTENANCE: 'true', ANCHOR_RESEARCH_PROVIDERS_PAUSED: 'true',
    ANCHOR_GOVERNED_OUTBOUND_ENABLED: 'false', SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED: 'true' };
  assert.doesNotThrow(() => grants.assertEnvironment(current, env));
  assert.doesNotThrow(() => grants.assertEnvironment(current, { ...env, RENDER_GIT_COMMIT: 'c'.repeat(40) }));
  assert.doesNotThrow(() => grants.assertEnvironment(current, { ...env, RAILWAY_GIT_COMMIT_SHA: 'd'.repeat(40) }));
  assert.deepEqual(grants.revisionStatus(current, env), {
    pinned: grants.RESEARCH_AUTHORIZATION_POLICY_VERSION, deployed: grants.RESEARCH_AUTHORIZATION_POLICY_VERSION, matches: true, legacy: false });
  const stale = { ...current, authorizationPolicyVersion: 'scout-research-authorization-v0' };
  assert.throws(() => grants.assertEnvironment(stale, env), { code: 'research_only_authorization_policy_mismatch' });
  assert.throws(() => grants.validateManifest({ ...current, expectedRevision: 'b'.repeat(40) }), { code: 'research_only_manifest_invalid' });
});

test('standing authority is objective-bound, bounded, and leaves v1 records valid', () => {
  const v1 = { ...manifest(), authorizationPolicyVersion: 'scout-research-authorization-v1' };
  delete v1.expectedRevision;
  assert.equal(grants.validateManifest(v1).authorizationPolicyVersion, 'scout-research-authorization-v1');
  const v2 = { ...v1, authorizationPolicyVersion: 'scout-research-authorization-v2',
    objectiveBinding: 'grant_mission_deterministic_v1' };
  assert.equal(grants.validateManifest(v2).objectiveBinding, v2.objectiveBinding);
  for (const change of [m => { delete m.objectiveBinding; }, m => { m.objectiveBinding = 'another_objective'; },
    m => { m.maxCycles = 9; }, m => { m.dailyGoogleUsdMicros = 5000001; },
    m => { m.permissions.outbound = true; }]) {
    const bad = structuredClone(v2); change(bad);
    assert.throws(() => grants.validateManifest(bad), { code: 'research_only_manifest_invalid' });
  }
});

test('outside a claimed cycle nothing is allowed and no meter exists', () => {
  assert.equal(grants.allowsResearchOnlyProvider('research', '10'), false);
  assert.equal(grants.allowsResearchOnlyProvider('google_places', '10'), false);
  assert.equal(grants.googleMeter(), null);
  assert.throws(() => grants.assertResearchOnlyScope('10'), { code: 'research_only_scope_required' });
  const pause = require('../utils/anchorResearchProviderPause');
  assert.equal(pause.isResearchProviderControlError({ code: grants.SPEND_CODE }), true, 'meter refusals stop the whole ramp');
});

test('CLI only inspects or revokes, and revoke needs an exact confirmation', () => {
  assert.deepEqual(invocation(['--inspect']), { mode: 'inspect', grantId: undefined });
  assert.equal(invocation(['--revoke', H, '--approval-ref', 'close-1', '--confirm', H]).mode, 'revoke');
  for (const args of [['--install'], ['--revoke', H, '--approval-ref', 'close-1', '--confirm', 'b'.repeat(64)], ['--revoke', H],
    ['--inspect', 'not-a-hash'], ['--execute']]) assert.throws(() => invocation(args), { code: 'research_only_explicit_invocation_required' });
});

test('the research mission is the approved facility-buyer targeting and never outbound-eligible', () => {
  const missions = require('../services/scoutResearchMission');
  const predecessor = { id: 'mission_anchor_oct3', client_id: 10, stage: 'discover', status: 'active', objective: 'Anchor acquisition',
    target_segment: 'commercial_cleaning_buyers', payload: { constraints: [], structuredMission: { immutable: true,
      market: { segment: 'commercial_cleaning_buyers', eligibleSubsegments: ['realtor', 'str_manager', 'property_manager'] },
      geography: { region: 'Manchester NH', cities: ['Manchester'] } } } };
  const a = missions.buildResearchMission(predecessor, '2026-10-28T12:00:00.000Z');
  const b = missions.buildResearchMission(predecessor, '2026-10-28T12:00:00.000Z');
  assert.deepEqual(a, b, 'deterministic for one staging time');
  assert.match(a.id, missions.ID);
  assert.equal(a.researchOnly, true); assert.equal(a.outboundEligible, false);
  assert.deepEqual(a.structuredMission.market.eligibleSubsegments, ['managed_facilities', 'restaurant_foh']);
  assert.equal(a.structuredMission.geography.cities.length, 8);
  assert.equal(a.predecessorMissionId, predecessor.id);
  const { facilityBuyerSuccessorMission } = require('../scripts/activateAnchorFacilityBuyerMission');
  assert.equal(missions.targetingHash(a), missions.targetingHash(facilityBuyerSuccessorMission(predecessor)),
    'same targeting as the approved successor, so it can be reconciled into it later');
  assert.notEqual(missions.targetingHash(a), missions.targetingHash(predecessor.payload));
  assert.notEqual(a.id, facilityBuyerSuccessorMission(predecessor).id, 'never the successor mission row itself');
  assert.throws(() => missions.buildResearchMission(predecessor, 'not-a-time'), { code: 'research_mission_invalid' });
});

test('CLI reconciliation needs an exact plan hash', () => {
  const id = 'mission_anchor_facility_research_' + 'c'.repeat(20);
  assert.equal(invocation(['--reconcile-plan', id]).mode, 'reconcile-plan');
  assert.equal(invocation(['--reconcile-apply', id, '--approval-ref', 'r-1', '--confirm', H]).mode, 'reconcile-apply');
  for (const args of [['--reconcile-apply', id], ['--reconcile-apply', id, '--approval-ref', 'r-1', '--confirm', 'x'], ['--reconcile-plan', 'mission_x']])
    assert.throws(() => invocation(args), { code: 'research_only_explicit_invocation_required' });
});

test('database failures are reported with a safe class, not the generic stop', () => {
  const { errorLine } = require('../scripts/scout-research-only/run.cjs');
  assert.equal(errorLine({ code: 'research_reconcile_plan_changed' }), 'research_reconcile_plan_changed');
  assert.equal(errorLine(Object.assign(new Error('invalid input syntax for type bigint: "secret-value"'), { code: '22P02', table: 'scout_research_candidates', column: 'reconciled_queue_id' })),
    'research_only_stopped pg=22P02 table=scout_research_candidates column=reconciled_queue_id');
  assert.equal(errorLine(new TypeError('x y z')), 'research_only_stopped error=TypeError');
  assert.doesNotMatch(errorLine(Object.assign(new Error('secret-value'), { code: '23505', constraint: 'a b' })), /secret|a b/);
});

test('published research yield is reconciled to grant and cycle scoped durable rows', async () => {
  const { readDurableRetainedCount, reconcileDurableYield } = require('../services/scoutResearchOnlyCycle')._test;
  const claim = { grantId: H, cycleNumber: 2 };
  const pool = { query: async (sql, params) => {
    assert.match(sql, /FROM scout_research_candidates/);
    assert.match(sql, /tenant_id=\$1 AND grant_id=\$2 AND cycle_number=\$3/);
    assert.deepEqual(params, ['10', H, 2]);
    return { rows: [{ retained: 0 }] };
  } };
  const count = await readDurableRetainedCount(pool, claim);
  const result = { retainedCandidates: 8, netNewRetained: 8,
    scorecard: { newlyRetained: 8, netNewQualified: 8, costPerNetNewQualifiedUsdMicros: 48750 } };
  reconcileDurableYield(result, count, 390000);
  assert.deepEqual(result, { retainedCandidates: 0, netNewRetained: 0,
    scorecard: { newlyRetained: 0, netNewQualified: 0, costPerNetNewQualifiedUsdMicros: null } });
});

test('operator startup permits only an absent Scout lock with workers disabled', () => {
  const { allowsMissingScoutLock } = require('../scripts/database/runtime-operations.cjs');
  const env = { PF_DB_RUNTIME_ROLE: 'pulseforge_runtime', PF_DISABLE_BACKGROUND_WORKERS: '1' };
  const lock = 'pf_runtime_lock_quarantine(text)';
  assert.equal(allowsMissingScoutLock([lock], env), true);
  for (const other of [undefined, {}, { ...env, PF_DISABLE_BACKGROUND_WORKERS: '0' },
    { ...env, PF_DB_RUNTIME_ROLE: 'owner' }, { ...env, PF_PREPARED_RUNTIME_SCHEMA: '1' },
    { ...env, PF_PREPARED_RUNTIME_SCHEMA: 'unexpected' }]) {
    assert.equal(allowsMissingScoutLock([lock], other), false);
  }
  for (const missing of [[], ['other'], [lock, 'other']]) {
    assert.equal(allowsMissingScoutLock(missing, env), false);
  }
});

test('Scout cannot use a missing, untrusted or unsuccessful quarantine lock', async () => {
  const { lockResearchQuarantine } = require('../scripts/database/runtime-operations.cjs');
  let calls = 0;
  const fixture = (valid, locked) => ({ async query(sql, params) {
    if (sql.includes('FROM pg_class')) return { rows: [] };
    if (sql.includes('FROM pg_proc')) {
      if (params[0].includes('emmett_autosend')) return { rows: [] };
      if (params[0] === 'public.pf_runtime_lock_quarantine(text)') {
        return { rows: valid == null ? [] : [{ oid: 1, valid }] };
      }
      return { rows: [{ oid: 2, valid: true }] };
    }
    assert.equal(sql, 'SELECT public.pf_runtime_lock_quarantine($1) AS locked');
    assert.deepEqual(params, ['a'.repeat(64)]);
    calls++;
    return { rows: [{ locked }] };
  } });
  const attempt = (valid, locked) => lockResearchQuarantine(fixture(valid, locked), 'a'.repeat(64));
  assert.equal(await attempt(null, true), false);
  await assert.rejects(attempt(false, true), /Untrusted runtime operation/);
  assert.equal(calls, 0);
  assert.equal(await attempt(true, false), false);
  assert.equal(await attempt(true, true), true);
  assert.equal(calls, 2);
});
