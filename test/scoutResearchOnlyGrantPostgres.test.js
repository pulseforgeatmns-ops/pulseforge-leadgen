'use strict';
// SPEC-SCOUT-P0-003: governed research-only activation on disposable PostgreSQL.
// Real recovery/quarantine schema, a still-pending prepared envelope item, real
// native Scout discovery (PlacesProvider -> utils/placesApi), synthetic HTTP.
const deny = require('./helpers/denyExternalProviders.cjs');
const fs = require('node:fs'), path = require('node:path');
const test = require('node:test'), assert = require('node:assert/strict');
const { startResearchOnlyHarness, placesFetch, ENV, ADMIN_ID, OWNED_DOMAIN } = require('./helpers/scoutResearchOnlyFixture');
const { releaseNextResearchCycle } = require('./helpers/releaseResearchCycle');

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const quiet = { log() {}, warn() {}, error() {} };
const iso = ms => new Date(Math.floor((Date.now() + ms) / 1000) * 1000).toISOString();

// Each part gets its own disposable database. Tenant-wide durable search memory
// is permanent by design, so a fresh database is the only fresh search plan.
test('governed research-only activation (Tenant 10)', { timeout: 600000 }, t => run(t, 'governance'));
test('research mission isolation, ownership, non-admission and reconciliation', { timeout: 600000 }, t => run(t, 'research_mission'));
test('objective-bound research cycles: halt, ownership and hard cumulative caps at the reservation boundary (P0-006 review B1/B2)', { timeout: 600000 }, t => run(t, 'objective_caps'));
test('Scout admission integration: two Max-owned PostgreSQL cycles', { timeout: 600000 }, t => run(t, 'admission'));
test('Scout admission recovery: uncertain reader and report publication', { timeout: 600000 }, t => run(t, 'admission_recovery'));
test('Scout cross-channel identity and facility safety on PostgreSQL', { timeout: 600000 }, t => run(t, 'field_identity'));

async function run(t, part) {
  const h = await startResearchOnlyHarness(); t.after(() => h.close());
  const { pool } = h;
  const grants = require('../services/scoutResearchOnlyGrant');
  const missions = require('../services/scoutResearchMission');
  const { runMaxOutboundControlLoop, _test: { loadSource } } = require('../services/maxOutboundControlLoop');
  const placesApi = require('../utils/placesApi');
  const { withPlacesContext } = require('../utils/placesCostAttribution');
  const pause = require('../utils/anchorResearchProviderPause');
  const recovery = require('../services/anchorEmailRecovery');
  const { hash } = require('../services/scoutBoundedAcquisitionBudget');
  // A fresh database is a fresh plan; drop the process-local Places cache too.
  require('../utils/placesQueryCache').clearPlacesQueryCache();
  const places = placesFetch(); globalThis.fetch = places.fetchImpl;
  let approvals = 0;
  let current = { programId: 'synthetic-anchor-research-program', missionId: 'synthetic-anchor-research-mission' };
  let research = null;
  // The separately approved research mission (facility-buyer ICP) for the
  // current program. Never written to acquisition_missions.
  async function stageResearch(approvalRef = `synthetic-research-mission-${++approvals}`) {
    const preview = await missions.previewResearchMission(pool, { approvalRef }, h.actor);
    assert.deepEqual(preview.blockers, []);
    const installed = await missions.installResearchMission(pool, { approvalRef, mission: preview.mission, missionHash: preview.missionHash }, h.actor);
    research = { ...installed, preview };
    return research;
  }
  const retained = () => count('SELECT count(*)::int n FROM scout_research_candidates');
  const crm = async () => ({ queue: await count('SELECT count(*)::int n FROM scout_unenriched'),
    companies: await count('SELECT count(*)::int n FROM companies'), prospects: await count('SELECT count(*)::int n FROM prospects') });

  const count = async (sql, values = []) => (await pool.query(sql, values)).rows[0].n;
  async function history() {
    const out = {};
    for (const table of ['anchor_email_recovery_control', 'anchor_email_quarantines', 'anchor_email_recovery_reservations',
      'anchor_scoped_resume_grants', 'acquisition_outbound_items', 'acquisition_outbound_envelopes',
      'acquisition_mission_outbound_executions', 'acquisition_mission_contributions', 'acquisition_missions', 'api_spend_policies'])
      out[table] = (await pool.query(`SELECT to_jsonb(x) AS row FROM ${table} x ORDER BY to_jsonb(x)::text`)).rows;
    out.programs = (await pool.query(`SELECT to_jsonb(x)-'last_tick_at'-'last_error' AS row FROM acquisition_outbound_programs x ORDER BY id`)).rows;
    return out;
  }
  async function install({ expiresIn = 86400000, actor = h.actor, mutate, blockers = [], standingAuthorization = false,
    statement = 'Synthetic operator approval for research-only Scout discovery.' } = {}) {
    const preview = await grants.previewResearchOnlyGrant(pool, { approvalRef: `synthetic-research-only-${++approvals}`,
      expiresAt: iso(expiresIn), statement,
      researchMissionId: research.missionId, ...(standingAuthorization ? { standingAuthorization: true } : {}) }, actor);
    assert.deepEqual(preview.blockers, blockers); assert.equal(preview.previewOnly, true);
    const manifest = structuredClone(preview.manifest); if (mutate) mutate(manifest);
    const result = await grants.installResearchOnlyGrant(pool, { manifest, manifestHash: mutate ? hash(manifest) : preview.manifestHash }, actor);
    assert.equal(result.installed, true);
    return { ...result, manifest };
  }
  async function revokeOpen() {
    for (const row of (await pool.query('SELECT grant_id FROM scout_research_only_grants WHERE revoked_at IS NULL')).rows)
      await grants.revokeResearchOnlyGrant(pool, { grantId: row.grant_id, approvalReference: 'synthetic-close' }, { kind: 'operator_cli' });
  }
  const cycle = (id, extra = {}) => runMaxOutboundControlLoop({ pool, tenantId: '10', cycleId: id, logger: quiet,
    runPreparationRefill: async () => assert.fail('preparation must never run'), ...extra });
  async function claimDirect(cycleId, extra = {}) {
    const program = (await pool.query('SELECT * FROM acquisition_outbound_programs WHERE id=$1', [current.programId])).rows[0];
    return grants.claimResearchCycle(pool, { program, source: await loadSource(pool, program, '10'), cycleId, ...extra });
  }
  const openCycles = () => count(`SELECT count(*)::int n FROM scout_research_only_cycles c
    JOIN scout_research_only_grants g USING(grant_id) WHERE g.revoked_at IS NULL`);
  async function scenario(name, fn) {
    await t.test(name, async () => {
      const before = await history();
      try { await fn(); } finally { await revokeOpen(); }
      assert.deepEqual(await history(), before, 'quarantine, envelope, items, missions, programs and shared policy never change');
      for (const [key, value] of Object.entries(ENV)) assert.equal(process.env[key], value, `${key} unchanged`);
      assert.equal(deny.attempts(), 0, 'no real external transport');
    });
  }

  // Shared provider authority (used by Babrun and every other tenant) is a
  // policy row research-only never touches; it is in every history snapshot.
  await pool.query(`INSERT INTO api_spend_policies(provider,daily_request_limit,monthly_request_limit,daily_usd_limit,monthly_usd_limit,paused,updated_by)
    VALUES('google_places',NULL,NULL,50,500,false,'operator')`);
  const { ensureApiUsageSchema } = require('../utils/apiSpendControl');
  await ensureApiUsageSchema(pool);
  assert.equal(await count("SELECT count(*)::int n FROM acquisition_outbound_items WHERE tenant_id='10' AND status='pending'"), 1,
    'fixture mirrors production: prepared envelope not drained');
  assert.equal(await count("SELECT count(*)::int n FROM anchor_email_quarantines WHERE tenant_id='10'"), 1);

  if (part === 'governance') {
  await scenario('without a grant the existing recovery halt is unchanged and no provider is called', async () => {
    const calls = places.calls.length;
    assert.equal((await cycle('no-grant')).halted, 'anchor_recovery_separate_preparation_approval_required');
    assert.equal(places.calls.length, calls);
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_only_cycles'), 0);
  });

  await scenario('the research mission is separately approved, immutable, facility-buyer only and outside the outbound mission', async () => {
    const outbound = (await pool.query('SELECT * FROM acquisition_outbound_programs WHERE id=$1', [current.programId])).rows[0];
    const readonly = { async connect() { const db = await pool.connect(); return { release: db.release.bind(db),
      query(sql, values) { assert.match(typeof sql === 'string' ? sql : sql.text, /^\s*(SELECT|BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY|SET LOCAL|COMMIT|ROLLBACK)/); return db.query(sql, values); } }; } };
    const preview = await missions.previewResearchMission(readonly, { approvalRef: 'synthetic-research-mission-preview' }, h.actor);
    assert.deepEqual(preview.eligibleSubsegments, ['managed_facilities', 'restaurant_foh']);
    assert.deepEqual(preview.cities, ['Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack']);
    assert.equal(preview.mission.researchOnly, true); assert.equal(preview.mission.outboundEligible, false);
    assert.equal(preview.predecessorMissionId, outbound.source_mission_id);
    // Install needs the admin's live session and the exact previewed document.
    const input = { approvalRef: 'synthetic-research-mission-1', mission: preview.mission, missionHash: preview.missionHash };
    await assert.rejects(missions.installResearchMission(pool, { ...input, missionHash: '0'.repeat(64) }, h.actor), { code: 'research_mission_exact_confirmation_required' });
    const widened = structuredClone(preview.mission); widened.structuredMission.market.eligibleSubsegments.push('realtor');
    await assert.rejects(missions.installResearchMission(pool, { ...input, mission: widened, missionHash: hash(widened) }, h.actor), { code: 'research_mission_changed' });
    await assert.rejects(missions.installResearchMission(pool, input, { ...h.actor, sessionId: 'other-session' }));
    await assert.rejects(missions.installResearchMission(pool, input, { ...h.actor, role: 'manager' }), { code: 'research_mission_operator_invalid' });
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_missions'), 0);
    // Install the exact previewed document. Do not re-preview via stageResearch:
    // createdAt is truncated to the second, so a second-boundary tick between
    // previews would change the mission hash and false-conflict the replay.
    const staged = await missions.installResearchMission(pool, input, h.actor);
    research = { ...staged, preview };
    assert.equal(staged.installed, true);
    assert.equal((await missions.installResearchMission(pool, input, h.actor)).idempotent, true);
    // Never an acquisition mission; the outbound program still points at the old mission.
    assert.equal(await count('SELECT count(*)::int n FROM acquisition_missions WHERE id=$1', [staged.missionId]), 0);
    assert.equal((await pool.query('SELECT source_mission_id FROM acquisition_outbound_programs WHERE id=$1', [current.programId])).rows[0].source_mission_id, outbound.source_mission_id);
    await assert.rejects(pool.query("UPDATE scout_research_missions SET payload=payload || '{\"outboundEligible\":true}'::jsonb"), /permanent/);
    await assert.rejects(pool.query('DELETE FROM scout_research_missions'), /permanent/);
    // The successor activation guard is untouched: still refuses while the envelope is pending.
    const { apply } = require('../scripts/activateAnchorInventoryCapacityMission');
    const { facilityBuyerSuccessorMission } = require('../scripts/activateAnchorFacilityBuyerMission');
    await assert.rejects(apply(pool, facilityBuyerSuccessorMission), /prepared_envelope_not_drained:1/);
  });

  await scenario('preview is read-only and never installs', async () => {
    const readonly = { async connect() { const db = await pool.connect(); return { release: db.release.bind(db),
      query(sql, values) { assert.match(typeof sql === 'string' ? sql : sql.text, /^\s*(SELECT|BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY|SET LOCAL|COMMIT|ROLLBACK)/); return db.query(sql, values); } }; } };
    const preview = await grants.previewResearchOnlyGrant(readonly, { approvalRef: 'synthetic-preview-only', expiresAt: iso(3600000),
      statement: 'Preview only.', researchMissionId: research.missionId }, h.actor);
    assert.equal(preview.installable, true);
    assert.deepEqual(preview.manifest.permissions, { discovery: true, enrichment: false, verification: false, preparation: false, outbound: false });
    assert.equal(preview.manifest.maxCycles, 8); assert.equal(preview.manifest.dailyGoogleUsdMicros, 5000000);
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_only_grants'), 0);
  });

  await scenario('research-only discovery runs with the quarantined email unresolved; preparation and sending stay blocked', async () => {
    const grant = await install();
    const before = places.calls.length, crmBefore = await crm();
    process.env.ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED = 'false';
    let result;
    try { result = await cycle('research-1'); }
    finally { process.env.ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED = 'true'; }
    assert.equal(result.researchOnly.status, 'completed', JSON.stringify(result.researchOnly));
    assert.equal(result.researchOnly.cycleNumber, 1); assert.equal(result.researchOnly.cyclesRemaining, 7);
    assert.ok(result.researchOnly.retainedCandidates > 0, 'research candidates retained');
    assert.equal(result.researchOnly.researchMissionId, research.missionId);
    assert.equal(result.preparedAdded, 0); assert.equal(result.sent, 0);
    const calls = places.calls.slice(before);
    assert.equal(calls.filter(c => c.path.endsWith('/textsearch/json')).length, 1, 'one new page per cycle');
    const spend = (await pool.query('SELECT state,api_usage_id FROM scout_research_google_spend WHERE grant_id=$1', [grant.grantId])).rows;
    assert.equal(spend.length, calls.length, 'every HTTP attempt has its own durable Tenant 10 debit');
    assert.ok(spend.every(row => row.state === 'ok' && row.api_usage_id), 'each linked to one shared meter event');
    assert.equal(await count("SELECT count(*)::int n FROM api_usage_events WHERE provider='google_places'"), calls.length);
    assert.deepEqual(await crm(), crmBefore, 'nothing reaches the enrichment queue, companies or prospects');
    assert.equal(await retained(), result.researchOnly.retainedCandidates);
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_candidates WHERE research_mission_id<>$1', [research.missionId]), 0);
    // The recovery guard still refuses preparation admission and outbound.
    assert.equal((await recovery.loadRecoveryState(pool)).mode, 'maintenance');
    const db = await pool.connect();
    try {
      await db.query('BEGIN');
      const item = (await db.query("SELECT * FROM acquisition_outbound_items WHERE status='pending'")).rows[0];
      const program = (await db.query('SELECT p.* FROM acquisition_outbound_programs p JOIN acquisition_outbound_envelopes e ON e.program_id=p.id WHERE e.id=$1', [item.envelope_id])).rows[0];
      await assert.rejects(recovery.assertRecoveryAdmission(db, { program, item, stage: 'preparation' }), { code: 'anchor_recovery_maintenance' });
      await assert.rejects(recovery.assertRecoveryLeaf(db, { channel: 'email' }), { code: 'anchor_recovery_maintenance' });
    } finally { await db.query('ROLLBACK'); db.release(); }
    // A retried/restarted scheduler run with the same id never executes twice.
    const replayCalls = places.calls.length;
    assert.equal((await cycle('research-1')).halted, 'research_only_cycle_already_claimed');
    assert.equal(places.calls.length, replayCalls);
    const receipt = await grants.inspectResearchOnlyGrant(pool, grant.grantId);
    assert.equal(receipt.cyclesConsumed, 1); assert.equal(receipt.reservedUsdMicros, result.researchOnly.googleReservedUsdMicros);
    assert.ok(!JSON.stringify(receipt).includes('execution_token'));
  });

  await scenario('durable memory: later cycles never repurchase a searched query or a detailed place', async () => {
    const grant = await install();
    const before = places.calls.length;
    for (let i = 1; i <= 3; i++) {
      if (i > 1) await releaseNextResearchCycle(pool, h.actor, grant.grantId, `synthetic-memory-release-${i}`);
      assert.equal((await cycle(`memory-${i}`)).researchOnly?.status, 'completed');
    }
    const searches = places.calls.filter(c => c.path.endsWith('/textsearch/json')).map(c => c.query);
    const details = places.calls.filter(c => c.path.endsWith('/details/json')).map(c => c.placeId);
    assert.equal(new Set(searches).size, searches.length, 'no text search query is bought twice');
    assert.equal(new Set(details).size, details.length, 'no place detail is bought twice');
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_google_spend WHERE grant_id=$1', [grant.grantId]), places.calls.length - before);
  });

  for (const [name, key, value, code] of [
    ['research-provider pause lowered', 'ANCHOR_RESEARCH_PROVIDERS_PAUSED', 'false', 'research_only_closed_environment_required'],
    ['sending enabled', 'ANCHOR_GOVERNED_OUTBOUND_ENABLED', 'true', 'research_only_closed_environment_required'],
    ['durable discovery memory off', 'SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED', 'false', 'research_only_discovery_memory_required'],
    ['different deployed revision', 'RAILWAY_GIT_COMMIT_SHA', 'c'.repeat(40), 'research_only_revision_mismatch'],
    ['recovery kill switch lowered', 'ANCHOR_EMAIL_RECOVERY_MAINTENANCE', 'false', null],
    ['scoped resume activated', 'ANCHOR_EMAIL_SCOPED_RESUME_ID', 'synthetic-other', null],
  ]) await scenario(`${name} rejects the grant without a cycle or provider call`, async () => {
    await install({ mutate: name === 'different deployed revision' ? m => {
      m.expectedRevision = ENV.RAILWAY_GIT_COMMIT_SHA; delete m.authorizationPolicyVersion;
    } : undefined });
    const saved = process.env[key], before = places.calls.length;
    process.env[key] = value;
    try {
      const result = await cycle(`env-${key}`);
      if (code) assert.equal(result.halted, code); else assert.ok(result.halted, 'the existing recovery halt applies');
      assert.notEqual(result.researchOnly?.status, 'completed');
    } finally { saved === undefined ? delete process.env[key] : process.env[key] = saved; }
    assert.equal(places.calls.length, before);
    assert.equal(await openCycles(), 0);
  });

  await scenario('flag off: deploying the code changes nothing', async () => {
    await install();
    process.env.SCOUT_RESEARCH_ONLY_GRANTS_ENABLED = 'false';
    try { assert.equal((await cycle('flag-off')).halted, 'anchor_recovery_separate_preparation_approval_required'); }
    finally { process.env.SCOUT_RESEARCH_ONLY_GRANTS_ENABLED = 'true'; }
    assert.equal(await openCycles(), 0);
  });

  await scenario('install refuses widened, tampered or foreign approvals', async () => {
    for (const mutate of [m => { m.permissions.preparation = true; }, m => { m.permissions.outbound = true; }, m => { m.permissions.enrichment = true; },
      m => { m.maxCycles = 9; }, m => { m.dailyGoogleUsdMicros = 5000001; }, m => { m.providers = ['google_places', 'prospeo']; },
      m => { m.tenantId = '13'; }, m => { m.expiresAt = iso(8 * 86400000); }, m => { m.programHash = '0'.repeat(64); },
      m => { m.quarantineDecisionHash = '0'.repeat(64); }, m => { m.operator.id = '72'; }])
      await assert.rejects(install({ mutate }));
    const preview = await grants.previewResearchOnlyGrant(pool, { approvalRef: 'synthetic-confirm', expiresAt: iso(3600000), statement: 'x',
      researchMissionId: research.missionId }, h.actor);
    const input = { manifest: preview.manifest, manifestHash: preview.manifestHash };
    await assert.rejects(grants.installResearchOnlyGrant(pool, { ...input, manifestHash: '0'.repeat(64) }, h.actor),
      { code: 'research_only_exact_confirmation_required' });
    await assert.rejects(grants.installResearchOnlyGrant(pool, input, { ...h.actor, sessionId: 'other-session' }), { code: 'research_only_operator_invalid' });
    await assert.rejects(grants.installResearchOnlyGrant(pool, input, { ...h.actor, role: 'manager' }), { code: 'research_only_operator_invalid' });
    await pool.query(`UPDATE "session" SET expire='2000-01-01' WHERE sid=$1`, [h.actor.sessionId]);
    try { await assert.rejects(grants.installResearchOnlyGrant(pool, input, h.actor)); }
    finally { await pool.query(`UPDATE "session" SET expire='2099-01-01' WHERE sid=$1`, [h.actor.sessionId]); }
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_only_grants WHERE revoked_at IS NULL'), 0);
  });

  await scenario('a second open grant is refused; grant and ledger rows cannot be edited or deleted', async () => {
    const grant = await install();
    await assert.rejects(install({ blockers: ['research_only_other_grant_open'] }), { code: 'research_only_other_grant_open' });
    await assert.rejects(pool.query('UPDATE scout_research_only_grants SET daily_google_usd_micros=4999999 WHERE grant_id=$1', [grant.grantId]), /permanent/);
    await assert.rejects(pool.query('DELETE FROM scout_research_only_grants'), /permanent/);
    await assert.rejects(pool.query('DELETE FROM scout_research_google_spend'), /permanent/);
    await assert.rejects(pool.query('UPDATE scout_research_google_spend SET reserved_usd_micros=1'), /permanent/);
  });

  await scenario('mismatched program, mission, control or operator state rejects the next cycle', async () => {
    await install();
    await pool.query('UPDATE users SET active=false WHERE id=$1', [ADMIN_ID]);
    try { assert.equal((await cycle('deactivated-admin')).halted, 'research_only_operator_invalid'); }
    finally { await pool.query('UPDATE users SET active=true WHERE id=$1', [ADMIN_ID]); }
    const policy = (await pool.query('SELECT policy FROM acquisition_outbound_programs WHERE id=$1', [current.programId])).rows[0].policy;
    await pool.query('UPDATE acquisition_outbound_programs SET policy=$2 WHERE id=$1', [current.programId, { ...policy, dailyCap: 6 }]);
    try { assert.equal((await cycle('program-changed')).halted, 'research_only_program_changed'); }
    finally { await pool.query('UPDATE acquisition_outbound_programs SET policy=$2 WHERE id=$1', [current.programId, policy]); }
    const mission = (await pool.query('SELECT payload FROM acquisition_missions WHERE id=$1', [current.missionId])).rows[0].payload;
    const widened = structuredClone(mission); widened.structuredMission.geography.cities.push('Nashua');
    await pool.query('UPDATE acquisition_missions SET payload=$2 WHERE id=$1', [current.missionId, widened]);
    try { assert.equal((await cycle('mission-changed')).halted, 'research_only_mission_changed'); }
    finally { await pool.query('UPDATE acquisition_missions SET payload=$2 WHERE id=$1', [current.missionId, mission]); }
    assert.equal(await openCycles(), 0);
    assert.equal((await cycle('restored')).researchOnly?.status, 'completed', 'restoring the exact pinned state is accepted');
  });

  await scenario('an expired grant cannot run a cycle', async () => {
    await install({ expiresIn: 2500 });
    await sleep(3000);
    assert.equal((await cycle('expired')).halted, 'research_only_grant_window_inactive');
    assert.equal((await grants.inspectResearchOnlyGrant(pool)).status, 'expired');
    assert.equal(await openCycles(), 0);
  });

  // Outside any history snapshot: a newer outbound program, with its own
  // separately approved research mission (same facility-buyer targeting).
  current = await h.approveProgram();
  await stageResearch();
  await scenario('durable memory is tenant-wide: a newly approved research mission never rebuys a searched query', async () => {
    await install();
    const before = places.calls.length;
    const result = await cycle('same-geography-new-mission');
    assert.equal(result.researchOnly.status, 'completed');
    assert.equal(places.calls.slice(before).filter(c => c.path.endsWith('/textsearch/json')
      && places.calls.slice(0, before).some(o => o.query === c.query)).length, 0, 'no previously bought query is bought again');
  });

  await scenario('eight cycles is a hard cap, including concurrent claims and restarts', async () => {
    const grant = await install();
    // Concurrent workers: exactly one claim wins, the rest are refused.
    const racing = await Promise.allSettled(Array.from({ length: 6 }, (_, i) => claimDirect(`race-${i}`)));
    assert.equal(racing.filter(r => r.status === 'fulfilled').length, 1);
    for (const r of racing.filter(r => r.status === 'rejected'))
      assert.ok(r.reason.code === 'research_only_cycle_in_progress' || /lock/i.test(r.reason.message), r.reason.message);
    await grants.finishResearchCycle(pool, racing.find(r => r.status === 'fulfilled').value, { completed: false, result: { reason: 'synthetic_crash' } });
    // Restart: a claimed cycle whose worker died is abandoned after its lease,
    // stays consumed, and its token can no longer reserve Google spend.
    await releaseNextResearchCycle(pool, h.actor, grant.grantId, 'synthetic-orphan-release-2');
    const orphan = await claimDirect('orphan', { leaseMs: 400 });
    await assert.rejects(claimDirect('too-soon'), { code: 'research_only_cycle_in_progress' });
    await sleep(700);
    await assert.rejects(grants.runInResearchScope(orphan, () => grants.googleMeter().reserve({ endpoint: 'text_search', tenantId: '10' }), pool),
      { code: grants.SPEND_CODE });
    const results = [];
    for (let i = 0; i < 8; i++) {
      if (i < 6) await releaseNextResearchCycle(pool, h.actor, grant.grantId, `synthetic-cap-release-${i + 3}`);
      results.push(await cycle(`cap-${i}`));
    }
    assert.equal(results.filter(r => r.researchOnly?.status === 'completed').length, 6, '2 consumed + 6 run = 8');
    // Raw queue admissions count as research-only yield: no zero-yield backoff
    // or premature search-generation rotation while queries still admit.
    for (const r of results.slice(0, 6)) assert.notEqual(r.researchOnly.discovery, 'backoff', JSON.stringify(r.researchOnly));
    // Retaining candidates keeps the zero-yield backoff from rotating the plan.
    assert.ok(results.slice(0, 6).filter(r => r.researchOnly.retainedCandidates > 0).length >= 3);
    assert.equal(results[6].halted, 'research_only_cycles_exhausted'); assert.equal(results[7].halted, 'research_only_cycles_exhausted');
    const states = (await pool.query('SELECT state FROM scout_research_only_cycles WHERE grant_id=$1 ORDER BY cycle_number', [grant.grantId])).rows.map(r => r.state);
    assert.deepEqual(states, ['stopped', 'abandoned', 'completed', 'completed', 'completed', 'completed', 'completed', 'completed']);
    const afterCap = places.calls.length; await cycle('cap-again'); assert.equal(places.calls.length, afterCap);
    await assert.rejects(pool.query("UPDATE scout_research_only_cycles SET state='claimed',finished_at=NULL WHERE grant_id=$1", [grant.grantId]), /permanent/);
    await assert.rejects(pool.query('DELETE FROM scout_research_only_cycles'), /permanent/);
    assert.equal((await grants.inspectResearchOnlyGrant(pool, grant.grantId)).status, 'exhausted');
  });

  await scenario('revocation immediately prevents new cycles and new Google attempts', async () => {
    const grant = await install();
    const claim = await claimDirect('revoke-live');
    await grants.runInResearchScope(claim, async () => {
      const debit = await grants.googleMeter().reserve({ endpoint: 'text_search', tenantId: '10' });
      await debit.settle('ok', 200);
      await grants.revokeResearchOnlyGrant(pool, { grantId: grant.grantId, approvalReference: 'synthetic-revoke' }, { id: ADMIN_ID, role: 'admin' });
      await assert.rejects(grants.googleMeter().reserve({ endpoint: 'place_details', tenantId: '10' }), { code: grants.SPEND_CODE, reason: 'grant_revoked' });
    }, pool);
    await grants.finishResearchCycle(pool, claim, { completed: false, result: { reason: 'revoked' } });
    const before = places.calls.length;
    assert.equal((await cycle('after-revoke')).halted, 'anchor_recovery_separate_preparation_approval_required');
    assert.equal(places.calls.length, before);
    assert.equal((await grants.revokeResearchOnlyGrant(pool, { grantId: grant.grantId, approvalReference: 'again' }, { kind: 'operator_cli' })).idempotent, true);
  });

  await scenario('only metered Places opens: direct transports, other providers and other tenants stay blocked', async () => {
    await install();
    const before = places.calls.length;
    let observed = null;
    // Real ramps run inside the tenant research scope (as defaultScoutRamp does).
    const result = await cycle('transports', { scoutRamp: () => pause.withResearchProviderScope('10', async () => {
      observed = {};
      // A direct (unmetered) transport asserts the provider before its own HTTP.
      for (const provider of ['google_places', 'prospeo', 'hunter', 'serpapi', 'apollo', 'phone_enrichment']) {
        try { pause.assertResearchProviderAllowed(provider, '10'); observed[provider] = 'allowed'; } catch (e) { observed[provider] = e.code; }
      }
      const ok = await withPlacesContext({ tenantId: '10', feature: 'Discovery', caller: 'ResearchOnlyTest' }, () =>
        placesApi.legacyTextSearch({ query: 'Synthetic metered probe Concord NH', apiKey: 'k', fetchImpl: places.fetchImpl, useCache: false }));
      assert.equal(ok.ok, true, 'the metered client is the only Places path that succeeds');
      await assert.rejects(withPlacesContext({ tenantId: '13', feature: 'Discovery', caller: 'ResearchOnlyTest' }, () =>
        placesApi.legacyTextSearch({ query: 'Synthetic foreign probe', apiKey: 'k', fetchImpl: places.fetchImpl, useCache: false })),
      { code: grants.SPEND_CODE, reason: 'tenant_mismatch' });
      return { discoveryAttempted: false };
    }) });
    assert.equal(result.researchOnly.status, 'completed', result.researchOnly.reason);
    assert.deepEqual(observed, Object.fromEntries(['google_places', 'prospeo', 'hunter', 'serpapi', 'apollo', 'phone_enrichment']
      .map(p => [p, 'anchor_research_provider_paused'])));
    assert.equal(places.calls.length - before, 1);
    // Outside a cycle: Tenant 10 stays paused; another tenant keeps its own path.
    assert.throws(() => pause.assertResearchProviderAllowed('research', '10'), { code: 'anchor_research_provider_paused' });
    assert.equal(grants.googleMeter(), null);
    const ledger = await count('SELECT count(*)::int n FROM scout_research_google_spend');
    const other = await pause.withResearchProviderScope('13', () => withPlacesContext({ tenantId: '13', feature: 'Discovery', caller: 'BabrunTest' }, () =>
      placesApi.legacyTextSearch({ query: 'Synthetic Babrun probe', apiKey: 'k', fetchImpl: places.fetchImpl, useCache: false })));
    assert.equal(other.ok, true);
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_google_spend'), ledger, 'Babrun is never metered as Tenant 10');
    assert.equal(await count('SELECT count(*)::int n FROM api_usage_events WHERE tenant_id=13'), 1, 'Babrun keeps the shared meter');
  });

  await scenario('an exhausted approved search plan is held without consuming a cycle', async () => {
    await install();
    const { fingerprint } = await grants.inspectResearchOnlyGrant(pool);
    await pool.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
      VALUES('synthetic-exhausted','10',$1,'max_outbound_control',$2)`, [current.programId,
      { scoutSearchFingerprint: fingerprint, scoutDiscoveryAttempted: true, scoutSearchGenerationExhausted: true, scoutSearchGeneration: 3 }]);
    try {
      const before = places.calls.length;
      assert.equal((await cycle('exhausted-plan')).halted, 'scout_approved_search_plan_exhausted');
      assert.equal(places.calls.length, before); assert.equal(await openCycles(), 0);
    } finally { await pool.query("DELETE FROM acquisition_outbound_events WHERE id='synthetic-exhausted'"); }
  });

  await scenario('standing grant is bound to one derived objective and claims sequentially without releases', async () => {
    const root = '11111111-1111-4111-8111-111111111111';
    const contract = require('../services/maxReliability/researchObjectiveContract').buildResearchObjectiveContract();
    await pool.query(`CREATE TABLE max_durable_execution_tasks(id uuid PRIMARY KEY,tenant_id text,parent_task_id uuid,
      execution_scope jsonb,state text,immutable_input jsonb,objective_id uuid,deadline_at timestamptz);
      CREATE TABLE max_durable_execution_task_events(id bigserial PRIMARY KEY,tenant_id text,task_id uuid,event text);`);
    const grant = await install({ standingAuthorization: true });
    const sqlObjectiveId = (await pool.query('SELECT scout_research_expected_objective_id($1,$2,$3) AS id',
      [grant.grantId, grant.manifest.researchMissionId, grant.manifest.researchMissionHash])).rows[0].id;
    assert.equal(sqlObjectiveId, grant.expectedObjectiveId, 'SQL trigger and Max derive the same bound objective');
    await pool.query(`INSERT INTO max_durable_execution_tasks VALUES ($1,'10',NULL,
      '{"kind":"objective_orchestration","role":"root"}'::jsonb,'queued',$2::jsonb,$3,($2::jsonb->'contract'->>'deadlineAt')::timestamptz)`,
    [root, JSON.stringify({ contract }), grant.expectedObjectiveId]);
    assert.equal(grant.authorizationMode, 'standing_objective');
    assert.equal((await grants.inspectResearchOnlyGrant(pool, grant.grantId)).releasedCycles, 8);
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_cycle_releases WHERE grant_id=$1', [grant.grantId]), 0);
    await assert.rejects(claimDirect('unbound-cycle'), { code: 'research_only_objective_not_authorized' });
    await assert.rejects(pool.query(`INSERT INTO scout_research_only_cycles(grant_id,cycle_number,tenant_id,cycle_id,execution_token,lease_expires_at)
      VALUES($1,1,'10','obj:33333333-3333-4333-8333-333333333333:1',gen_random_uuid(),clock_timestamp()+interval '1 minute')`,
    [grant.grantId]), /research_only_objective_not_authorized/);
    const first = await claimDirect(`obj:${root}:1`);
    await assert.rejects(claimDirect(`obj:${root}:2`), { code: 'research_only_cycle_in_progress' });
    await grants.finishResearchCycle(pool, first, { completed: true, result: {} });
    const second = await claimDirect(`obj:${root}:2`);
    await grants.finishResearchCycle(pool, second, { completed: true, result: {} });
    assert.equal((await grants.inspectResearchOnlyGrant(pool, grant.grantId)).cyclesConsumed, 2);
    await pool.query("UPDATE max_durable_execution_tasks SET state='completed' WHERE id=$1", [root]);
    await assert.rejects(claimDirect(`obj:${root}:3`), { code: 'research_only_objective_not_authorized' });
  });

  }
  if (part === 'research_mission') {
  await stageResearch();
  await scenario('discovery uses only the research mission: facility-buyer queries, research fingerprint, no outbound-scope tickets', async () => {
    const installed = await install();
    const before = places.calls.length;
    for (let i = 0; i < 2; i++) {
      if (i) await releaseNextResearchCycle(pool, h.actor, installed.grantId, 'synthetic-scope-release-2');
      assert.equal((await cycle(`scope-${i}`)).researchOnly?.status, 'completed');
    }
    const queries = places.calls.slice(before).filter(c => c.path.endsWith('/textsearch/json')).map(c => c.query);
    assert.ok(queries.length >= 2);
    const cities = ['Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack'];
    for (const query of queries) {
      assert.doesNotMatch(query, /realtor|real estate|short.term|vacation rental|airbnb|brokerage/i, query);
      assert.ok(cities.some(city => query.includes(` ${city} NH`)), query);
    }
    assert.ok(places.calls.length > before);
    const program = (await pool.query('SELECT * FROM acquisition_outbound_programs WHERE id=$1', [current.programId])).rows[0];
    const { scoutSearchFingerprint } = require('../services/maxOutboundControlLoop');
    const outboundFingerprint = scoutSearchFingerprint(program, await loadSource(pool, program, '10'));
    assert.equal(await count('SELECT count(*)::int n FROM scout_candidate_memberships WHERE search_fingerprint=$1', [outboundFingerprint]), 0,
      'nothing is ever filed under the outbound mission');
    const grant = (await grants.inspectResearchOnlyGrant(pool));
    assert.notEqual(grant.fingerprint, outboundFingerprint);
    assert.equal(grant.researchMissionId, research.missionId);
  });

  await scenario('candidate ownership: a business Tenant 10 already owns is never retained', async () => {
    await install();
    const priorOwned = await count("SELECT count(*)::int n FROM scout_candidate_memberships WHERE tenant_id='10' AND raw_candidate->>'placeId' LIKE 'owned-%'");
    const result = await cycle('ownership');
    assert.equal(result.researchOnly.status, 'completed');
    assert.ok(places.calls.some(c => c.placeId?.startsWith('owned-')) || places.calls.some(c => c.query), 'owned business was offered by Places');
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_candidates WHERE lower(domain)=$1', [OWNED_DOMAIN]), 0);
    const rejected = result.scout?.admission?.rejected || {};
    // Two earlier discovery passes observed the same owned premises under
    // different provider IDs. The identity veto precedes CRM classification.
    assert.equal(priorOwned,2);
    assert.deepEqual(result.researchOnly.preClaimExclusions,{unresolved_provider_identity:1});
    assert.equal(result.researchOnly.totalTicketClaims,2);
    assert.equal(result.researchOnly.evaluatedCandidates,2);
    assert.equal(result.researchOnly.discoveredMemberships,3);
    assert.equal(Object.entries(rejected).some(([key, value]) => /owned|collision|suppressed/.test(key) && value > 0),false);
    const owned = (await pool.query(`SELECT w.attempts::int AS attempts,w.claim_token
      FROM scout_candidate_work w JOIN scout_candidate_memberships m
      USING(tenant_id,search_fingerprint,plan_version,ticket_version,candidate_key)
      WHERE w.tenant_id='10' AND m.raw_candidate->>'placeId' LIKE 'owned-%'`)).rows;
    assert.equal(owned.length,priorOwned+1);
    assert.ok(owned.every(r=>r.attempts===0 && r.claim_token===null));
    // Retention is unique per Tenant 10 business: no duplicate rows across cycles or missions.
    assert.equal(await count('SELECT count(*)::int n FROM (SELECT lower(domain) FROM scout_research_candidates GROUP BY 1 HAVING count(*)>1) d'), 0);
  });

  await scenario('downstream non-admission: retained candidates never reach enrichment, inventory, preparation or sending', async () => {
    const before = await crm();
    await install();
    assert.equal((await cycle('non-admission')).researchOnly?.status, 'completed');
    assert.ok(await retained() > 0);
    assert.deepEqual(await crm(), before);
    // The enrichment agent's own queue view and clean inventory see nothing new.
    const { loadCleanInventory } = require('../services/maxOutboundControlLoop');
    const { GovernedOutboundStore } = require('../services/governedOutboundStore');
    const program = (await pool.query('SELECT * FROM acquisition_outbound_programs WHERE id=$1', [current.programId])).rows[0];
    const inventory = await loadCleanInventory(pool, new GovernedOutboundStore(pool, '10'), await loadSource(pool, program, '10'), 10, program.policy);
    const domains = new Set((await pool.query('SELECT lower(domain) d FROM scout_research_candidates')).rows.map(r => r.d));
    assert.ok(domains.size > 0);
    assert.ok(inventory.clean.every(row => !domains.has(String(row.domain || '').toLowerCase())));
    // Reconciliation is refused while recovery maintenance is active.
    const plan = await missions.previewReconciliation(pool, { researchMissionId: research.missionId });
    assert.ok(plan.blockers.includes('research_reconcile_recovery_maintenance_active'));
    assert.ok(plan.blockers.includes('research_reconcile_target_scope_mismatch'), 'the obsolete outbound mission is not the facility-buyer scope');
    await assert.rejects(missions.applyReconciliation(pool, { researchMissionId: research.missionId, approvalRef: 'synthetic-reconcile', confirm: plan.planHash }),
      { code: 'research_reconcile_recovery_maintenance_active' });
    assert.deepEqual(await crm(), before);
  });

  // Reconciliation only after (simulated) recovery has ended and the successor
  // facility-buyer mission is activated through its own guarded transaction.
  await t.test('reconciliation: explicit, one-time, deduplicated, ownership-checked, never outbound', async () => {
    await revokeOpen();
    const { facilityBuyerSuccessorMission } = require('../scripts/activateAnchorFacilityBuyerMission');
    const program = (await pool.query('SELECT * FROM acquisition_outbound_programs WHERE id=$1', [current.programId])).rows[0];
    const predecessor = (await pool.query('SELECT * FROM acquisition_missions WHERE id=$1', [program.source_mission_id])).rows[0];
    const successor = facilityBuyerSuccessorMission(predecessor);
    const saved = { maintenance: process.env.ANCHOR_EMAIL_RECOVERY_MAINTENANCE };
    const reconcile = { researchMissionId: research.missionId };
    try {
      // Successor active (as its activation script would do once the envelope drains).
      await pool.query(`INSERT INTO acquisition_missions(id,tenant_id,objective,target_segment,payload,stage,status,client_id)
        VALUES($1,'10',$2,'commercial_cleaning_buyers',$3,'discover','active',10)`, [successor.id, successor.objective, successor]);
      await pool.query('UPDATE acquisition_outbound_programs SET source_mission_id=$2 WHERE id=$1', [program.id, successor.id]);
      assert.ok((await missions.previewReconciliation(pool, reconcile)).blockers.includes('research_reconcile_recovery_maintenance_active'));
      // Recovery ended: no recovery control table, kill switch lowered.
      await pool.query('ALTER TABLE anchor_email_recovery_control RENAME TO anchor_email_recovery_control_parked');
      process.env.ANCHOR_EMAIL_RECOVERY_MAINTENANCE = 'false';
      // This fixture's original Places candidates predate facility-decision
      // provenance. Add one synthetic premises-scoped candidate for the new
      // governed path without changing any existing retained row.
      await pool.query(`INSERT INTO scout_research_candidates
        (tenant_id,research_mission_id,grant_id,cycle_number,company,name_key,domain,website_url,
         vertical,location,notes,discovered_at)
        SELECT tenant_id,research_mission_id,grant_id,cycle_number,
          'Synthetic Scoped Property Site','synthetic scoped property site',
          'scoped-property.example','https://scoped-property.example',
          'property_manager',location,$1,discovered_at
        FROM scout_research_candidates WHERE vertical='property_manager' ORDER BY id LIMIT 1`,
      ['| facility_decision: {"procurement":{"facilityId":"synthetic:scoped-site"}}']);
      let plan = await missions.previewReconciliation(pool, reconcile);
      assert.deepEqual(plan.blockers, []); assert.ok(plan.candidates > 1);
      const candidates = (await pool.query('SELECT id,domain FROM scout_research_candidates WHERE research_mission_id=$1 ORDER BY id', [research.missionId])).rows;
      // Exercise the legacy bigint/UUID mismatch before any scoped candidate
      // has a queue link; this test conversion intentionally clears the field.
      await pool.query('ALTER TABLE scout_research_candidates ALTER COLUMN reconciled_queue_id TYPE bigint USING NULL');
      try {
        const pre = await crm();
        await assert.rejects(missions.applyReconciliation(pool, { ...reconcile,
          approvalRef:'synthetic-reconcile',confirm:plan.planHash }),
        {code:'research_reconcile_queue_id_type_mismatch'});
        assert.deepEqual(await crm(),pre);
      } finally {
        await pool.query(fs.readFileSync(path.join(__dirname,
          '../migrations/2026-10-28-scout-research-only-grants_queue-id-text.sql'),'utf8'));
      }
      assert.equal(await count("SELECT count(*)::int n FROM information_schema.columns WHERE table_name='scout_research_candidates' AND column_name='reconciled_queue_id' AND data_type='text'"),1);
      // A candidate-bound authority may reconcile one verified premises while
      // every other pending research candidate remains outside the queue.
      const { makeRecord } = require('../services/scoutCandidateMaturityImport');
      const { premisesKey, researchFacilityId, VERSION } = require('../services/scoutCandidateMaturity');
      const { routeCandidate, POLICY_VERSION } = require('../services/scoutCandidateRouting');
      const { routeRef } = require('../services/scoutCandidateEnrichmentHandoff');
      const categories = require('../config/anchorFacilityTiers').ANCHOR_FACILITY_TIERS.tierByCategory;
      const enrichable = require('../utils/replenishmentVertical').ENRICHABLE_SCOUT_VERTICALS;
      const full = (await pool.query('SELECT * FROM scout_research_candidates WHERE research_mission_id=$1 ORDER BY id',
        [research.missionId])).rows;
      const scopedCandidate = full.find(c => c.domain === 'scoped-property.example');
      assert.ok(scopedCandidate && categories[scopedCandidate.vertical]
        && enrichable.includes(scopedCandidate.vertical) && researchFacilityId(scopedCandidate));
      const key = premisesKey(scopedCandidate);
      const facilityId = researchFacilityId(scopedCandidate);
      const city = /,\s*([^,]+),\s*NH\b/i.exec(scopedCandidate.location)?.[1];
      assert.ok(city);
      const base = { tenant_id:'10',research_candidate_id:String(scopedCandidate.id),premises_key:key,
        evidence_record_ids:[], conflict_record_ids:[] };
      const evidence = [
        ['facility_identity',{applicablePremises:[facilityId]}],
        ['facility_category',{category:scopedCandidate.vertical}],
        ['geography',{city,state:'NH'}],
      ].map(([dimension,payload]) => makeRecord({ ...base,kind:'evidence',dimension,finding:'supported',
        source_ref:'https://synthetic.example/facility',source_observed_at:'2026-12-14T00:00:00Z',
        assessment_version:null,payload }));
      const assessmentRecord = makeRecord({ ...base,kind:'assessment',dimension:'target_profile_fit',finding:'supported',
        source_ref:null,source_observed_at:null,assessment_version:VERSION,
        evidence_record_ids:evidence.map(x=>x.id),payload:{fixture:true} });
      const insertRecord = r => pool.query(`INSERT INTO scout_candidate_maturity_records
        (id,tenant_id,research_candidate_id,premises_key,kind,dimension,finding,source_ref,source_observed_at,
         assessment_version,evidence_record_ids,conflict_record_ids,payload,record_sha256)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb,$14)`,
      [r.id,r.tenant_id,r.research_candidate_id,r.premises_key,r.kind,r.dimension,r.finding,r.source_ref,
        r.source_observed_at,r.assessment_version,r.evidence_record_ids,r.conflict_record_ids,
        JSON.stringify(r.payload),r.record_sha256]);
      for (const r of [...evidence,assessmentRecord]) await insertRecord(r);
      const route = routeCandidate(scopedCandidate,[...evidence,assessmentRecord]);
      assert.equal(route.pathway,'relationship_only');
      const scope = { tenantId:'10', candidates:[{ id:String(scopedCandidate.id),premisesKey:key,
        maturityAssessmentRef:route.maturityAssessmentRef,routingAssessmentRef:routeRef(scopedCandidate,route),
        routingPolicyVersion:POLICY_VERSION }] };
      const scopedPlan = await missions.previewReconciliation(pool,{ ...reconcile,scope });
      assert.deepEqual(scopedPlan.candidateIds,[String(scopedCandidate.id)]);
      const scopedAuthority = { id:'synthetic-scoped-reconcile',kind:'reconciliation',tenantId:'10',
        missionId:research.missionId,planHash:scopedPlan.planHash,executionRef:'synthetic-scoped-approval',
        expiresAt:new Date(Date.now()+3600000).toISOString() };
      const scopedInput = { ...reconcile,scope,authority:scopedAuthority,
        approvalRef:scopedAuthority.executionRef,confirm:scopedPlan.planHash };
      const beforeScoped = await crm();
      const scopedApplied = await missions.applyReconciliation(pool,scopedInput);
      assert.equal(scopedApplied.queued,1);
      assert.deepEqual(await missions.applyReconciliation(pool,scopedInput),scopedApplied,'repeat is idempotent');
      assert.equal((await crm()).queue,beforeScoped.queue+1);
      assert.deepEqual((await pool.query(`SELECT id::text FROM scout_research_candidates
        WHERE reconciled_at IS NOT NULL ORDER BY id`)).rows.map(x=>x.id),[String(scopedCandidate.id)]);
      assert.equal(await count(`SELECT count(*)::int n FROM scout_candidate_execution_receipts
        WHERE authority_id='synthetic-scoped-reconcile' AND status='completed'`),1);
      const queueId = (await pool.query(`SELECT reconciled_queue_id FROM scout_research_candidates WHERE id=$1`,
        [scopedCandidate.id])).rows[0].reconciled_queue_id;
      const enrichmentAuthority = { id:'synthetic-scoped-enrichment',kind:'enrichment',tenantId:'10',
        candidateId:Number(scopedCandidate.id),premisesKey:key,missionId:research.missionId,queueId,
        routingPolicyVersion:POLICY_VERSION,maturityVersion:VERSION,
        routingAssessmentRef:routeRef(scopedCandidate,route),maturityAssessmentRef:route.maturityAssessmentRef,
        executionRef:'synthetic-enrichment-approval',expiresAt:new Date(Date.now()+3600000).toISOString(),
        objectives:['professional_role'],providers:['synthetic'],sourceTypes:['official_website'],
        providerCostUsd:{synthetic:0},maxRequests:1,maxSpendUsd:0 };
      let providerRequests = 0;
      const syntheticProvider = { async request() { providerRequests += 1;
        return { provider:'synthetic',sourceType:'official_website',spendUsd:0,findings:[{
          tenantId:'10',candidateId:Number(scopedCandidate.id),premisesKey:key,
          sourceRef:'https://synthetic.example/team',sourceType:'official_website',
          observedAt:'2026-12-14T00:00:00Z',statement:'Synthetic operations role listed',
          professionalRole:'Operations director',organizationAffiliation:scopedCandidate.company,
          contactVerification:'unverified' }] }; } };
      const agent = require('../scoutUnenrichedEnrichmentAgent');
      const paused = process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED;
      let ordinary;
      try {
        process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED = 'false'; // isolated selector fixture; promote port is synthetic
        ordinary = await agent.run({ client_id:10,db:pool,limit:5,
          promote:async record => { assert.notEqual(String(record.id),queueId,'batch cannot process scoped queue');
            return {promoted:false,recovered:false}; } });
      } finally { process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED = paused; }
      assert.ok(!ordinary.outcomes.some(x=>x.domain===scopedCandidate.domain));
      const beforeEnrichment = await crm();
      const enriched = await agent.runGovernedCandidate({ db:pool,authority:enrichmentAuthority,
        provider:syntheticProvider,isolated:true });
      assert.equal(enriched.findings.length,1); assert.equal(enriched.findings[0].confirmedPurchasingAuthority,'unknown');
      assert.equal(enriched.spendUsd,0); assert.equal(providerRequests,1);
      assert.deepEqual(await crm(),beforeEnrichment,'contact evidence does not activate CRM or outbound');
      assert.equal(await count(`SELECT count(*)::int n FROM scout_candidate_execution_receipts
        WHERE authority_id='synthetic-scoped-enrichment' AND kind='enrichment' AND status='completed'
          AND request_count=1 AND reserved_spend_usd=0 AND jsonb_array_length(result->'events')=3`),1);
      await assert.rejects(agent.runGovernedCandidate({ db:pool,authority:enrichmentAuthority,
        provider:syntheticProvider,isolated:true }),{code:'authority_consumed'});
      assert.equal(providerRequests,1);
      await assert.rejects(missions.applyReconciliation(pool,{...scopedInput,confirm:plan.planHash}),
        {code:'research_reconcile_scoped_authority_required'});
      plan = await missions.previewReconciliation(pool,reconcile);
      // One candidate is now owned by an AO; one is already in the queue.
      await pool.query(`INSERT INTO companies(id,client_id,name,domain,website) VALUES('late-owned',10,'Late Owned',$1,$2)`, [candidates[0].domain, `https://${candidates[0].domain}`]);
      await pool.query(`INSERT INTO prospects(id,client_id,company_id,email,do_not_contact,is_synthetic,ao_outreach_review_required,assigned_ao_id,last_contacted_at)
        VALUES('late-owned-p',10,'late-owned',$1,false,false,false,7,now())`, [`a@${candidates[0].domain}`]);
      await pool.query(`INSERT INTO scout_unenriched(client_id,company,website_url,domain,vertical,source,enrichment_attempts)
        VALUES(10,'Already Queued',$1,$2,'managed_facilities','max_buffer_replenishment',0)`, [`https://${candidates[1].domain}`, candidates[1].domain]);
      const before = await crm();
      await assert.rejects(missions.applyReconciliation(pool, { ...reconcile, approvalRef: 'synthetic-reconcile', confirm: '0'.repeat(64) }),
        { code: 'research_reconcile_plan_changed' });
      const applied = await missions.applyReconciliation(pool, { ...reconcile, approvalRef: 'synthetic-reconcile', confirm: plan.planHash });
      assert.equal(applied.ownershipHeld, 1); assert.equal(applied.alreadyQueued, 1);
      assert.equal(applied.queued, candidates.length - 3); assert.equal(applied.prospectsCreated, 0); assert.equal(applied.sent, 0);
      // Provenance records the real (uuid) queue identity of every queued row, and nothing else changes on the candidate.
      const link = (await pool.query(`SELECT c.reconciled_queue_id q,u.id::text u,c.domain d,u.domain ud FROM scout_research_candidates c
        JOIN scout_unenriched u ON u.id::text=c.reconciled_queue_id WHERE c.reconciled_at IS NOT NULL`)).rows;
      const scopedLink = (await pool.query(`SELECT c.id::text,c.reconciled_at,c.reconciled_queue_id,
        u.id::text AS queue_id FROM scout_research_candidates c LEFT JOIN scout_unenriched u
        ON u.id::text=c.reconciled_queue_id WHERE c.id=$1`,[scopedCandidate.id])).rows[0];
      assert.equal(link.length, applied.queued + 1,
        JSON.stringify({link,scopedLink,applied,candidateCount:candidates.length}));
      assert.ok(link.every(r => /^[0-9a-f-]{36}$/.test(r.q) && r.q === r.u && r.d.toLowerCase() === r.ud.toLowerCase()));
      assert.equal(await count("SELECT count(*)::int n FROM scout_research_candidates WHERE reconciled_at IS NOT NULL AND reconciled_queue_id IS NULL"), 1, 'already-queued row keeps null queue id');
      const after = await crm();
      assert.equal(after.queue, before.queue + applied.queued); assert.equal(after.prospects, before.prospects); assert.equal(after.companies, before.companies);
      // One-time and idempotent: a second pass queues nothing and duplicates nothing.
      const again = await missions.previewReconciliation(pool, reconcile);
      assert.equal(again.candidates, 1, 'only the ownership-held candidate remains for later review');
      const second = await missions.applyReconciliation(pool, { ...reconcile, approvalRef: 'synthetic-reconcile-2', confirm: again.planHash });
      assert.equal(second.queued, 0); assert.equal((await crm()).queue, after.queue);
      assert.equal(await count('SELECT count(*)::int n FROM (SELECT lower(domain) FROM scout_unenriched GROUP BY 1 HAVING count(*)>1) d'), 0);
      await assert.rejects(pool.query("UPDATE scout_research_candidates SET reconciled_at=NULL"), /permanent/);
      // Reconciled rows are ordinary queue work for the authorized mission, never prepared or sent here.
      assert.equal(await count("SELECT count(*)::int n FROM acquisition_outbound_items WHERE status='pending'"), 1);
    } finally {
      process.env.ANCHOR_EMAIL_RECOVERY_MAINTENANCE = saved.maintenance;
      await pool.query('ALTER TABLE IF EXISTS anchor_email_recovery_control_parked RENAME TO anchor_email_recovery_control');
      await pool.query('UPDATE acquisition_outbound_programs SET source_mission_id=$2 WHERE id=$1', [program.id, program.source_mission_id]);
      await pool.query('DELETE FROM acquisition_missions WHERE id=$1', [successor.id]);
      await pool.query("DELETE FROM prospects WHERE id='late-owned-p'"); await pool.query("DELETE FROM companies WHERE id='late-owned'");
    }
  });

  }
  if (part === 'governance') {
  await scenario('unavailable enforcement fails closed', async () => {
    await install();
    const claim = await claimDirect('meter-down');
    const broken = { connect: async () => { throw new Error('db down'); }, query: async () => { throw new Error('db down'); } };
    await assert.rejects(grants.runInResearchScope(claim, () => grants.googleMeter().reserve({ endpoint: 'text_search', tenantId: '10' }), broken),
      { code: grants.SPEND_CODE, reason: 'reservation_unavailable' });
    await grants.finishResearchCycle(pool, claim, { completed: false, result: {} });
  });

  await scenario('the shared $2/day and $20/month limits bind research reservations atomically under concurrency (P0-006)', async () => {
    await install();
    const spentToday = async () => Number((await pool.query(`SELECT COALESCE(sum(reserved_usd_micros),0)::bigint n FROM scout_research_google_spend
      WHERE tenant_id='10' AND usage_day=(clock_timestamp() AT TIME ZONE 'UTC')::date`)).rows[0].n);
    const claim = await claimDirect('policy-limits');
    const burst = (n) => grants.runInResearchScope(claim, () => Promise.allSettled(Array.from({ length: n }, () =>
      grants.googleMeter().reserve({ endpoint: 'text_search', tenantId: '10' }))), pool);
    try {
      await pool.query("UPDATE api_spend_policies SET daily_usd_limit=2 WHERE provider='google_places'");
      const start = await spentToday(); const day = await burst(160); const dayGranted = day.filter(o => o.status === 'fulfilled');
      assert.equal(dayGranted.length, Math.floor((2000000 - start) / 40000), 'exactly the $2 daily allowance is granted');
      assert.ok(await spentToday() <= 2000000);
      for (const o of day.filter(o => o.status === 'rejected')) assert.equal(o.reason.code, grants.SPEND_CODE, o.reason.message);
      for (const o of dayGranted) await o.value.settle('uncertain');
      await pool.query("UPDATE api_spend_policies SET daily_usd_limit=50, monthly_usd_limit=$1 WHERE provider='google_places'",
        [(Number((await pool.query(`SELECT (COALESCE((SELECT sum(ceil(COALESCE(estimated_usd,reserved_usd)*1000000)) FROM api_usage_events
          WHERE provider='google_places' AND created_at >= date_trunc('month', clock_timestamp() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'),0)
          + COALESCE((SELECT sum(reserved_usd_micros) FROM scout_research_google_spend WHERE api_usage_id IS NULL AND state IN ('reserved','uncertain')),0))::bigint AS n`)).rows[0].n) + 1000000) / 1e6]);
      const month = await burst(80); const monthGranted = month.filter(o => o.status === 'fulfilled');
      assert.equal(monthGranted.length, 25, 'exactly the remaining monthly allowance is granted');
      for (const o of monthGranted) await o.value.settle('uncertain');
    } finally {
      await pool.query("UPDATE api_spend_policies SET daily_usd_limit=50, monthly_usd_limit=500 WHERE provider='google_places'");
      await grants.finishResearchCycle(pool, claim, { completed: false, result: { reason: 'policy_limits_test' } });
    }
  });

  await scenario('Google spending cannot exceed $5 per UTC day for Tenant 10, even under concurrency', async () => {
    const grant = await install();
    const spentToday = async () => Number((await pool.query(`SELECT COALESCE(sum(reserved_usd_micros),0)::bigint n FROM scout_research_google_spend
      WHERE tenant_id='10' AND usage_day=(clock_timestamp() AT TIME ZONE 'UTC')::date`)).rows[0].n);
    const claim = await claimDirect('budget');
    const start = await spentToday();
    const outcomes = await grants.runInResearchScope(claim, () => Promise.allSettled(Array.from({ length: 160 }, () =>
      grants.googleMeter().reserve({ endpoint: 'text_search', tenantId: '10' }))), pool);
    const granted = outcomes.filter(o => o.status === 'fulfilled');
    assert.equal(granted.length, Math.floor((5000000 - start) / 40000));
    for (const o of outcomes.filter(o => o.status === 'rejected')) assert.equal(o.reason.code, grants.SPEND_CODE, o.reason.message);
    assert.ok(await spentToday() <= 5000000);
    await grants.runInResearchScope(claim, async () => {
      // Fill any remainder with the cheapest paid call, then nothing fits.
      while (await grants.googleMeter().reserve({ endpoint: 'place_details', tenantId: '10' }).then(d => granted.push({ value: d }), () => false) !== false);
      await assert.rejects(grants.googleMeter().reserve({ endpoint: 'place_details', tenantId: '10' }), { reason: 'daily_budget_exhausted' });
      await assert.rejects(grants.googleMeter().reserve({ endpoint: 'unknown_endpoint', tenantId: '10' }), { reason: 'cost_unknown' });
    }, pool);
    for (const o of granted) await o.value.settle('uncertain');
    await grants.finishResearchCycle(pool, claim, { completed: false, result: { reason: 'budget_test' } });
    // Settlement never refunds, and a fresh grant cannot reset the day.
    const spent = await spentToday();
    assert.ok(spent <= 5000000 && spent > 5000000 - 25000, String(spent));
    await grants.revokeResearchOnlyGrant(pool, { grantId: grant.grantId, approvalReference: 'budget-close' }, { kind: 'operator_cli' });
    await install();
    const before = places.calls.length;
    assert.equal((await cycle('budget-next')).halted, 'research_only_daily_budget_exhausted', 'no cycle consumed when nothing is fundable');
    assert.equal(places.calls.length, before);
    assert.equal(await openCycles(), 0);
  });
  }

  if (part === 'objective_caps' || part === 'admission' || part === 'admission_recovery') {
  // The durable objective store lives in the same database in production: apply its migrations here, then create REAL roots (no mocks of the
  // binding). Reservations are driven through the real googleMeter inside real claimed cycles.
  const fs = require('node:fs'), path = require('node:path');
  const F = require('./helpers/maxObjectiveGraphFixtures');
  for (const file of [...F.BASE, F.C1, F.C2, F.D1]) await pool.query(fs.readFileSync(path.join(__dirname, '..', 'migrations', file), 'utf8'));
  await pool.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-12-07-serpapi-api-spend-provider.sql'), 'utf8'));
  const { createDurableExecutionOwnership } = require('../services/maxReliability/durableExecutionOwnership');
  const operatorObjectives = require('../services/operatorObjectives');
  const policy = require('../services/maxReliability/objectiveAdmissionAuthorization');
  const C = require('../packages/max/objectiveOrchestration/ObjectiveContract');
  const { PREDICATES } = require('../services/maxReliability/researchObjectiveContract');
  const tasks = createDurableExecutionOwnership(pool);
  const saved = { a: process.env.MAX_AUTONOMOUS_OBJECTIVES, d: process.env.MAX_DURABLE_TASKS, auth: policy.authorizeObjectiveAdmission };
  t.after(() => { policy.authorizeObjectiveAdmission = saved.auth;
    for (const [k, v] of [['MAX_AUTONOMOUS_OBJECTIVES', saved.a], ['MAX_DURABLE_TASKS', saved.d]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; } });
  process.env.MAX_AUTONOMOUS_OBJECTIVES = 'true'; process.env.MAX_DURABLE_TASKS = 'true';
  policy.authorizeObjectiveAdmission = async (_db, a, tenant) => (a && a.id && String(a.authorizedTenantId) === String(tenant) ? { authorized: true, policy: 'isolated_postgres_fixture', actorId: String(a.id) } : { authorized: false });
  const flags = (on) => { process.env.MAX_AUTONOMOUS_OBJECTIVES = on ? 'true' : 'false'; process.env.MAX_DURABLE_TASKS = on ? 'true' : 'false'; };
  const contractWith = (caps, extra = {}) => {
    const deadlineAt = new Date(Date.now() + 86_400_000).toISOString();
    return C.validateObjectiveContract({ successPredicates: [...PREDICATES], allowedSpecialists: ['scout'],
      allowedProviders: ['deterministic_fixture', 'google_places'], evidenceFreshnessMs: 3_600_000, deadlineAt,
      plan: { maxSteps: 5, maxChildren: 6, maxReplans: 0, maxRetries: 2 }, budget: { caps }, wakeConditions: ['objective_accepted'],
      verification: { initialPollMs: 3_600_000, maxPollMs: 21_600_000, maxAttempts: 48, backoffMultiplier: 2, deadlineAt },
      escalationPolicy: 'operator', ...extra });
  };
  async function newRoot(caps, { tenantId = '10', contract = contractWith(caps) } = {}) {
    const objective = await operatorObjectives.createOperatorObjective({ tenantId, scope: 'operator', title: `caps-${Math.random()}`, objectiveText: 'Find durable leads.',
      context: { geography: ['Manchester NH'], segments: ['law_firm'] } }, { pool });
    return (await tasks.accept(C.rootTaskInput({ tenantId, objective, contract }))).task.id;
  }
  const ledger = async (root) => (await pool.query(`SELECT COALESCE(sum(s.reserved_usd_micros),0)::bigint micros, count(*)::int calls FROM scout_research_google_spend s
    JOIN scout_research_only_cycles c ON c.grant_id=s.grant_id AND c.cycle_number=s.cycle_number WHERE c.cycle_id LIKE $1`, [`obj:${root}:%`])).rows[0];
  const burst = (claim, n, endpoint = 'text_search') => grants.runInResearchScope(claim, () => Promise.allSettled(Array.from({ length: n }, () =>
    grants.googleMeter().reserve({ endpoint, tenantId: '10' }))), pool);
  const refusedWith = (outcomes, reason) => { for (const o of outcomes.filter(x => x.status === 'rejected')) { assert.equal(o.reason.code, grants.SPEND_CODE, o.reason.message); assert.equal(o.reason.reason, reason, o.reason.message); } };
  const halt = (root, key) => tasks.controlObjective({ tenantId: '10', rootTaskId: root, action: 'halt', controlKey: key, reason: 'emergency', actor: { id: 'operator-10', authorizedTenantId: '10' } });
  const uuid = () => require('node:crypto').randomUUID();
  await stageResearch();
  if (part === 'objective_caps') {

  await scenario('a cycle id is only a label: it must resolve to a real, live Tenant 10 objective root, or no cycle is consumed and nothing is reserved', async () => {
    await install();
    const other = await newRoot({ usd: 1, calls: 10 }, { tenantId: '11' });                      // a real objective, but another tenant's
    const noProvider = await newRoot({ usd: 1, calls: 10 }, { contract: contractWith({ usd: 1, calls: 10 }, { allowedProviders: ['deterministic_fixture'] }) });
    const noCaps = await newRoot({ usd: 1, calls: 10 });
    for (const id of ['obj:not-a-uuid:1', `obj:${uuid()}:1`, `obj:${other}:1`, `obj:${noProvider}:1`, `obj:${noCaps.toUpperCase()}:1`, `obj:${noCaps}:0`, `obj:${noCaps}:1x`, `obj:${noCaps}:`, 'obj::1']) {
      await assert.rejects(claimDirect(id), { code: 'research_only_objective_not_authorized' }, id);
    }
    assert.equal(await openCycles(), 0, 'no cycle is consumed by a refused claim');
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_only_cycles'), 0);
    // A non-objective id is a different research-only cycle: unchanged behaviour, no objective caps.
    const plain = await claimDirect('plain-cycle'); assert.equal(plain.cycleId, 'plain-cycle');
    await grants.finishResearchCycle(pool, plain, { completed: false, result: {} });
  });

  await scenario('the cumulative $ cap is enforced atomically at the reservation boundary, across concurrency, cycles and in-flight reservations', async () => {
    const grant = await install();
    const root = await newRoot({ usd: 0.2, calls: 400 });                                          // exactly five $0.04 text searches
    const claim = await claimDirect(`obj:${root}:1`);
    const first = await burst(claim, 24);
    const granted = first.filter(o => o.status === 'fulfilled');
    assert.equal(granted.length, 5, 'exactly the cap is granted: no overshoot, and the boundary reservation itself is allowed');
    refusedWith(first, 'research_budget_exhausted');
    assert.deepEqual(await ledger(root), { micros: '200000', calls: 5 });
    // The five debits are still IN FLIGHT (never settled): they count. A further cycle of the same objective cannot be claimed, nor can anything be reserved.
    await grants.finishResearchCycle(pool, claim, { completed: true, result: {} });
    await releaseNextResearchCycle(pool, h.actor, grant.grantId, 'synthetic-objective-cap-release');
    await assert.rejects(claimDirect(`obj:${root}:2`), { code: 'research_only_objective_budget_exhausted' });
    assert.equal(await openCycles(), 1, 'the refused claim consumed no cycle');
    for (const o of granted) await o.value.settle('ok', 200);
    assert.deepEqual(await ledger(root), { micros: '200000', calls: 5 }, 'settlement never refunds');
    // A sibling objective has its own caps; it is unaffected.
    const sibling = await newRoot({ usd: 0.2, calls: 400 });
    const claim2 = await claimDirect(`obj:${sibling}:1`);
    assert.equal((await burst(claim2, 8)).filter(o => o.status === 'fulfilled').length, 5);
    await grants.finishResearchCycle(pool, claim2, { completed: true, result: {} });
  });

  await scenario('the cumulative call cap is enforced atomically, and a cheaper endpoint cannot slip past the $ cap either', async () => {
    await install();
    const calls = await newRoot({ usd: 10, calls: 7 });
    const claim = await claimDirect(`obj:${calls}:1`);
    const out = await burst(claim, 25, 'geocode');                                                 // $0.005 each: only the 7-call cap can bind
    assert.equal(out.filter(o => o.status === 'fulfilled').length, 7); refusedWith(out, 'research_budget_exhausted');
    assert.deepEqual(await ledger(calls), { micros: '35000', calls: 7 });
    await grants.finishResearchCycle(pool, claim, { completed: false, result: {} });
  });

  await scenario('the $ cap leaves no room for an endpoint that would cross it, but still funds a cheaper one that fits (exact boundary arithmetic)', async () => {
    const grant = await install();
    const root = await newRoot({ usd: 0.05, calls: 400 });                                         // one $0.04 search leaves $0.01: details ($0.025) cannot fit, geocode ($0.005) can
    const claim = await claimDirect(`obj:${root}:1`);
    const search = await burst(claim, 1); assert.equal(search[0].status, 'fulfilled');
    const details = await burst(claim, 1, 'place_details'); assert.equal(details[0].status, 'rejected'); assert.equal(details[0].reason.reason, 'research_budget_exhausted');
    const geo = await burst(claim, 5, 'geocode'); assert.equal(geo.filter(o => o.status === 'fulfilled').length, 2, 'two $0.005 calls fit in the remaining $0.01; the third is refused');
    assert.deepEqual(await ledger(root), { micros: '50000', calls: 3 });
    await grants.finishResearchCycle(pool, claim, { completed: false, result: {} });
  });

  await scenario('a recorded halt stops new reservations and new claims (flags off or on), keeps already-authorized in-flight work counted, and resume restores authority', async () => {
    const grant = await install();
    const root = await newRoot({ usd: 10, calls: 400 });
    const claim = await claimDirect(`obj:${root}:1`);
    let inFlight;
    await grants.runInResearchScope(claim, async () => {
      inFlight = await grants.googleMeter().reserve({ endpoint: 'text_search', tenantId: '10' });          // authorized before the halt
      flags(false);                                                                                          // an emergency halt must work with the objective flags OFF
      try { assert.equal((await halt(root, 'cap-test-halt')).applied, true); } finally { flags(true); }
      await assert.rejects(grants.googleMeter().reserve({ endpoint: 'text_search', tenantId: '10' }), { code: grants.SPEND_CODE, reason: 'objective_halted' });
      await inFlight.settle('ok', 200);                                                                      // the in-flight call still completes and is accounted
    }, pool);
    assert.deepEqual(await ledger(root), { micros: '40000', calls: 1 });
    await grants.finishResearchCycle(pool, claim, { completed: true, result: {} });
    await releaseNextResearchCycle(pool, h.actor, grant.grantId, 'synthetic-objective-halt-release');
    await assert.rejects(claimDirect(`obj:${root}:2`), { code: 'research_only_objective_halted' });
    assert.equal(await openCycles(), 1, 'no cycle consumed for a halted objective');
    await tasks.controlObjective({ tenantId: '10', rootTaskId: root, action: 'resume', controlKey: 'cap-test-resume', actor: { id: 'operator-10', authorizedTenantId: '10' } });
    const again = await claimDirect(`obj:${root}:2`);
    assert.equal((await burst(again, 1))[0].status, 'fulfilled', 'resume restores authority');
    await grants.finishResearchCycle(pool, again, { completed: false, result: {} });
  });

  await scenario('a halt racing a burst of reservations: every granted reservation is in the ledger, nothing is granted after the halt committed', async () => {
    await install();
    const root = await newRoot({ usd: 10, calls: 400 });
    const claim = await claimDirect(`obj:${root}:1`);
    let haltedAt = null;
    const outcomes = await grants.runInResearchScope(claim, async () => {
      const racing = Promise.allSettled(Array.from({ length: 40 }, () => grants.googleMeter().reserve({ endpoint: 'geocode', tenantId: '10' })));
      await sleep(15);
      await halt(root, 'race-halt'); haltedAt = (await pool.query('SELECT clock_timestamp() t')).rows[0].t;
      return racing;
    }, pool);
    const granted = outcomes.filter(o => o.status === 'fulfilled');
    assert.equal((await ledger(root)).calls, granted.length, 'the ledger holds exactly the granted reservations');
    refusedWith(outcomes, 'objective_halted');
    const late = await pool.query(`SELECT count(*)::int n FROM scout_research_google_spend s JOIN scout_research_only_cycles c USING(grant_id,cycle_number)
      WHERE c.cycle_id LIKE $1 AND s.created_at > $2`, [`obj:${root}:%`, haltedAt]);
    assert.equal(late.rows[0].n, 0, 'no reservation was granted after the halt was recorded');
    for (const o of granted) await o.value.settle('ok', 200);
    await grants.finishResearchCycle(pool, claim, { completed: false, result: {} });
  });
  await scenario('SPEC-SCOUT-P0-INTEGRATION-ACCEPTANCE-001: Max runs the real governed research path and the grant does not authorize intelligence providers', async () => {
    const { createResearchObjectiveRunner, defaultRunCycle, cycleIdFor } = require('../services/maxReliability/researchObjectiveRunner');
    const { readScoutResearchDisposition } = require('../services/maxReliability/scoutResearchCycle');
    const grant = await install();
    const caps = { usd: 2, calls: 30 };
    const contract = contractWith(caps);
    const root = await newRoot(caps, { contract });
    const runner = createResearchObjectiveRunner({ pool });
    const beforeCalls = places.calls.length;

    const other = await runner.advance({ tenantId: '11', rootTaskId: root, contract });
    assert.deepEqual(other, { ran: false, reason: 'tenant_not_permitted' });
    const deniedContract = contractWith(caps, { allowedProviders: ['deterministic_fixture'] });
    const deniedRoot = await newRoot(caps, { contract: deniedContract });
    const blocked = await runner.advance({ tenantId: '10', rootTaskId: deniedRoot, contract: deniedContract });
    assert.equal(blocked.ran, false);
    assert.equal(await openCycles(), 0);
    assert.equal(places.calls.length, beforeCalls);

    const result = await runner.advance({ tenantId: '10', rootTaskId: root, contract });
    assert.equal(result.ran, true, JSON.stringify(result));
    assert.equal(result.stopped, false, JSON.stringify(result));
    assert.ok(places.calls.length > beforeCalls, 'native Scout invoked the mocked Places transport');
    assert.ok(result.retained > 0, 'the real research-only retention path ran');
    const cycleId = cycleIdFor(root, 1);
    const [{ state, result: persisted }] = (await pool.query(
      'SELECT state, result FROM scout_research_only_cycles WHERE cycle_id=$1 AND grant_id=$2', [cycleId, grant.grantId])).rows;
    assert.equal(state, 'completed');
    assert.equal(persisted.retainedCandidates, result.retained);
    assert.equal(persisted.outreachReady, false);
    assert.equal(persisted.queuedForEnrichment, 0);
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_candidates WHERE research_mission_id=$1', [persisted.researchMissionId]), result.retained);
    assert.equal(await count('SELECT count(*)::int n FROM scout_research_candidates WHERE lower(domain)=$1', [OWNED_DOMAIN]), 0);
    const usage = (await pool.query(`
      SELECT d.state AS debit_state, e.status, e.provider, e.tenant_id, e.mission_id
        FROM scout_research_google_spend d
        JOIN scout_research_only_cycles c USING (grant_id, cycle_number)
        LEFT JOIN api_usage_events e ON e.id=d.api_usage_id
       WHERE c.cycle_id=$1
    `, [cycleId])).rows;
    assert.equal(usage.length, result.accounting.calls);
    assert.equal(usage.length, places.calls.length - beforeCalls);
    assert.ok(result.accounting.spentUsd > 0 && result.accounting.spentUsd <= caps.usd);
    for (const row of usage) {
      assert.equal(row.provider, 'google_places');
      assert.equal(row.tenant_id, 10);
      assert.equal(row.mission_id, persisted.researchMissionId);
      assert.equal(row.status, 'ok');
      assert.equal(row.debit_state, 'ok');
    }

    const beforeReplay = places.calls.length;
    const replay = await defaultRunCycle(pool)(cycleId);
    assert.equal(replay.halted, 'research_only_cycle_already_claimed');
    assert.equal(places.calls.length, beforeReplay);
    assert.equal(await openCycles(), 1);
    assert.equal(await readScoutResearchDisposition({ pool, tenantId: '10', taskId: root }), null);
    assert.equal(await count("SELECT count(*)::int n FROM max_durable_execution_tasks WHERE execution_scope->>'kind'='scout_research_cycle'"), 0,
      'the canonical objective runner did not dispatch the merged intelligence loop');

    await releaseNextResearchCycle(pool, h.actor, grant.grantId, 'integration-acceptance-second-cycle');
    const uncertainCycle = cycleIdFor(root, 2);
    const claim = await claimDirect(uncertainCycle);
    let uncertainAttempts = 0;
    await grants.runInResearchScope(claim, async () => {
      for (const provider of ['anthropic', 'serpapi']) {
        assert.throws(() => pause.assertResearchProviderAllowed(provider, '10'), { code: 'anchor_research_provider_paused' });
      }
      await assert.rejects(pause.withResearchProviderScope('10', () => placesApi.legacyTextSearch({
        record: { tenantId: '10', missionId: 'untrusted-caller-mission' },
        query: 'synthetic uncertain search Manchester NH', apiKey: 'synthetic-key', useCache: false,
        fetchImpl: async () => { uncertainAttempts += 1; throw new Error('synthetic lost provider response'); },
      }, { db: pool })), /synthetic lost provider response/);
    }, pool);
    await grants.finishResearchCycle(pool, claim, { completed: false, result: { reason: 'intelligence_provider_authority_unavailable' } });
    const [{ state: stopped, result: stoppedResult }] = (await pool.query(
      'SELECT state, result FROM scout_research_only_cycles WHERE cycle_id=$1', [uncertainCycle])).rows;
    assert.equal(stopped, 'stopped');
    assert.equal(stoppedResult.reason, 'intelligence_provider_authority_unavailable');
    assert.equal((await defaultRunCycle(pool)(uncertainCycle)).halted, 'research_only_cycle_already_claimed');
    assert.equal(uncertainAttempts, 1);
    const uncertain = (await pool.query(`
      SELECT d.state, e.status, e.mission_id FROM scout_research_google_spend d
        JOIN scout_research_only_cycles c USING (grant_id, cycle_number)
        JOIN api_usage_events e ON e.id=d.api_usage_id WHERE c.cycle_id=$1
    `, [uncertainCycle])).rows;
    assert.deepEqual(uncertain, [{ state: 'uncertain', status: 'uncertain', mission_id: persisted.researchMissionId }]);
    assert.deepEqual(await ledger(root), {
      micros: String(Math.round(result.accounting.spentUsd * 1e6) + 40_000), calls: result.accounting.calls + 1,
    });
    assert.equal(await count("SELECT count(*)::int n FROM api_usage_events WHERE provider IN ('anthropic', 'serpapi')"), 0);
    assert.equal(places.calls.length, beforeReplay);
  });
  await scenario('SPEC-SCOUT-P0-INTEGRATION-BRIDGE-001: two released Max cycles persist owned intelligence refusals', async () => {
    const { createResearchObjectiveRunner, defaultRunCycle, cycleIdFor } = require('../services/maxReliability/researchObjectiveRunner');
    const { reportClaimedScoutIntelligenceBlock, readScoutResearchDisposition } = require('../services/maxReliability/scoutResearchCycle');
    const grant = await install();
    const caps = { usd: 2, calls: 20 };
    const contract = contractWith(caps);
    const root = await newRoot(caps, { contract });
    const env = { ...process.env, SCOUT_RESEARCH_LOOP: 'true', SCOUT_GOVERNED_INTELLIGENCE_BRIDGE: 'true' };
    const before = places.calls.length;
    await assert.rejects(reportClaimedScoutIntelligenceBlock(pool), { code: 'research_only_scope_required' });
    const params = { tenantId: '10', rootTaskId: root, contract };
    const runner = () => createResearchObjectiveRunner({ pool, env, gapMs: 1, now: () => Date.now() + 2000 });
    assert.deepEqual(await runner().advance({ ...params, tenantId: '11' }), { ran: false, reason: 'tenant_not_permitted' });

    for (const number of [1, 2]) {
      if (number === 2) await releaseNextResearchCycle(pool, h.actor, grant.grantId, 'bridge-release-second-cycle');
      // A fresh runner for each cycle, including fresh ledger reads.
      const result = await runner().advance(params);
      assert.equal(result.ran, false);
      assert.equal(result.reason, 'blocked');
      assert.equal(result.detail, 'research_only_intelligence_providers_not_granted');
      assert.deepEqual(result.accounting, { spentUsd: 0, calls: 0 });
      const report = result.disposition;
      assert.equal(report.cycleId, cycleIdFor(root, number));
      assert.equal(report.missionId, research.missionId);
      assert.equal(report.objective.rootTaskId, root);
      assert.equal(report.replenishment.status, 'blocked');
      assert.equal(report.unresolved[0].reason, result.detail);
      assert.equal(report.admissionEligible, false);
      assert.deepEqual(await readScoutResearchDisposition({ pool, tenantId: '10', taskId: report.taskId }), report);
      assert.equal(await readScoutResearchDisposition({ pool, tenantId: '11', taskId: report.taskId }), null);
      const task = await tasks.get({ tenantId: '10', taskId: report.taskId });
      assert.equal(task.immutable_input.grantId, grant.grantId);
      assert.equal(task.immutable_input.targetingRevision, grant.manifest.researchMissionHash);
      const [{ state, result: stored }] = (await pool.query(
        'SELECT state,result FROM scout_research_only_cycles WHERE grant_id=$1 AND cycle_id=$2',
        [grant.grantId, report.cycleId])).rows;
      assert.equal(state, 'stopped');
      assert.deepEqual(stored, report);
      const replay = await defaultRunCycle(pool, env)(report.cycleId);
      assert.equal(replay.halted, 'research_only_cycle_already_claimed');
      assert.deepEqual(replay.intelligenceDisposition, report);
    }

    assert.equal(await count("SELECT count(*)::int n FROM max_durable_execution_tasks WHERE execution_scope->>'kind'='scout_research_cycle'"), 2);
    assert.deepEqual(await ledger(root), { micros: '0', calls: 0 });
    assert.equal(await count("SELECT count(*)::int n FROM api_usage_events WHERE provider IN ('anthropic','serpapi')"), 0);
    assert.equal(places.calls.length, before);
  });
  await scenario('a crash before governed cycle publication replays only the terminal Max report', async () => {
    const { createResearchObjectiveRunner, defaultRunCycle, cycleIdFor } = require('../services/maxReliability/researchObjectiveRunner');
    const grant = await install();
    const caps = { usd: 2, calls: 20 };
    const contract = contractWith(caps);
    const root = await newRoot(caps, { contract });
    const env = { ...process.env, SCOUT_RESEARCH_LOOP: 'true', SCOUT_GOVERNED_INTELLIGENCE_BRIDGE: 'true' };
    const cycleId = cycleIdFor(root, 1);
    const before = places.calls.length;
    await pool.query(`CREATE FUNCTION fixture_prevent_cycle_publish() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'synthetic lost cycle publication'; END $$;
      CREATE TRIGGER fixture_prevent_cycle_publish BEFORE UPDATE ON scout_research_only_cycles
        FOR EACH ROW WHEN (NEW.state='stopped') EXECUTE FUNCTION fixture_prevent_cycle_publish();`);
    try {
      const runner = createResearchObjectiveRunner({ pool, env });
      await assert.rejects(runner.advance({ tenantId: '10', rootTaskId: root, contract }), /synthetic lost cycle publication/);
    } finally {
      await pool.query(`DROP TRIGGER fixture_prevent_cycle_publish ON scout_research_only_cycles;
        DROP FUNCTION fixture_prevent_cycle_publish();`);
    }
    const replay = await defaultRunCycle(pool, env)(cycleId);
    assert.equal(replay.halted, 'research_only_cycle_already_claimed');
    assert.equal(replay.intelligenceDisposition.replenishment.status, 'blocked');
    assert.equal(replay.intelligenceDisposition.objective.rootTaskId, root);
    assert.equal(await openCycles(), 1);
    assert.equal(await count("SELECT count(*)::int n FROM scout_research_only_cycles WHERE grant_id=$1 AND state='claimed'", [grant.grantId]), 1);
    assert.deepEqual(await ledger(root), { micros: '0', calls: 0 });
    assert.equal(places.calls.length, before);
  });
  await scenario('SPEC-SCOUT-P0-INTEGRATION-BRIDGE-001: two fixture-authorized cycles change the actual search order', async () => {
    const { mock } = require('node:test');
    const { APPROVAL, QUERIES, createScoutIntelligenceFixture } = require('./helpers/scoutIntelligenceBridgeFixture');
    const scout = require('../services/maxReliability/scoutResearchCycle');
    const { createResearchObjectiveRunner, defaultRunCycle, cycleIdFor } = require('../services/maxReliability/researchObjectiveRunner');
    const grant = await install({ statement: APPROVAL });
    const caps = { usd: 2, calls: 14 };
    const contract = contractWith(caps);
    const root = await newRoot(caps, { contract });
    const env = { ...process.env, SCOUT_RESEARCH_LOOP: 'true', SCOUT_GOVERNED_INTELLIGENCE_BRIDGE: 'true' };
    const searches = [];
    const transport = mock.method(scout, 'reportClaimedScoutIntelligenceBlock', createScoutIntelligenceFixture({ pool, searches }));
    const before = places.calls.length;
    try {
      const params = { tenantId: '10', rootTaskId: root, contract };
      const runner = () => createResearchObjectiveRunner({ pool, env, gapMs: 1, now: () => Date.now() + 2000 });
      const first = await runner().advance(params);
      assert.equal(first.reason, 'replenished', JSON.stringify(first));
      assert.equal(first.disposition.admissionEligible, false);
      assert.equal(first.disposition.summary.verified, 1);
      assert.equal(first.accounting.calls, 7);
      const firstTask = await tasks.get({ tenantId: '10', taskId: first.disposition.taskId });
      const terminal = firstTask.progress_checkpoint.terminal.report;
      assert.ok(terminal.hits.some(hit => hit.outcome === 'verified' && hit.sourceId === 'https://fixture.example/civic-center'));
      assert.deepEqual(terminal.reflection.rankingSignals[0].citedFacts, ['qualified-b']);
      assert.equal(searches[0].query, QUERIES[0]);
      await releaseNextResearchCycle(pool, h.actor, grant.grantId, 'fixture-second-cycle');
      const second = await runner().advance(params);
      assert.equal(second.reason, 'replenished', JSON.stringify(second));
      const secondCycle = cycleIdFor(root, 2);
      assert.equal(searches.find((s) => s.cycleId === secondCycle).query, QUERIES[1]);
      assert.equal(second.accounting.calls, caps.calls);
      assert.ok(second.accounting.spentUsd <= caps.usd);
      assert.equal(second.disposition.admissionEligible, false);
      assert.equal((await runner().advance(params)).reason, 'research_budget_exhausted');
      assert.equal((await defaultRunCycle(pool, env)(secondCycle)).halted, 'research_only_cycle_already_claimed');
      assert.equal(searches.length, 6);
      assert.equal(places.calls.length, before);
      for (const report of [first.disposition, second.disposition]) {
        assert.deepEqual(await scout.readScoutResearchDisposition({ pool, tenantId: '10', taskId: report.taskId }), report);
        assert.equal(await scout.readScoutResearchDisposition({ pool, tenantId: '11', taskId: report.taskId }), null);
      }
      const rows = (await pool.query(`SELECT e.provider,e.status,e.tenant_id,e.mission_id FROM api_usage_events e
        JOIN scout_research_google_spend debit ON debit.api_usage_id=e.id WHERE debit.grant_id=$1`, [grant.grantId])).rows;
      assert.equal(rows.length, caps.calls);
      assert.deepEqual(new Set(rows.map((row) => row.provider)), new Set(['anthropic','serpapi']));
      assert.ok(rows.every((row) => row.status === 'ok' && row.tenant_id === 10 && row.mission_id === research.missionId));
    } finally { transport.mock.restore(); }
  });
  await scenario('fixture transport refuses a grant without the operator fixture statement', async () => {
    const { mock } = require('node:test');
    const scout = require('../services/maxReliability/scoutResearchCycle');
    const { createScoutIntelligenceFixture } = require('./helpers/scoutIntelligenceBridgeFixture');
    const { createResearchObjectiveRunner } = require('../services/maxReliability/researchObjectiveRunner');
    await install();
    const caps = { usd: 1, calls: 10 };
    const contract = contractWith(caps);
    const root = await newRoot(caps, { contract });
    const env = { ...process.env, SCOUT_RESEARCH_LOOP: 'true', SCOUT_GOVERNED_INTELLIGENCE_BRIDGE: 'true' };
    const searches = [];
    const transport = mock.method(scout, 'reportClaimedScoutIntelligenceBlock', createScoutIntelligenceFixture({ pool, searches }));
    try {
      const result = await createResearchObjectiveRunner({ pool, env }).advance({ tenantId: '10', rootTaskId: root, contract });
      assert.equal(result.detail, 'research_only_intelligence_providers_not_granted');
      assert.equal(result.disposition.replenishment.status, 'blocked');
      assert.deepEqual(await ledger(root), { micros: '0', calls: 0 });
      assert.deepEqual(searches, []);
    } finally { transport.mock.restore(); }
  });
  for (const outcome of ['before', 'reserved', 'uncertain', 'failed', 'empty', 'publish', 'report', 'usd_ceiling']) {
    await scenario(`governed fixture ${outcome} settles or recovers without redispatch`, async () => {
      const { mock } = require('node:test');
      const { APPROVAL, createScoutIntelligenceFixture } = require('./helpers/scoutIntelligenceBridgeFixture');
      const scout = require('../services/maxReliability/scoutResearchCycle');
      const { createResearchObjectiveRunner, defaultRunCycle, cycleIdFor } = require('../services/maxReliability/researchObjectiveRunner');
      const grant = await install({ statement: APPROVAL });
      const caps = { usd: outcome === 'usd_ceiling' ? 0.2 : 1, calls: 10 };
      const contract = contractWith(caps);
      const root = await newRoot(caps, { contract });
      const env = { ...process.env, SCOUT_RESEARCH_LOOP: 'true', SCOUT_GOVERNED_INTELLIGENCE_BRIDGE: 'true' };
      const cycleId = cycleIdFor(root, 1);
      const searches = [];
      const transport = mock.method(scout, 'reportClaimedScoutIntelligenceBlock',
        createScoutIntelligenceFixture({ pool, searches, fault: () => outcome }));
      try {
        const advance = createResearchObjectiveRunner({ pool, env }).advance;
        const params = { tenantId: '10', rootTaskId: root, contract };
        const interrupted = ['before', 'reserved', 'uncertain'].includes(outcome);
        let report;
        if (interrupted) {
          await assert.rejects(advance(params), { code: 'scout_research_interrupted' });
          assert.equal((await defaultRunCycle(pool, env)(cycleId)).intelligenceDisposition, undefined,
            'a live task owner cannot be displaced by replay');
          const task = await tasks.getByLogicalKey({ tenantId: '10', logicalKey: `scout-intelligence:${cycleId}` });
          await pool.query(`UPDATE max_durable_execution_tasks SET lease_expires_at=clock_timestamp()-interval '1 second'
            WHERE id=$1 AND tenant_id='10'`, [task.id]);
          report = (await defaultRunCycle(pool, env)(cycleId)).intelligenceDisposition;
          assert.equal(report.replenishment.state, 'recovery_required');
          assert.equal(report.unresolved[0].reservations.length, outcome === 'before' ? 0 : 1);
          assert.equal((await tasks.get({ tenantId: '10', taskId: task.id })).fenceEpoch, task.fenceEpoch + 1);
        } else if (outcome === 'report') {
          await pool.query(`CREATE FUNCTION fixture_prevent_owned_report() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'synthetic owned report publication failure'; END $$;
            CREATE TRIGGER fixture_prevent_owned_report BEFORE UPDATE ON max_durable_execution_tasks
              FOR EACH ROW WHEN (NEW.state='awaiting_verification' AND NEW.execution_scope->>'kind'='scout_research_cycle')
              EXECUTE FUNCTION fixture_prevent_owned_report();`);
          try {
            await assert.rejects(advance(params), /synthetic owned report publication failure/);
          } finally {
            await pool.query(`DROP TRIGGER fixture_prevent_owned_report ON max_durable_execution_tasks;
              DROP FUNCTION fixture_prevent_owned_report();`);
          }
          const task = await tasks.getByLogicalKey({ tenantId: '10', logicalKey: `scout-intelligence:${cycleId}` });
          assert.equal(task.result_ref, null);
          await pool.query(`UPDATE max_durable_execution_tasks SET lease_expires_at=clock_timestamp()-interval '1 second'
            WHERE id=$1 AND tenant_id='10'`, [task.id]);
          report = (await defaultRunCycle(pool, env)(cycleId)).intelligenceDisposition;
          const recovered = await tasks.get({ tenantId: '10', taskId: task.id });
          assert.equal(recovered.fenceEpoch, task.fenceEpoch + 1);
          assert.deepEqual(recovered.result_ref.scoutResearch, report);
        } else if (outcome === 'publish') {
          await pool.query(`CREATE FUNCTION fixture_prevent_completed_publish() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'synthetic intelligence cycle publication failure'; END $$;
            CREATE TRIGGER fixture_prevent_completed_publish BEFORE UPDATE ON scout_research_only_cycles
              FOR EACH ROW WHEN (NEW.state='completed') EXECUTE FUNCTION fixture_prevent_completed_publish();`);
          try {
            await assert.rejects(advance(params), /synthetic intelligence cycle publication failure/);
          } finally {
            await pool.query(`DROP TRIGGER fixture_prevent_completed_publish ON scout_research_only_cycles;
              DROP FUNCTION fixture_prevent_completed_publish();`);
          }
          report = (await defaultRunCycle(pool, env)(cycleId)).intelligenceDisposition;
          assert.equal(report.summary.verified, 1);
        } else {
          report = (await advance(params)).disposition;
        }
        const rows = (await pool.query(`SELECT e.status, d.state, d.reserved_usd_micros FROM api_usage_events e
          JOIN scout_research_google_spend d ON d.api_usage_id=e.id WHERE d.grant_id=$1 ORDER BY e.created_at`,
        [grant.grantId])).rows;
        const expected = { before: [], reserved: ['reserved'], uncertain: ['uncertain'], failed: ['error'], empty: ['ok', 'ok'], publish: ['ok', 'ok'], report: ['ok', 'ok'], usd_ceiling: [] }[outcome];
        assert.deepEqual(rows.slice(2, 2 + expected.length).map(row => row.status), expected);
        assert.ok(rows.every(row => row.status === row.state));
        assert.deepEqual(await ledger(root), {
          micros: String(rows.reduce((sum, row) => sum + row.reserved_usd_micros, 0)), calls: rows.length,
        });
        assert.ok(Number((await ledger(root)).micros) <= caps.usd * 1e6);
        assert.equal(report.replenishment.status, outcome === 'empty' ? 'zero_yield' : ['report', 'publish'].includes(outcome) ? 'replenished' : 'blocked');
        if (outcome === 'usd_ceiling') {
          assert.equal(rows.length, 1, 'the unaffordable planner was refused before reservation');
          assert.equal(report.unresolved[0].reason, 'research_budget_exhausted');
        }
        assert.equal(report.admissionEligible, false);
        assert.equal(searches.length, { before: 0, reserved: 0, uncertain: 1, failed: 1, empty: 2, publish: 3, report: 3, usd_ceiling: 0 }[outcome]);
        const accounted = await ledger(root);
        assert.deepEqual((await defaultRunCycle(pool, env)(cycleId)).intelligenceDisposition, report);
        assert.deepEqual(await ledger(root), accounted);
        assert.equal(transport.mock.callCount(), 1);
      } finally { transport.mock.restore(); }
    });
  }
  }
  if (part === 'admission') {
  await scenario('admission integration: two Max-owned cycles verify compact readings, hold research and deduplicate', async () => {
    const { mock } = require('node:test');
    const { APPROVAL, QUERIES, createScoutIntelligenceFixture } = require('./helpers/scoutIntelligenceBridgeFixture');
    const scout = require('../services/maxReliability/scoutResearchCycle');
    const { createResearchObjectiveRunner, defaultRunCycle, cycleIdFor } = require('../services/maxReliability/researchObjectiveRunner');
    await pool.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-12-07-anchor-trigger-event-allocation.sql'), 'utf8'));
    const grant = await install({ statement: APPROVAL });
    const caps = { usd: 2, calls: 16 };
    const contract = contractWith(caps);
    const root = await newRoot(caps, { contract });
    const env = { ...process.env, SCOUT_RESEARCH_LOOP: 'true', SCOUT_GOVERNED_INTELLIGENCE_BRIDGE: 'true' };
    const searches = [];
    const placesBeforeAdmission = places.calls.length;
    const transport = mock.method(scout, 'reportClaimedScoutIntelligenceBlock',
      createScoutIntelligenceFixture({ pool, searches, admission: true }));
    try {
      const params = { tenantId: '10', rootTaskId: root, contract };
      const runner = () => createResearchObjectiveRunner({ pool, env, gapMs: 1, now: () => Date.now() + 2000 });
      const first = await runner().advance(params);
      assert.equal(first.reason, 'replenished', JSON.stringify(first));
      assert.equal(first.disposition.summary.researchQualified, 1);
      assert.equal(first.disposition.summary.qualificationRejected, 1);
      assert.equal(first.disposition.admissionEligible, false);
      const firstCycle = cycleIdFor(root, 1);
      const records = () => pool.query('SELECT record_kind,tenant_id,mission_id,cycle_id,evidence,provenance FROM anchor_trigger_event_records WHERE mission_id=$1 ORDER BY created_at,id', [research.missionId]);
      let rows = (await records()).rows;
      assert.equal(rows.filter((row) => row.record_kind === 'inventory_pending').length, 1);
      assert.equal(rows.filter((row) => row.record_kind === 'rejected').length, 1);
      assert.equal(rows.filter((row) => row.record_kind === 'delivered').length, 0);
      assert.equal(rows.find((row) => row.record_kind === 'inventory_pending').evidence.sourceInvestigation.finalUrl,
        'https://fixture.example/civic-center');
      assert.match(rows.find((row) => row.record_kind === 'inventory_pending').evidence.sourceInvestigation.sourceSha256, /^[a-f0-9]{64}$/);
      assert.ok(rows.every((row) => row.tenant_id === '10' && row.cycle_id === firstCycle));
      const researchSource = require('../services/scoutResearchMission').researchSource((await pool.query(
        'SELECT * FROM scout_research_missions WHERE id=$1 AND tenant_id=$2', [research.missionId, '10'])).rows[0]);
      const allocationStore = require('../services/anchorTriggerEventAllocationStore');
      assert.equal((await allocationStore.loadMissionAllocationState(pool, researchSource)).fulfillment.promotablePending, 0);
      await assert.rejects(allocationStore.processTriggerEventResearchCycle(pool, {
        source: researchSource, cycleId: 'forbidden-delivery', candidates: [],
      }), { code: 'research_only_delivery_forbidden' });
      await releaseNextResearchCycle(pool, h.actor, grant.grantId, 'fixture-second-admission-cycle');
      const second = await runner().advance(params);
      assert.equal(second.reason, 'zero_yield', JSON.stringify(second));
      assert.equal(second.disposition.summary.researchQualified, 0);
      assert.equal(second.disposition.summary.duplicates, 1);
      assert.equal(searches.find((s) => s.cycleId === cycleIdFor(root, 2)).query, QUERIES[1]);
      rows = (await records()).rows;
      assert.equal(rows.filter((row) => row.record_kind === 'inventory_pending').length, 1);
      assert.equal(rows.filter((row) => row.record_kind === 'delivered').length, 0);
      assert.ok(rows.some((row) => row.record_kind === 'duplicate'));
      assert.ok(rows.every((row) => row.tenant_id === '10'));
      const usage = (await pool.query(`SELECT e.provider,e.operation,e.status,e.tenant_id,e.mission_id
        FROM api_usage_events e JOIN scout_research_google_spend d ON d.api_usage_id=e.id WHERE d.grant_id=$1`, [grant.grantId])).rows;
      assert.equal(usage.length, caps.calls);
      assert.equal(usage.filter((row) => row.operation === 'scout_evidence_reader').length, 2);
      assert.ok(usage.every((row) => row.tenant_id === 10 && row.mission_id === research.missionId && row.status === 'ok'));
      assert.ok(second.accounting.spentUsd <= caps.usd);
      assert.equal((await defaultRunCycle(pool, env)(cycleIdFor(root, 2))).halted, 'research_only_cycle_already_claimed');
      assert.equal((await records()).rows.length, rows.length);
      assert.equal(await scout.readScoutResearchDisposition({ pool, tenantId: '11', taskId: second.disposition.taskId }), null);
      assert.equal(await count('SELECT count(*)::int n FROM scout_unenriched'), 0);
      assert.equal(places.calls.length, placesBeforeAdmission);
    } finally { transport.mock.restore(); }
  });
  }
  if (part === 'field_identity') {
    await stageResearch();
    await pool.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-12-07-anchor-trigger-event-allocation.sql'), 'utf8'));
    const { processTriggerEventResearchCycle, loadMissionAllocationState } = require('../services/anchorTriggerEventAllocationStore');
    const source = require('../services/scoutResearchMission').researchSource((await pool.query(
      'SELECT * FROM scout_research_missions WHERE id=$1', [research.missionId])).rows[0]);
    const category = 'opening_or_expansion';
    const candidate = (name, city, actorRole = 'facility_owner_or_operator') => {
      const fact = `${name} opened a new warehouse in ${city}, NH on December 1, 2026.`;
      const url = `https://fixture.example/${name.toLowerCase().replaceAll(' ', '-')}/${city.toLowerCase()}`;
      return { name, primaryTriggerCategory: category, triggerEvidence: {
        organizationName: name, facilityLocation: `${city}, NH`, actorRole,
        purchasingResponsibility: 'unconfirmed', eventDate: '2026-12-01',
        primaryTriggerCategory: category, discoveryChannel: 'trigger_event_public_web',
        evidenceUrl: url, evidenceSummary: fact, observedFacts: [fact],
        sourceInvestigation: { status: 'retrieved', evidenceAuthority: 'source_page_excerpt',
          finalUrl: url, freshness: 'fresh' },
      } };
    };
    await pool.query(`INSERT INTO companies(id,client_id,name,domain,website) VALUES
      ('field-crm',10,'Existing School','existing.example','https://existing.example'),
      ('field-foreign',11,'Foreign Operator','foreign.example','https://foreign.example')`);
    await pool.query(`ALTER TABLE prospects ADD COLUMN company text;
      UPDATE prospects SET company='Prospect Only Operator' WHERE id='owned-prospect'`);
    await pool.query(`INSERT INTO scout_unenriched(client_id,company,domain,website_url) VALUES
      (10,'Queued Warehouse','queued.example','https://queued.example')`);
    const grant = await install();
    await claimDirect('field-identity-claim');
    await pool.query(`INSERT INTO scout_research_candidates
      (tenant_id,research_mission_id,grant_id,cycle_number,company,name_key,domain)
      VALUES ('10',$1,$2,1,'Retained Operator','retained operator','retained.example')`,
    [research.missionId, grant.grantId]);
    await pool.query(`INSERT INTO anchor_trigger_event_records
      (id,tenant_id,mission_id,targeting_hash,record_kind,organization_key,evidence)
      VALUES('field-other-allocation','10','another-mission','other-hash','delivered','name:already allocated',
        '{"organizationName":"Already Allocated"}')`);
    const first = await processTriggerEventResearchCycle(pool, { source, cycleId: 'field-first', researchOnly: true,
      candidates: [candidate('Contractor Applicant', 'Manchester', 'contractor_or_vendor'),
        candidate('Parent Applicant', 'Manchester', 'other'),
        candidate('Existing School', 'Manchester'), candidate('Prospect Only Operator', 'Manchester'),
        candidate('Queued Warehouse', 'Manchester'),
        candidate('Retained Operator', 'Manchester'), candidate('Already Allocated', 'Manchester'),
        candidate('Foreign Operator', 'Manchester'), candidate('Granite Logistics', 'Manchester', 'tenant_or_occupant'),
        candidate('Granite Logistics', 'Nashua', 'tenant_or_occupant')] });
    assert.equal(first.rejected, 7);
    assert.equal(first.researchQualified, 3, 'a foreign tenant identity and two distinct facilities remain separate held records');
    assert.equal(first.admitted, 0);
    const held = (await pool.query(`SELECT organization_key,evidence,provenance FROM anchor_trigger_event_records
      WHERE mission_id=$1 AND record_kind='inventory_pending' ORDER BY organization_key`, [research.missionId])).rows;
    assert.equal(held.length, 3);
    assert.equal(new Set(held.filter(row => row.evidence.organizationName === 'Granite Logistics').map(row => row.organization_key)).size, 2);
    assert.ok(held.every(row => row.provenance.researchOnly && row.provenance.purchasingResponsibility === 'unconfirmed'));
    assert.ok(held.filter(row => row.evidence.organizationName === 'Granite Logistics')
      .every(row => row.evidence.actorRole === 'tenant_or_occupant'));
    const blocked = (await pool.query(`SELECT reason,provenance FROM anchor_trigger_event_records
      WHERE mission_id=$1 AND record_kind='rejected'`, [research.missionId])).rows;
    assert.equal(blocked.length, 7);
    assert.equal(blocked.filter(row => row.reason === 'actor_role_not_buyer').length, 2);
    assert.equal(blocked.filter(row => row.reason === 'existing_cross_channel_identity').length, 5);
    assert.deepEqual(new Set(blocked.flatMap(row => row.provenance.crossChannel?.matches.map(match => match.channel) || [])),
      new Set(['crm', 'crm_prospect', 'enrichment_queue', 'research_candidates', 'allocation']));
    const second = await processTriggerEventResearchCycle(pool, { source, cycleId: 'field-second', researchOnly: true,
      candidates: [candidate('Granite Logistics', 'Manchester'), candidate('Granite Logistics', 'Nashua')] });
    assert.equal(second.duplicates, 2);
    assert.equal(second.researchQualified, 0);
    assert.equal((await loadMissionAllocationState(pool, source)).fulfillment.promotablePending, 0);
    assert.equal(await count("SELECT count(*)::int n FROM anchor_trigger_event_records WHERE record_kind='delivered' AND mission_id=$1", [research.missionId]), 0);
    assert.equal(await count('SELECT count(*)::int n FROM scout_unenriched'), 1);
    assert.equal(await count('SELECT count(*)::int n FROM prospects'), 1);
    assert.equal(deny.attempts(), 0);
  }
  if (part === 'admission_recovery') {
  await pool.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-12-07-anchor-trigger-event-allocation.sql'), 'utf8'));
  await scenario('lost Evidence Reader response is fully charged, blocked, and never redispatched', async () => {
    const { mock } = require('node:test');
    const { APPROVAL, createScoutIntelligenceFixture } = require('./helpers/scoutIntelligenceBridgeFixture');
    const scout = require('../services/maxReliability/scoutResearchCycle');
    const { createResearchObjectiveRunner, defaultRunCycle, cycleIdFor } = require('../services/maxReliability/researchObjectiveRunner');
    const grant = await install({ statement: APPROVAL });
    const caps = { usd: 1, calls: 10 };
    const contract = contractWith(caps);
    const root = await newRoot(caps, { contract });
    const env = { ...process.env, SCOUT_RESEARCH_LOOP: 'true', SCOUT_GOVERNED_INTELLIGENCE_BRIDGE: 'true' };
    const readerDispatches = [];
    const transport = mock.method(scout, 'reportClaimedScoutIntelligenceBlock',
      createScoutIntelligenceFixture({ pool, searches: [], admission: true, readerOutcome: 'uncertain', readerDispatches }));
    try {
      const result = await createResearchObjectiveRunner({ pool, env }).advance({ tenantId: '10', rootTaskId: root, contract });
      assert.equal(result.disposition.replenishment.status, 'blocked');
      assert.ok(result.disposition.unresolved.some((row) => row.reason === 'evidence_reader_uncertain'));
      assert.equal(readerDispatches.length, 1);
      const rows = (await pool.query(`SELECT e.status,d.reserved_usd_micros FROM api_usage_events e
        JOIN scout_research_google_spend d ON d.api_usage_id=e.id WHERE d.grant_id=$1 AND e.operation='scout_evidence_reader'`, [grant.grantId])).rows;
      assert.equal(rows.length, 1);
      assert.equal(rows[0].status, 'uncertain');
      assert.ok(Number(rows[0].reserved_usd_micros) > 0);
      assert.equal((await defaultRunCycle(pool, env)(cycleIdFor(root, 1))).halted, 'research_only_cycle_already_claimed');
      assert.equal(readerDispatches.length, 1);
      assert.equal((await ledger(root)).calls, result.accounting.calls);
      assert.equal((await pool.query('SELECT count(*)::int n FROM anchor_trigger_event_records')).rows[0].n, 0);
    } finally { transport.mock.restore(); }
  });
  await scenario('owned report publication recovery reuses persisted admission without another provider call', async () => {
    const { mock } = require('node:test');
    const { APPROVAL, createScoutIntelligenceFixture } = require('./helpers/scoutIntelligenceBridgeFixture');
    const scout = require('../services/maxReliability/scoutResearchCycle');
    const { createResearchObjectiveRunner, defaultRunCycle, cycleIdFor } = require('../services/maxReliability/researchObjectiveRunner');
    await pool.query(fs.readFileSync(path.join(__dirname, '../migrations/2026-12-07-anchor-trigger-event-allocation.sql'), 'utf8'));
    const grant = await install({ statement: APPROVAL });
    const caps = { usd: 1, calls: 8 };
    const contract = contractWith(caps);
    const root = await newRoot(caps, { contract });
    const env = { ...process.env, SCOUT_RESEARCH_LOOP: 'true', SCOUT_GOVERNED_INTELLIGENCE_BRIDGE: 'true' };
    const readerDispatches = [];
    const transport = mock.method(scout, 'reportClaimedScoutIntelligenceBlock',
      createScoutIntelligenceFixture({ pool, searches: [], admission: true, readerDispatches }));
    const cycleId = cycleIdFor(root, 1);
    try {
      await pool.query(`CREATE FUNCTION fixture_prevent_admission_report() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'synthetic admission report publication failure'; END $$;
        CREATE TRIGGER fixture_prevent_admission_report BEFORE UPDATE ON max_durable_execution_tasks
          FOR EACH ROW WHEN (NEW.state='awaiting_verification' AND NEW.execution_scope->>'kind'='scout_research_cycle')
          EXECUTE FUNCTION fixture_prevent_admission_report();`);
      try {
        await assert.rejects(createResearchObjectiveRunner({ pool, env }).advance({ tenantId: '10', rootTaskId: root, contract }),
          /synthetic admission report publication failure/);
      } finally {
        await pool.query(`DROP TRIGGER fixture_prevent_admission_report ON max_durable_execution_tasks;
          DROP FUNCTION fixture_prevent_admission_report();`);
      }
      assert.equal(readerDispatches.length, 1);
      const task = await tasks.getByLogicalKey({ tenantId: '10', logicalKey: `scout-intelligence:${cycleId}` });
      await pool.query(`UPDATE max_durable_execution_tasks SET lease_expires_at=clock_timestamp()-interval '1 second'
        WHERE id=$1 AND tenant_id='10'`, [task.id]);
      const replay = await defaultRunCycle(pool, env)(cycleId);
      assert.equal(replay.intelligenceDisposition.replenishment.status, 'replenished');
      assert.equal(readerDispatches.length, 1);
      assert.equal((await ledger(root)).calls, caps.calls);
      const records = (await pool.query('SELECT record_kind FROM anchor_trigger_event_records WHERE mission_id=$1', [research.missionId])).rows;
      assert.equal(records.filter((row) => row.record_kind === 'inventory_pending').length, 1);
      assert.equal(records.filter((row) => row.record_kind === 'delivered').length, 0);
    } finally { transport.mock.restore(); }
  });
  }

}

}
