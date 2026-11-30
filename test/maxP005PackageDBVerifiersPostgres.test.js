'use strict';
/**
 * MAX-P0-005 Package D-B -- outcome verifiers on real PostgreSQL (representative behavior, not permutations).
 *
 * Exercises the Scout verification workflow through the REAL registry/catalog/composite: observe -> recommend -> verify, where
 * discovery must establish qualified, unique, net-new, non-synthetic, tenant-owned prospects, not merely count rows. Provider and
 * inbound adapters are exercised with a test-only composite; they are not reachable from the production registry.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
const registry = require('../services/maxReliability/outcomeVerifiers/registry');
const catalog = require('../services/maxReliability/outcomeVerifiers/catalog');
const { createCompositeSource } = require('../services/maxReliability/outcomeVerifiers/composite');

const T = '10'; const OTHER = '11';
const testSource = createCompositeSource({ id: 'ovr:composite:test:v1', testOnly: true });
let fx; let saved; let flag;

before(async () => {
  fx = await F.setup('d-b-');
  await fx.pool.query(`
    CREATE TABLE prospects(id SERIAL PRIMARY KEY, client_id INTEGER NOT NULL, company_id INTEGER, email TEXT, phone TEXT, website TEXT, source TEXT, is_synthetic BOOLEAN NOT NULL DEFAULT false,
      icp_score NUMERIC, status TEXT, service_area_match TEXT, do_not_contact BOOLEAN DEFAULT false, ao_outreach_review_required BOOLEAN NOT NULL DEFAULT false,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now());
    CREATE TABLE touchpoints(id SERIAL PRIMARY KEY, client_id INTEGER, action_type TEXT, outcome TEXT, external_ref TEXT, created_at TIMESTAMPTZ DEFAULT now());`);
  saved = { env: process.env.MAX_OBJECTIVE_VERIFIERS, v: fx.authority.resolveVerdictSource, p: fx.authority.resolvePredicateRequirement };
  flag = 'true'; process.env.MAX_OBJECTIVE_VERIFIERS = flag;
  fx.authority.resolveVerdictSource = (id) => (id === testSource.id ? testSource : registry.resolveVerdictSource(id));
  fx.authority.resolvePredicateRequirement = (p) => registry.resolvePredicateRequirement(p)
    || (catalog.resolve(p, { testOnly: true }) ? (({ kind, requiredLevel, subjectStep }) => ({ kind, requiredLevel, subjectStep }))(catalog.resolve(p, { testOnly: true })) : null);
});
after(async () => { if (saved.env === undefined) delete process.env.MAX_OBJECTIVE_VERIFIERS; else process.env.MAX_OBJECTIVE_VERIFIERS = saved.env; await fx.close(); });

const SOURCE = registry.COMPOSITE_ID;
const prospect = async (client, f = {}) => (await fx.q(
  `INSERT INTO prospects (client_id, email, phone, website, source, icp_score, status, service_area_match, do_not_contact, company_id, created_at, is_synthetic)
   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING id::text AS id`,
  [client, 'email' in f ? f.email : `x${Math.random().toString(36).slice(2)}@acme-${Math.random().toString(36).slice(2)}.test`, f.phone || null, f.website || null, f.source || 'places', f.icp ?? 82, f.status || 'cold',
    'area' in f ? f.area : 'manchester', f.dnc || false, f.company ?? null, f.createdAt || new Date(Date.now() + 5000), f.synthetic === true]))[0].id;
const HOUR = F.HOUR;
const contractFor = (predicates) => F.contract({ successPredicates: predicates });
const state = (id) => fx.state(id);
const run = async (o, taskId, sourceId = SOURCE) => fx.verdict(o, taskId, sourceId);
const detail = async (taskId) => (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event IN ('objective_verdict_applied') ORDER BY id DESC LIMIT 1", [taskId]))[0];
const eventsOf = (taskId) => fx.q("SELECT event, detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event LIKE 'objective_verif%' OR (task_id=$1 AND event='objective_verdict_applied') ORDER BY id", [taskId]);
/** observe reported + verified through the real composite; returns the verdict. */
async function observe(o, resultRef) { await fx.report(o.tenantId, o.observe, resultRef); return run(o, o.observe); }

test('DB-1 Scout workflow end to end: qualified unique discovery verifies observe, recommend and the verifier, and the objective can complete', async () => {
  const o = await fx.admitted(T);
  const a = await prospect(T, { website: 'https://www.alpha-law.test/contact', phone: '603-555-0101' });
  const b = await prospect(T, { website: 'alpha-law.test', phone: '603-555-0102' }); // same business as `a`
  const c = await prospect(T, { website: 'beta-cpa.test', phone: '603-555-0103' });
  const v1 = await observe(o, { prospectIds: [a, b, c], count: 2 });
  assert.equal(v1.applied, true); assert.equal(await state(o.observe), 'completed');
  const refs = (await detail(o.observe)).detail.evidenceRefs;
  assert.deepEqual(refs.sort(), [`prospect:${a}`, `prospect:${c}`].sort(), 'the duplicate business counts once and only qualified prospects are cited');
  await fx.report(T, o.recommend, { recommendations: [{ prospectId: a }, { prospectId: c, rationale: 'owner reachable' }] });
  assert.equal((await run(o, o.recommend)).applied, true);
  await fx.report(T, o.verify, { ok: true });
  const final = await run(o, o.verify);
  assert.equal(final.applied, true); assert.equal(await state(o.verify), 'completed');
  assert.ok(registry.resolveVerdictSource(SOURCE));
});

test('DB-2 counting is not verification: unqualified, duplicate, do-not-contact, unreachable and unidentified rows do not count; an inflated claim is contradicted', async () => {
  const o = await fx.admitted(T);
  const good = await prospect(T, { website: 'good-firm.test', phone: '1' });
  const low = await prospect(T, { website: 'low.test', icp: 40, phone: '1' });
  const dnc = await prospect(T, { website: 'dnc.test', dnc: true, phone: '1' });
  const noContact = await prospect(T, { website: 'nocontact.test', email: null });
  const noArea = await prospect(T, { website: 'noarea.test', area: '', phone: '1' });
  const noIdent = await prospect(T, { email: 'owner@gmail.com', phone: '1' }); // free-mail only: no business identity
  const ok = await observe(o, { prospectIds: [good, low, dnc, noContact, noArea, noIdent] });
  assert.equal(ok.applied, true);
  assert.deepEqual((await detail(o.observe)).detail.evidenceRefs, [`prospect:${good}`]);
  const o2 = await fx.admitted(T);
  const g2 = await prospect(T, { website: 'two-a.test', phone: '1' }); const g3 = await prospect(T, { website: 'two-b.test', phone: '1' });
  const inflated = await observe(o2, { prospectIds: [g2, g3], count: 5 });
  assert.equal(await state(o2.observe), 'failed', 'a claim that exceeds the verified set is contradicted, not completed');
});

test('DB-3 nothing qualifies, a business the tenant already knew, or a pre-objective row: contradicted and never completed', async () => {
  const o = await fx.admitted(T);
  const known = await prospect(T, { website: 'longtime-client.test', phone: '1', createdAt: new Date(Date.now() - 30 * 86400_000) });
  const dup = await prospect(T, { website: 'longtime-client.test', phone: '1' }); // new row, but the tenant already had this business
  const old = await prospect(T, { website: 'old-row.test', phone: '1', createdAt: new Date(Date.now() - 86400_000) });
  await observe(o, { prospectIds: [dup, old] });
  assert.equal(await state(o.observe), 'failed');
  assert.ok(known);
  assert.notEqual(await state(o.observe), 'completed');
});

test('DB-4 synthetic evidence is never verified: fixture rows and a synthetic provenance marker are unverifiable and escalate', async () => {
  const o = await fx.admitted(T);
  const fixture = await prospect(T, { website: 'fixture-co.test', phone: '1', source: 'fixture' });
  await observe(o, { prospectIds: [fixture] });
  assert.equal(await state(o.observe), 'escalated');
  const o2 = await fx.admitted(T);
  const real = await prospect(T, { website: 'real-co.test', phone: '1' });
  await observe(o2, { prospectIds: [real], provenance: 'synthetic_fixture' });
  assert.equal(await state(o2.observe), 'escalated');
});

test('N1 a prospect flagged is_synthetic never qualifies, whatever its source, provenance or do_not_contact', async () => {
  const o = await fx.admitted(T);
  const flagged = await prospect(T, { website: 'flagged.test', phone: '1', source: 'places', dnc: false, synthetic: true });
  const real = await prospect(T, { website: 'real-n1.test', phone: '1' });
  await observe(o, { prospectIds: [flagged, real] });
  assert.equal(await state(o.observe), 'completed');
  assert.deepEqual((await detail(o.observe)).detail.evidenceRefs, [`prospect:${real}`], 'only the non-synthetic prospect is cited');
  const p = await fx.admitted(T);
  const only = await prospect(T, { website: 'only-flagged.test', phone: '1', source: 'places', synthetic: true });
  await observe(p, { prospectIds: [only] });
  assert.equal(await state(p.observe), 'escalated', 'synthetic-only evidence is unverifiable, never verified');
});

test('DB-5 tenant isolation: another tenant\'s prospect cannot be claimed or leaked, and cannot make a claim verified', async () => {
  const o = await fx.admitted(T);
  const foreign = await prospect(OTHER, { website: 'foreign.test', phone: '1' });
  const mine = await prospect(T, { website: 'mine.test', phone: '1' });
  await observe(o, { prospectIds: [mine, foreign] });
  assert.equal(await state(o.observe), 'failed', 'a claimed id that is not in this tenant is absent, whoever owns it');
  const events = JSON.stringify(await eventsOf(o.observe));
  assert.ok(!events.includes(foreign) || !events.includes('foreign.test'), 'no foreign data is recorded');
});

test('DB-6 insufficient evidence is unverifiable or contradicted, never verified: missing locator, absent prospects, oversized claim', async () => {
  const a = await fx.admitted(T); await observe(a, { note: 'done' });
  assert.equal(await state(a.observe), 'escalated');
  const b = await fx.admitted(T); await observe(b, { prospectIds: ['999999'] });
  assert.equal(await state(b.observe), 'failed');
  const c = await fx.admitted(T); await observe(c, { prospectIds: Array.from({ length: 51 }, (_, i) => String(1000 + i)) });
  assert.equal(await state(c.observe), 'escalated');
});

test('DB-7 deliverable check: a recommendation outside the independently verified set is contradicted; a malformed deliverable is unverifiable', async () => {
  const o = await fx.admitted(T);
  const good = await prospect(T, { website: 'rec-good.test', phone: '1' });
  const weak = await prospect(T, { website: 'rec-weak.test', phone: '1', icp: 30 });
  await observe(o, { prospectIds: [good] });
  await fx.report(T, o.recommend, { recommendations: [{ prospectId: good }, { prospectId: weak }] });
  await run(o, o.recommend);
  assert.equal(await state(o.recommend), 'failed');
  const p = await fx.admitted(T);
  const g2 = await prospect(T, { website: 'rec-good2.test', phone: '1' });
  await observe(p, { prospectIds: [g2] });
  await fx.report(T, p.recommend, { recommendations: 'everything is fine' });
  await run(p, p.recommend);
  assert.equal(await state(p.recommend), 'escalated');
});

test('DB-8 unauthorized verification: default-off registry, unknown predicate, and test-only predicates are refused by production authority', async () => {
  assert.equal(registry.resolveVerdictSource(SOURCE, {}), null);
  assert.equal(registry.resolveVerdictSource(SOURCE, { MAX_OBJECTIVE_VERIFIERS: 'false' }), null);
  assert.equal(registry.resolveVerdictSource('ovr:composite:test:v1', { MAX_OBJECTIVE_VERIFIERS: 'true' }), null, 'a test source is never in the production registry');
  assert.equal(registry.resolvePredicateRequirement('provider_message_delivered', { MAX_OBJECTIVE_VERIFIERS: 'true' }), null);
  assert.equal(registry.resolvePredicateRequirement('constructor', { MAX_OBJECTIVE_VERIFIERS: 'true' }), null);
  const o = await fx.admitted(T, contractFor(['lead_list_ready', 'some_unlisted_predicate']));
  const p = await prospect(T, { website: 'x-unlisted.test', phone: '1' });
  await fx.report(T, o.observe, { prospectIds: [p] });
  const r = await run(o, o.observe);
  assert.equal(r.outcome, 'unverifiable'); assert.equal(await state(o.observe), 'escalated', 'an unknown predicate can never verify');
  const x = await fx.admitted(T);
  await fx.report(T, x.observe, { prospectIds: [] });
  await assert.rejects(() => run(x, x.observe, 'ovr:nope:v9'), F.code('objective_verdict_source_untrusted'));
});

test('DB-9 internal mutation: a committed objective change verifies; a stale or different state contradicts the claim', async () => {
  const o = await fx.admitted(T, contractFor(['lead_list_ready', 'objective_state_committed']));
  const p = await prospect(T, { website: 'mut-ok.test', phone: '1' });
  await observe(o, { prospectIds: [p] });
  await fx.q("UPDATE operator_objectives SET current_phase='shortlisted', updated_at=now() + interval '1 second' WHERE id=$1", [o.objective.id]);
  await fx.report(T, o.recommend, { mutation: { objectiveId: String(o.objective.id), expect: { currentPhase: 'shortlisted' } } });
  assert.equal((await run(o, o.recommend)).applied, true);
  const q = await fx.admitted(T, contractFor(['lead_list_ready', 'objective_state_committed']));
  const p2 = await prospect(T, { website: 'mut-bad.test', phone: '1' });
  await observe(q, { prospectIds: [p2] });
  await fx.report(T, q.recommend, { mutation: { objectiveId: String(q.objective.id), expect: { currentPhase: 'never-happened' } } });
  await run(q, q.recommend);
  assert.equal(await state(q.recommend), 'failed');
});

test('N2 internal mutation evidence must be the family\'s own objective, not another objective of the same tenant', async () => {
  const o = await fx.admitted(T, contractFor(['lead_list_ready', 'objective_state_committed']));
  const sibling = await fx.newObjective(T); // same tenant, different objective, in exactly the state the claim expects
  await fx.q("UPDATE operator_objectives SET current_phase='shortlisted', updated_at=now() + interval '1 second' WHERE id=$1", [sibling.objective.id]);
  const p = await prospect(T, { website: 'n2.test', phone: '1' });
  await observe(o, { prospectIds: [p] });
  await fx.report(T, o.recommend, { mutation: { objectiveId: String(sibling.objective.id), expect: { currentPhase: 'shortlisted' } } });
  await run(o, o.recommend);
  assert.equal(await state(o.recommend), 'escalated', 'a claim about another objective cannot verify');
});

test('DB-10 a contract with no predicate about a specialist step cannot verify that step (fail closed, nothing consumed)', async () => {
  const o = await fx.admitted(T, contractFor(['objective_state_committed']));
  await fx.report(T, o.observe, { prospectIds: [] });
  await assert.rejects(() => run(o, o.observe), F.code('objective_verdict_no_applicable_predicate'));
  assert.equal(await state(o.observe), 'awaiting_verification');
});

/** Provider/inbound: real flow. observe is verified normally; the claim is attached to the recommend step, whose verdict is the subject. */
async function providerCase(predicate, claim, { touch = null } = {}) {
  const o = await fx.admitted(T, contractFor(['lead_list_ready', predicate]));
  const p = await prospect(T, { website: `pv-${Math.random().toString(36).slice(2)}.test`, phone: '1' });
  await fx.report(T, o.observe, { prospectIds: [p] }); await run(o, o.observe, testSource.id);
  if (claim) {
    await fx.withReplica((c) => c.query(`INSERT INTO max_external_action_claims (tenant_id, idempotency_key, action_kind, request_fingerprint, state, provider, provider_ref, correlation_id, owner_token, task_id,
        dispatch_attempted_at, acknowledged_at, verified_at) VALUES ($1,$2,'send_email',$3,$4,'brevo',$5,$6,'w',$7,now(),$8,$9)`,
    [T, `k-${Math.random()}`, 'a'.repeat(64), claim.state, claim.ref === undefined ? 'msg-1' : claim.ref, claim.corr || 'corr-1', o.recommend, claim.ack === false ? null : new Date(), claim.verifiedAt ? new Date() : null]));
  }
  if (touch) await fx.q('INSERT INTO touchpoints (client_id, action_type, outcome, external_ref) VALUES ($1,$2,$3,$4)', touch);
  await fx.report(T, o.recommend, { sent: true });
  // An unresolved claim (dispatch_attempted / outcome_unknown) is already escalated by the store before any verifier runs; the verdict call is then refused.
  try { await run(o, o.recommend, testSource.id); } catch (e) { assert.match(`${e.code} ${e.message}`, /not awaiting verification|external_action_unresolved/); }
  return { o, st: await state(o.recommend) };
}

test('DB-11 level model: acceptance is not delivery; dispatch_attempted/outcome_unknown are unverifiable; failed_definitive is contradicted', async () => {
  assert.equal((await providerCase('provider_request_accepted', { state: 'provider_acknowledged' })).st, 'completed');
  assert.equal((await providerCase('provider_message_delivered', { state: 'provider_acknowledged' })).st, 'awaiting_verification', 'L1 never satisfies an L2 predicate');
  assert.equal((await providerCase('provider_message_delivered', { state: 'verified', verifiedAt: true })).st, 'completed');
  assert.equal((await providerCase('provider_message_delivered', { state: 'outcome_unknown' })).st, 'escalated');
  assert.equal((await providerCase('provider_request_accepted', { state: 'dispatch_attempted', ref: null })).st, 'escalated');
  assert.equal((await providerCase('provider_request_accepted', { state: 'failed_definitive' })).st, 'failed');
  assert.equal((await providerCase('provider_request_accepted', null)).st, 'escalated', 'no claim at all cannot establish acceptance');
});

test('DB-12 inbound effect needs a persisted, correlated, same-tenant observation; delivery alone is not a business outcome', async () => {
  const claim = { state: 'verified', verifiedAt: true, corr: 'corr-in-1' };
  assert.equal((await providerCase('customer_response_received', claim)).st, 'awaiting_verification', 'no inbound observation yet: pending');
  assert.equal((await providerCase('customer_response_received', { ...claim, corr: 'corr-in-2' }, { touch: [OTHER, 'inbound_reply', 'positive', 'corr-in-2'] })).st, 'awaiting_verification', 'another tenant\'s touchpoint is ignored');
  assert.equal((await providerCase('customer_response_received', { ...claim, corr: 'corr-in-3' }, { touch: [T, 'inbound_reply', 'positive', 'corr-in-3'] })).st, 'completed');
});

test('DB-13 date and numeric normalization: numeric scores arrive as strings and timestamps as ISO text; garbage is absent, never zero or now', () => {
  const E = require('../services/maxReliability/outcomeVerifiers/evidence');
  assert.equal(E.toNum('85.0'), 85); assert.equal(E.toNum('12345678901234'), 12345678901234); assert.equal(E.toNum(7), 7);
  for (const bad of ['abc', '', null, undefined, NaN, Infinity, '1e999x']) assert.equal(E.toNum(bad), null);
  assert.equal(E.toIso(new Date('2026-12-01T10:00:00Z')), '2026-12-01T10:00:00.000Z');
  assert.equal(E.toIso('2026-12-01T10:00:00+02:00'), '2026-12-01T08:00:00.000Z');
  for (const bad of ['', 'not a date', null, undefined, new Date('x')]) assert.equal(E.toIso(bad), null);
  assert.ok(E.ref('claim', 'x'.repeat(300)).length <= 120);
});
