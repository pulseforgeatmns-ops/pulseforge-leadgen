'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createStructuredMission, freezeStructuredMission } = require('../packages/acquisition-mission/StructuredMission');
const { createExistingCrmScoutRunner } = require('../packages/max/workspace/ScoutDiscoveryExecutor');
const { runMaxPrioritization } = require('../packages/max/workspace/MaxPrioritizationExecutor');
const { buildMissionBoundCandidates } = require('../packages/max/workspace/EmmettMissionCandidates');
const { buildRecord, recordHash } = require('../services/acquisitionCandidateDecision');
const { bindPriorities } = require('../services/anchorV3CrmHandoff');
const v3 = require('../services/anchorV3');

const tenantId = '10', prospectId = 'a7831c4e-0404-4eb3-811b-a173d9281015';
const companyId = '7d9716d6-abfb-4016-ac91-97fbdd69b70b';
const email = 'officelead@sampleproperty.invalid', name = 'Sample Property';
const now = new Date(), at = now.toISOString();
function fixture(candidateId = prospectId) {
  const scope = { tenantId, candidateId, prospectId, companyId };
  const evidence = [
    { id: 'role', kind: 'verified_role', statement: 'The vice president manages the investment properties.' },
    { id: 'site', kind: 'facility_operator', statement: '100 Example Street has a shared elevator floor.' },
  ].map(e => ({ ...scope, ...e, source: 'company website', observedAt: at }));
  const review = { candidateId, prospectId, companyId, catalog: v3.DIGEST, email,
    channel: 'direct', series: 'property', firstNameConfirmed: true, offerConfirmed: true,
    validUntil: new Date(+now + 86400000).toISOString(),
    fields: { Property: { value: '100 Example Street', evidenceId: 'site' },
      'Shared area': { value: 'elevator floor', evidenceId: 'site' } } };
  const plan = freezeStructuredMission(createStructuredMission({ tenantId, objective: 'Common area cleaning',
    market: { segment: 'Property management' }, geography: { region: 'NH' },
    anchorV3: v3.DIGEST, anchorV3Reviews: [review] }));
  const admission = { prospectId, companyId, recipientEmail: email };
  const mission = { id: 'child', orchestrationMissionId: 'source', tenantId, clientId: 10,
    objective: plan.objective, structuredMission: plan, stage: 'discover',
    crmPreparation: { preparationOnly: true, providerCalls: 0, admissions: [admission] } };
  const crm = { id: prospectId, prospect_id: prospectId, company_id: companyId, client_id: 10,
    company_name: name, company_domain: 'sampleproperty.invalid', first_name: 'Alex', email,
    email_status: 'valid', email_verified: true, verified_at: now, email_verification_method: 'bouncer',
    enrichment_provenance: { email: { source: 'website_email' } }, ao_outreach_review_required: false };
  const record = buildRecord({ ...scope, missionId: 'source', disposition: 'pursue', evidence,
    targetingRationale: evidence[0].statement, facilityContext: { vertical: 'property_management',
      facilityBuyer: true, anchorV3: review } });
  const original = { tenant_id: tenantId, candidate_id: candidateId, company_id: companyId,
    prospect_id: prospectId, mission_id: 'source', disposition: 'pursue', record, record_hash: recordHash(record) };
  const decisions = [original];
  const sources = evidence.map(e => ({ id: e.id, tenant_id: tenantId, body: { ...e },
    metadata: { paigeEvidenceStatus: 'verified', verifiedBy: 'reviewer', sourceSystem: 'company',
      sourceRecordId: e.id, verifiedAt: at } }));
  const pool = { async query(sql, args) {
    if (sql.includes('to_regclass')) return { rows: [{ t: 'decisions' }] };
    if (sql.includes('FROM acquisition_candidate_decisions')) {
      assert.deepEqual(args, [tenantId, candidateId]);
      return { rows: decisions.slice(-1) };
    }
    if (sql.includes('FROM knowledge_evidence')) return { rows: sources };
    if (sql.includes('INSERT INTO acquisition_candidate_decisions')) {
      const [id, tenant_id, candidate_id, prospect_id, company_id, mission_id, program_id, disposition, json, record_hash] = args;
      decisions.push({ id, tenant_id, candidate_id, prospect_id, company_id, mission_id, program_id,
        disposition, record: JSON.parse(json), record_hash });
      return { rows: [{ id }] };
    }
    if (sql.includes('FROM prospects p JOIN companies')) return { rows: [crm] };
    throw Error(sql);
  } };
  const fit = { id: prospectId, prospectId, companyId, name, website: crm.company_domain,
    location: 'Nashua, NH', readinessState: 'unknown', buyerReadiness: 'unknown', signals: [],
    evidenceRefs: [{ id: 'crm_' + prospectId, entityId: prospectId, source: 'crm:' + prospectId,
      label: 'Reviewed CRM record', observedAt: at, provenance: { kind: 'existing_crm' } }] };
  const run = createExistingCrmScoutRunner({ payload: { fitCandidates: [fit], candidateUniverse: [fit],
    qualifiedCount: 1, candidateCount: 1, discoveryStatus: 'complete', source: 'explicit_approved_existing_crm' } });
  async function rank() {
    const discovery = (await run(mission, { pool, contributions: [], operatorId: 'reviewer' })).payload;
    const result = await runMaxPrioritization({ mission, pool, specialistInput: { structuredMission: plan, discovery } });
    return { discovery, max: result.contributions };
  }
  const crmByProspectId = new Map([[prospectId, crm], [companyId, crm]]);
  return { mission, plan, review, admission, sources, decisions, pool, crm, rank, crmByProspectId };
}
function contribution(specialist, kind, payload) {
  return { id: kind, tenantId, missionId: 'child', specialist, kind, payload, at };
}

for (const key of [prospectId, companyId]) {
  test('existing CRM to Max and Emmett preserves reviewed ' + (key === prospectId ? 'contact' : 'company') + ' key', async () => {
    const f = fixture(key);
    const { discovery, max } = await f.rank();
    assert.equal(discovery.rankedProspects[0].id, companyId);
    assert.equal(max.rankedTargets.length, 1);
    const [target] = max.rankedTargets;
    assert.deepEqual([target.candidateId, target.prospectId, target.companyId], [key, prospectId, companyId]);
    assert.equal(target.rationale, f.sources[0].body.statement);
    assert.deepEqual(target.evidence.map(e => e.id), ['role', 'site']);
    assert.equal(f.decisions.length, 2);
    assert.equal(f.decisions[1].mission_id, 'child');
    assert.equal(f.decisions[1].disposition, 'pursue');
    const variants = [{ candidateId: key, companyId, companyName: name, bindingScope: 'prospect',
      subject: 'Sample property', body: 'Who handles cleaning at the building?' }];
    const items = [contribution('scout', 'discovery', discovery), contribution('max', 'prioritization', max),
      contribution('paige', 'variants', { variants })];
    const build = () => buildMissionBoundCandidates(f.mission, items, f);
    const [item] = build();
    assert.deepEqual([item.candidateId, item.companyId, item.crmProspectId, item.email, item.paige.candidateId],
      [key, companyId, prospectId, email, key]);
    variants[0].candidateId = 'another-person';
    assert.throws(build, /crm_variant/);
    variants[0].candidateId = key;
    assert.equal(buildMissionBoundCandidates(f.mission, items)[0].email, null);
    for (const change of [{ email: 'other@sampleproperty.invalid' }, { client_id: 21 },
      { prospect_id: 'changed' }, { company_id: 'changed' }, { do_not_contact: true },
      { ao_outreach_review_required: true }, { email_verified: false }]) {
      f.crmByProspectId.set(prospectId, { ...f.crm, ...change });
      assert.throws(build, /crm_recipient/);
    }
    f.crmByProspectId.delete(prospectId);
    assert.throws(build, /crm_recipient/);
    assert.deepEqual(buildMissionBoundCandidates(f.mission, items.slice(0, 1), f), []);
  });
}

test('recheck the authoritative evidence, including removals', async () => {
  const f = fixture();
  f.sources.pop();
  await assert.rejects(f.rank(), /anchor_v3_crm_evidence/);
  assert.equal(f.decisions.length, 1);
});

test('reject unreviewed identities, wrong mission, held decisions and ambiguous rows before writing', async () => {
  for (const mutate of [
    f => { f.mission.tenantId = '21'; }, f => { f.mission.crmPreparation.providerCalls = 1; },
    f => { f.admission.prospectId = 'other'; }, f => { f.admission.recipientEmail = 'changed'; },
    f => { f.mission.crmPreparation.admissions.push(f.admission); },
    f => { f.decisions.length = 0; }, f => { f.decisions[0].disposition = 'defer'; },
    f => { f.decisions[0].record.targetingRationale = 'unverified'; },
    f => { f.mission.orchestrationMissionId = 'other'; }, f => { f.decisions[0].tenant_id = '21'; },
  ]) {
    const f = fixture();
    mutate(f);
    const before = f.decisions.length;
    await assert.rejects(bindPriorities(f.pool, f.mission, { priorities: [{ id: companyId, companyId, candidateId: companyId }] }), /anchor_v3_crm/);
    assert.equal(f.decisions.length, before);
  }
});

test('do not recover a changed company, a duplicate rank or a different reviewed contact', async () => {
  const f = fixture();
  const row = { id: companyId, candidateId: companyId, companyId };
  for (const priorities of [[], [row, row], [{ ...row, id: 'wrong' }],
    [{ ...row, prospectId: 'another' }], [{ ...row, candidateId: 'another' }]]) {
    await assert.rejects(bindPriorities(f.pool, f.mission, { priorities }), /anchor_v3_crm/);
  }
  assert.equal(f.decisions.length, 1);
});

test('no intake or evidence recovery for a different tenant or a legacy CRM preparation', async () => {
  const f = fixture();
  const discovery = { rankedProspects: [{ id: companyId, name }], evidence: [] };
  for (const mission of [{ ...f.mission, tenantId: '13', clientId: 13 },
    { ...f.mission, structuredMission: { ...f.plan, anchorV3: null } }]) {
    const result = await runMaxPrioritization({
      mission, specialistInput: { structuredMission: mission.structuredMission, discovery },
      pool: { query: async () => assert.fail('unexpected Anchor lookup') },
    });
    assert.equal(result.contributions.priorities[0].candidateId, companyId);
    assert.equal(result.contributions.priorities[0].prospectId, null);
    assert.deepEqual(result.contributions.priorities[0].evidence, []);
  }
});

function normalizedFixture(key = prospectId) {
  const f = fixture(key);
  const d = f.decisions[0];
  const { normalizedEvidenceRows } = require('../services/acquisitionFacilityBuyerQualification');
  d.record = buildRecord({ ...d.record, evidence: normalizedEvidenceRows(d.record) });
  d.record_hash = recordHash(d.record);
  return f;
}

test('round trip normalized evidence via verified sources without modifying the original decision', async () => {
  for (const key of [prospectId, companyId]) {
    const f = normalizedFixture(key);
    const before = structuredClone(f.decisions[0]);
    assert.equal(before.record.evidence[0].prospectId, undefined);
    assert.equal(before.record.evidence[0].companyId, undefined);
    f.sources.reverse();
    const { max } = await f.rank();
    assert.deepEqual(f.decisions[0], before);
    assert.equal(max.rankedTargets.length, 1);
    const saved = f.decisions[1];
    assert.equal(saved.record_hash, recordHash(saved.record));
    for (const evidence of [max.rankedTargets[0].evidence, saved.record.evidence]) {
      assert.deepEqual(evidence, before.record.evidence.map(e => ({ ...e, prospectId, companyId })));
    }
    await f.rank();
    assert.equal(f.decisions.length, 3);
  }
});

test('no evidence repair from ranking, other identities, unverified sources or ambiguous links', async () => {
  for (const mutate of [
    (e, s) => { delete s.body.prospectId; }, (e, s) => { delete s.body.companyId; },
    (e, s) => { s.body.companyId = 'other'; }, (e, s) => { s.body.prospectId = 'other'; },
    (e, s) => { s.body.candidateId = 'other'; }, (e, s) => { s.tenant_id = '21'; },
    (e, s) => { s.metadata.paigeEvidenceStatus = 'pending'; },
    (e, s) => { s.body.statement += ' changed'; }, (e, s) => { s.body.prospect_id = 'other'; },
    (e, s) => { s.metadata.companyId = 'other'; },
    e => { e.companyId = 'other'; e.prospectId = prospectId; }, e => { e.prospectId = prospectId; },
    e => { e.candidateId = 'other'; }, e => { e.id = 'site'; }, e => { e.company_id = 'other'; },
    (e, s, f) => { f.sources.push(s); }, (e, s, f) => { f.decisions[0].record.evidence = []; },
  ]) {
    const f = normalizedFixture();
    const d = f.decisions[0];
    mutate(d.record.evidence[0], f.sources[0], f);
    d.record_hash = recordHash(d.record);
    await assert.rejects(bindPriorities(f.pool, f.mission, { priorities: [
      { id: companyId, companyId, candidateId: companyId, prospectId, evidence: f.sources.map(s => s.body) },
    ] }), /anchor_v3_crm/);
    assert.equal(f.decisions.length, 1);
  }
});

test('recheck source ownership after ranking and before writing a new qualification', async () => {
  const f = normalizedFixture();
  const payload = await bindPriorities(f.pool, f.mission, { priorities: [
    { id: companyId, companyId, candidateId: companyId },
  ] });
  f.sources[1].body.companyId = 'another-company';
  const { applyFacilityBuyerQualification } = require('../services/acquisitionFacilityBuyerQualification');
  await assert.rejects(applyFacilityBuyerQualification(payload, f), /anchor_v3_crm_evidence/);
  assert.equal(f.decisions.length, 1);
});
