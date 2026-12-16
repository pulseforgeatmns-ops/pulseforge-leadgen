'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { anchorAcquisitionGatesActive } = require('../utils/anchorAcquisitionGates');
const { canonicalQualificationForCandidate } = require('../services/acquisitionFacilityBuyerQualification');
const { recomposeFrozenItemSnapshot, continueAfterRejectedCanaryItem } = require('../services/replacementCanaryAcquisitionRepair');
const { runMaxPrioritization } = require('../packages/max/workspace/MaxPrioritizationExecutor');
const { selectRefillEntries } = require('../services/governedOutboundRefill');

const crm = { prospect_id: 'contact-1', company_id: 'company-1', email: 'buyer@example.test' };
// Exercise the real authority adapter. Only the supplied fixture records are verified.
function evidenceFixture() {
  const rows = [];
  return {
    bind(candidateId, items) {
      return items.map(item => {
        const id = 'source-' + rows.length;
        rows.push({ id, tenant_id: '10', body: { candidateId, statement: item.statement },
          metadata: { paigeEvidenceStatus: 'verified', verifiedBy: 'fixture-reviewer',
            verifiedAt: '2026-10-21T00:00:00Z', sourceSystem: item.source, sourceRecordId: id } });
        return { ...item, id, candidateId, tenantId: '10' };
      });
    },
    read([tenant, ids]) {
      return { rows: rows.filter(row => row.tenant_id === tenant && ids.includes(row.id)) };
    },
  };
}

function decisionPool(decision) {
  return { async query(sql) {
    if (sql.includes('to_regclass')) return { rows: [{ t: 'acquisition_candidate_decisions' }] };
    if (sql.includes('FROM acquisition_candidate_decisions')) return { rows: decision ? [decision] : [] };
    throw new Error(`Unexpected query: ${sql}`);
  } };
}

test('current send-capable Anchor program and its child mission require acquisition gates', () => {
  assert.equal(anchorAcquisitionGatesActive('10', {}, {
    id: 'outbound_current', tenant_id: '10', mode: 'shadow',
    source_mission_id: 'mission_anchor_trigger_events_d4485c27a777a54f886d',
    policy: { preparationOnly: false },
  }), true);
  assert.equal(anchorAcquisitionGatesActive('10', { orchestrationMissionId: 'mission_anchor_trigger_events_d4485c27a777a54f886d' }, {}), true);
  assert.equal(anchorAcquisitionGatesActive('10', { missionKind: 'facility_buyer' }, {}), true);
  assert.equal(anchorAcquisitionGatesActive('10', { orchestrationMissionId: 'source' }, {}), false);
  assert.equal(anchorAcquisitionGatesActive('10', {}, { id: 'legacy', tenant_id: '10' }), false);
  assert.equal(anchorAcquisitionGatesActive('13', { missionKind: 'facility_buyer' }, {}), false);
});

test('ordinary governed Max holds office-interiors before Paige receives a ranked target', async () => {
  const persisted = [];
  const sources = evidenceFixture();
  const pool = { async query(sql, args) {
    if (sql.includes('FROM knowledge_evidence')) return sources.read(args);
    if (sql.includes('to_regclass')) return { rows: [{ t: 'acquisition_candidate_decisions' }] };
    if (sql.includes('INSERT INTO acquisition_candidate_decisions')) {
      persisted.push({ disposition: args[7], record: JSON.parse(args[8]), candidateId: args[2] });
      return { rows: [{ id: args[0] }] };
    }
    throw new Error(`Unexpected query: ${sql}`);
  } };
  const result = await runMaxPrioritization({
    mission: { id: 'daily', tenantId: '10', orchestrationMissionId: 'mission_anchor_trigger_events_d4485c27a777a54f886d' },
    pool,
    specialistInput: { structuredMission: { market: { segment: 'facility buyers' } },
      discovery: { rankedProspects: [{ id: 'candidate-1', companyId: 'company-1',
        name: 'Commercial Office Interiors LLC', vertical: 'commercial_office',
        rationale: 'Office interiors supplier', evidence: sources.bind('company-1', [
          { statement: 'Listed as office interiors', source: 'google_places', kind: 'facility_buyer' },
        ]) }] } },
  });
  assert.equal(result.status, 'SUCCESS');
  assert.equal(result.contributions.rankedTargets.length, 0);
  assert.equal(persisted[0].disposition, 'reject');
  const evidence = sources.bind('company-2', [
    { statement: 'Signs outsourcing janitorial contracts annually', source: 'public_site', kind: 'outsourcing_signal' },
    { statement: 'Facility operations manager named on leadership page', source: 'public_site', kind: 'facility_operator' },
  ]);
  const qualified = await runMaxPrioritization({
    mission: { id: 'daily-2', tenantId: '10', orchestrationMissionId: 'mission_anchor_trigger_events_d4485c27a777a54f886d' }, pool,
    specialistInput: { structuredMission: { market: { segment: 'facility buyers' } },
      discovery: { rankedProspects: [{ id: 'candidate-2', companyId: 'company-2',
        name: 'Example Facilities', vertical: 'medical_clinic', facilityBuyer: true,
        targetingAlignment: { facilityBuyer: true },
        rationale: `${evidence[0].statement} ${evidence[1].statement}`, evidence }] } },
  });
  assert.equal(qualified.contributions.rankedTargets.length, 1);
  assert.equal(persisted[1].disposition, 'pursue');
});

test('persisted rejection remains a hold even when CRM evidence changes', async () => {
  const decision = { disposition: 'reject', prospect_id: 'contact-1', company_id: 'company-1',
    record_hash: '3c26ad2358aa47831ad49c9ba89d6f17356cefdbdb6e2becb81a6226b8439381',
    record: { disqualifiers: ['misclassified_office_interiors_without_buyer_evidence','not_facility_buyer'] } };
  const result = await canonicalQualificationForCandidate(decisionPool(decision), {
    tenantId: '10', candidateId: '7004926c-436c-4547-9b03-4be29f313923', crm: {
      ...crm, acquisition_metadata: { evidence: [
        { statement: 'Facilities director listed', source: 'site', kind: 'verified_role' },
        { statement: 'Janitorial RFP posted', source: 'site', kind: 'purchasing_signal' },
      ] },
    },
  });
  assert.equal(result.code, 'disposition_reject');
});

test('identity drift and unsourced pursue decisions fail closed', async () => {
  const base = { disposition: 'pursue', prospect_id: 'contact-1', company_id: 'company-1',
    record: { evidence: [] } };
  assert.equal((await canonicalQualificationForCandidate(decisionPool(base), {
    tenantId: '10', candidateId: 'company-1', crm: { ...crm, company_id: 'other-company' },
  })).code, 'qualification_identity_mismatch');
  assert.equal((await canonicalQualificationForCandidate(decisionPool(base), {
    tenantId: '10', candidateId: 'company-1', crm,
  })).code, 'insufficient_qualification_evidence');
});

test('missing decision enters canonical CRM qualification and only sourced buyers proceed', async () => {
  const decisions = [];
  const sources = evidenceFixture();
  const pool = { async query(sql, args) {
    if (sql.includes('FROM knowledge_evidence')) return sources.read(args);
    if (sql.includes('to_regclass')) return { rows: [{ t: 'acquisition_candidate_decisions' }] };
    if (sql.includes('FROM acquisition_candidate_decisions')) return { rows: decisions.slice(-1) };
    if (sql.includes('INSERT INTO acquisition_candidate_decisions')) {
      decisions.push({ id: args[0], candidate_id: args[2], prospect_id: args[3],
        company_id: args[4], disposition: args[7], record: JSON.parse(args[8]), record_hash: args[9] });
      return { rows: [{ id: args[0] }] };
    }
    throw new Error(`Unexpected query: ${sql}`);
  } };
  const noEvidence = await canonicalQualificationForCandidate(pool, {
    tenantId: '10', candidateId: 'company-1', crm,
  });
  assert.equal(noEvidence.ok, false);
  assert.equal(noEvidence.decision.disposition, 'investigate');

  decisions.length = 0;
  const statements = [
    { statement: 'Signs outsourcing janitorial contracts annually', source: 'public_site', kind: 'outsourcing_signal' },
    { statement: 'Facility operations manager named on leadership page', source: 'public_site', kind: 'facility_operator' },
  ];
  const unverified = await canonicalQualificationForCandidate(pool, {
    tenantId: '10', candidateId: 'company-1', crm: { ...crm, company_name: 'Example Facilities',
      acquisition_metadata: { evidence: statements,
        targetingRationale: `${statements[0].statement} ${statements[1].statement}`,
        targetingAlignment: { facilityBuyer: true } } },
  });
  assert.equal(unverified.ok, false);
  assert.equal(unverified.decision.disposition, 'defer');
  assert.ok(unverified.decision.record.disqualifiers.includes('evidence_scope_unverified'));

  // Separate fixture for a candidate with authority. A stored hold is never reopened.
  decisions.length = 0;
  const qualified = await canonicalQualificationForCandidate(pool, {
    tenantId: '10', candidateId: 'company-1', crm: { ...crm, company_name: 'Example Facilities',
      acquisition_metadata: { evidence: sources.bind('company-1', statements),
        targetingRationale: `${statements[0].statement} ${statements[1].statement}`,
        targetingAlignment: { facilityBuyer: true } } },
  });
  assert.equal(qualified.ok, true);
  assert.equal(qualified.decision.disposition, 'pursue');
  assert.equal(decisions.length, 1);
});

test('reviewed facility buyer reaches CRM preparation while a persisted rejection cannot', async () => {
  const evidence = [
    { statement: 'Signs outsourcing janitorial contracts annually', source: 'public_site', kind: 'outsourcing_signal' },
    { statement: 'Facility operations manager named on leadership page', source: 'public_site', kind: 'facility_operator' },
  ];
  const record = { evidence, targetingRationale: evidence.map(row => row.statement).join(' '),
    targetingAlignment: { facilityBuyer: true }, facilityContext: { vertical: 'medical_clinic', facilityBuyer: true } };
  let decision = { disposition: 'pursue', prospect_id: 'contact-1', company_id: 'company-1',
    record, record_hash: 'reviewed-buyer-hash' };
  const pool = decisionPool(decision);
  const contact = { id: 'contact-1', prospect_id: 'contact-1', company_id: 'company-1', client_id: 10,
    company_name: 'Riverside Medical Clinic', company_domain: 'riverside.example', domain: 'riverside.example',
    email: 'jamie@riverside.example', email_verified: true, email_status: 'valid', do_not_contact: false,
    ao_outreach_review_required: false,
    enrichment_provenance: { email: { source: 'website_email' } } };
  const candidate = { candidateId: 'company-1', item: { candidateId: 'company-1', prospectId: 'contact-1',
    companyId: 'company-1', domain: 'riverside.example', email: contact.email, sendable: true,
    paige: { candidateId: 'company-1' } },
  message: { candidateId: 'company-1', companyId: 'company-1', companyName: contact.company_name,
    subject: 'Cleaning for Riverside Medical Clinic', body: 'Hi Jamie,\n\nWe can quote on recurring cleaning for your clinic.\n\nWould a quick conversation help?' } };
  const reasons = [];
  const input = { prepared: { candidates: [candidate], revision: 'reviewed-revision',
    sender: { senderEmail: 'jacob@anchor.example' } },
  program: { id: 'outbound_76ed1369de56359cf12f014f', tenant_id: '10',
    source_mission_id: 'mission_anchor_trigger_events_d4485c27a777a54f886d', policy: { tenantId: '10' } },
  store: { suppression: async () => null }, adapters: { contact: async () => contact }, pool, limit: 1, decisions: reasons };
  const approved = await selectRefillEntries(input);
  assert.equal(approved.length, 1, JSON.stringify(reasons));
  assert.equal(approved[0].prospectId, 'contact-1');
  assert.equal(approved[0].companyId, 'company-1');
  assert.equal(approved[0].message.qualificationRecordHash, 'reviewed-buyer-hash');
  decision = { ...decision, disposition: 'reject', record_hash: 'rejected-hash' };
  const denied = await selectRefillEntries({ ...input, pool: decisionPool(decision) });
  assert.deepEqual(denied, []);
});

test('frozen repair requires supersession and makes no writes', async () => {
  const pool = { query() { throw new Error('must not mutate'); } };
  assert.equal((await recomposeFrozenItemSnapshot({ pool, item: { id: 'item-1' } })).code,
    'frozen_manifest_immutable');
  assert.equal((await continueAfterRejectedCanaryItem(pool, {
    envelope: { id: 'envelope-1' }, rejectedItem: { id: 'item-1' }, qualification: { disposition: 'reject' },
  })).code, 'envelope_supersession_required');
});
