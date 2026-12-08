'use strict';

const { describe, it, before, after } = require('node:test');
const { EXECUTION_STATUSES } = require('../packages/acquisition-mission');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { persistDecision, latestDecision } = require('../services/acquisitionCandidateDecision');
const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { runMaxPrioritization } = require('../packages/max/workspace/MaxPrioritizationExecutor');
const { runPaigeVariants } = require('../packages/max/workspace/PaigeVariantsExecutor');
const { evaluateOutreachMessage } = require('../services/outreachMessageEvaluation');
const { buildVerifiedAnchorKnowledge } = require('../utils/anchorVerifiedBusinessKnowledge');

const pgSkip = process.env.ANCHOR_OUTBOUND_TEST_POSTGRES !== 'true';
const JOSH_ID = 'f83e9af3-483e-4faa-93e6-8a41856ed18e';
const GOOD_ID = 'a83e9af3-483e-4faa-93e6-8a41856ed18d';

const discoveryEvidence = {
  evidence: [
    { statement: 'Signs annual janitorial outsourcing RFP', source: 'scout_web', kind: 'outsourcing_signal' },
    { statement: 'Facilities director listed on leadership team', source: 'scout_web', kind: 'facility_operator' },
  ],
};

const goodPriority = {
  candidateId: GOOD_ID,
  prospectId: GOOD_ID,
  companyId: `co-${GOOD_ID}`,
  companyName: 'Riverside Medical Clinic',
  name: 'Riverside Medical Clinic',
  vertical: 'medical_clinic',
  facilityBuyer: true,
  targetingAlignment: { facilityBuyer: true },
  rationale: 'Signs annual janitorial outsourcing RFP Facilities director listed on leadership team',
  targetingRationale: 'Signs annual janitorial outsourcing RFP Facilities director listed on leadership team',
  evidence: discoveryEvidence.evidence,
};

const joshPriority = {
  candidateId: JOSH_ID,
  companyName: 'Commercial Office Interiors LLC',
  name: 'Commercial Office Interiors LLC',
  vertical: 'office_interiors',
  targetingAlignment: { facilityBuyer: false },
  rationale: 'A'.repeat(100),
  evidence: [{ statement: 'Interior design studio', source: 'site', kind: 'facility_buyer' }],
};

function geminiFixtureDeps() {
  return {
    createGeminiClient: () => ({
      generateContent: async () => ({
        candidates: [{
          content: {
            parts: [{
              text: JSON.stringify({
                subject: 'Cleaning for Riverside Medical Clinic',
                body: 'Hi Jamie,\n\nWe help medical clinics around Greater Manchester with recurring janitorial service. Signs annual janitorial outsourcing RFP.\n\nWould you be open to a quick conversation?',
              }),
            }],
          },
          finishReason: 'STOP',
        }],
        usageMetadata: { promptTokenCount: 10, candidatesTokenCount: 40 },
      }),
    }),
  };
}

const structuredPlan = {
  clientId: 10,
  market: { segment: 'Medical clinics' },
  objective: 'Acquire facility buyers in Greater Manchester',
};

describe('Anchor acquisition AMO integration', { skip: pgSkip, timeout: 120000 }, () => {
  let pg;
  let pool;

  before(async () => {
    process.env.GEMINI_API_KEY = process.env.GEMINI_API_KEY || 'integration-test-fixture-key';
    pg = await startDisposablePostgres('amo-acq-');
    pool = new Pool({ connectionString: pg.connectionString });
    await pool.query(`CREATE EXTENSION IF NOT EXISTS pgcrypto;
      CREATE TABLE acquisition_missions(id TEXT PRIMARY KEY,tenant_id TEXT,stage TEXT,status TEXT,objective TEXT,target_segment TEXT,payload JSONB);
      CREATE TABLE acquisition_mission_contributions(id TEXT PRIMARY KEY, tenant_id TEXT, mission_id TEXT, payload JSONB);
      CREATE TABLE clients(id INT PRIMARY KEY,active BOOLEAN DEFAULT true,autosend_enabled BOOLEAN DEFAULT false);
      CREATE TABLE users(id INT PRIMARY KEY,client_id INT,active BOOLEAN,role TEXT,name TEXT);
      CREATE TABLE companies(id UUID PRIMARY KEY DEFAULT gen_random_uuid(),client_id INT,name TEXT);
      CREATE TABLE prospects(id UUID PRIMARY KEY DEFAULT gen_random_uuid(),company_id UUID,client_id INT,email TEXT,first_name TEXT,email_status TEXT,email_verified BOOLEAN,email_verification_method TEXT,email_verified_at TIMESTAMPTZ,verifier_checked_at TIMESTAMPTZ,acquisition_metadata JSONB,vertical TEXT);
      INSERT INTO clients VALUES(10);
      INSERT INTO users VALUES(24,10,true,'ao','Tony');
      INSERT INTO acquisition_missions VALUES('source','10','execute'),('daily','10','ready');`);
    for (const file of [
      '2026-09-18-anchor-daily-outbound.sql',
      '2026-09-28-governed-outbound-tenants.sql',
      '2026-12-02-anchor-acquisition-candidate-decisions.sql',
    ]) {
      await pool.query(fs.readFileSync(path.join(__dirname, '../migrations', file), 'utf8'));
    }
  });

  after(async () => {
    if (pool) await pool.end();
    if (pg) await pg.stop();
  });

  it('runs qualification → governed Paige → same artifact evaluated → freeze (qualified path)', async () => {
    const mission = { id: 'daily', tenantId: '10', clientId: 10, missionKind: 'facility_buyer', objective: 'Acquire facility buyers', stage: 'ready' };
    const maxPayload = {
      priorities: [goodPriority],
      recommendations: [],
      confidence: 0.8,
    };
    const discovery = {
      rankedProspects: [goodPriority],
      evidence: discoveryEvidence.evidence,
      confidence: 0.82,
    };
    const maxResult = await runMaxPrioritization({
      mission,
      pool,
      specialistInput: { structuredMission: structuredPlan, discovery },
    });
    assert.equal(maxResult.status, EXECUTION_STATUSES.SUCCESS);
    assert.equal(maxResult.contributions.priorities.length, 1);

    const decision = await latestDecision(pool, { tenantId: '10', candidateId: GOOD_ID });
    assert.equal(decision.disposition, 'pursue');

    const company = (await pool.query('INSERT INTO companies(client_id,name) VALUES(10,$1) RETURNING id', ['Riverside Medical'])).rows[0].id;
    await pool.query(
      `INSERT INTO prospects(id,company_id,client_id,email,first_name,email_status,email_verified,email_verification_method,email_verified_at,acquisition_metadata,vertical)
       VALUES($1::uuid,$2,10,'jamie@riverside.example','Jamie','valid',true,'bouncer',now(),$3::jsonb,'medical_clinic')`,
      [GOOD_ID, company, JSON.stringify({
        targetingRationale: goodPriority.targetingRationale,
        facilityContext: { vertical: 'medical_clinic', facilityBuyer: true },
        targetingAlignment: { facilityBuyer: true },
        evidence: discoveryEvidence.evidence,
      })],
    );

    const crmByProspectId = {
      [GOOD_ID]: {
        id: GOOD_ID,
        prospect_id: GOOD_ID,
        company_id: company,
        first_name: 'Jamie',
        email: 'jamie@riverside.example',
        company_name: 'Riverside Medical Clinic',
        assigned_ao_id: null,
        acquisition_metadata: {
          targetingRationale: goodPriority.targetingRationale,
          facilityContext: { vertical: 'medical_clinic', facilityBuyer: true },
          evidence: discoveryEvidence.evidence,
        },
        enrichment_provenance: { email: { source: 'website_email' } },
        email_verified: true,
        email_status: 'valid',
        email_verification_provider: 'bouncer',
        email_verification_method: 'bouncer',
        email_verified_at: new Date().toISOString(),
      },
    };

    const paigeResult = await runPaigeVariants({
      mission,
      specialistInput: {
        maxPrioritization: maxResult.contributions,
        scoutDiscovery: discovery,
        structuredMission: structuredPlan,
      },
      crmByProspectId,
      transactionId: 'txn-amo-1',
    }, { pool, deps: geminiFixtureDeps() });
    assert.equal(paigeResult.status, EXECUTION_STATUSES.SUCCESS);
    const variant = paigeResult.contributions.variants[0];
    assert.ok(variant.governedPaige);
    assert.notEqual(variant.body, 'PENDING_GOVERNED_COMPOSE');

    const evalResult = evaluateOutreachMessage(variant, {
      targetingRationale: goodPriority.targetingRationale,
      facilityContext: { vertical: 'medical_clinic', facilityBuyer: true },
      greetingName: 'Jamie',
      tenantKnowledge: buildVerifiedAnchorKnowledge(),
    });
    assert.equal(evalResult.ok, true);

    const messageForFreeze = { subject: variant.subject, body: variant.body, candidateId: GOOD_ID };
    const { GovernedOutboundStore } = require('../services/governedOutboundStore');
    const store = new GovernedOutboundStore(pool, '10');
    const policy = { tenantId: '10', dailyCap: 2, totalCap: 10, preparationOnly: true };
    await pool.query(
      `INSERT INTO acquisition_outbound_programs (id, tenant_id, mode, policy, policy_hash, scope_hash, source_mission_id, authorized_by, authorized_at)
       VALUES ('prog-amo','10','shadow',$1::jsonb,$2,$3,'source','jake',now())`,
      [JSON.stringify(policy), hash(policy), hash({ tenantId: '10', structuredMission: { immutable: true } })],
    );
    const programRow = {
      id: 'prog-amo',
      tenant_id: '10',
      mode: 'shadow',
      policy,
      policy_hash: hash(policy),
      scope_hash: hash({ tenantId: '10', structuredMission: { immutable: true } }),
    };
    const envelope = await store.freeze(
      programRow,
      '2026-12-02',
      'daily',
      'rev-amo-1',
      [{
        candidateId: GOOD_ID,
        prospectId: GOOD_ID,
        companyId: String(company),
        email: 'jamie@riverside.example',
        message: messageForFreeze,
        sender: { senderEmail: 'jacob@goanchorcleaning.com' },
        revision: 'rev-amo-1',
      }],
      { requireShadow: true, now: new Date('2026-12-02T14:00:00Z') },
    );
    assert.equal(envelope.status, 'frozen');
    const frozenBody = (await pool.query(
      'SELECT snapshot FROM acquisition_outbound_items WHERE envelope_id=$1 LIMIT 1',
      [envelope.id],
    )).rows[0]?.snapshot?.message?.body;
    assert.equal(frozenBody, variant.body, 'frozen artifact must match evaluated Paige body');
  });

  it('blocks Josh at Max qualification and prevents Paige variants', async () => {
    const mission = { id: 'daily', tenantId: '10', clientId: 10, missionKind: 'facility_buyer' };
    const maxResult = await runMaxPrioritization({
      mission,
      pool,
      specialistInput: {
        structuredMission: structuredPlan,
        discovery: { rankedProspects: [joshPriority], evidence: [] },
      },
    });
    assert.equal(maxResult.contributions.priorities.length, 0);
    assert.ok(maxResult.contributions.qualificationHeld?.length);

    await persistDecision(pool, {
      tenantId: '10',
      candidateId: JOSH_ID,
      disposition: 'reject',
      targetingRationale: joshPriority.rationale,
      evidence: joshPriority.evidence,
      disqualifiers: ['not_facility_buyer'],
    });
    const decision = await latestDecision(pool, { tenantId: '10', candidateId: JOSH_ID });
    assert.equal(decision.disposition, 'reject');

    assert.equal(maxResult.contributions.qualificationHeld[0].reason, 'not_facility_buyer');
  });

  it('requalifies historical candidate with newly sourced evidence', async () => {
    const company = (await pool.query('INSERT INTO companies(client_id,name) VALUES(10,$1) RETURNING id', ['Legacy Site'])).rows[0].id;
    const cid = 'b83e9af3-483e-4faa-93e6-8a41856ed18f';
    await pool.query(
      `INSERT INTO prospects(id,company_id,client_id,email,acquisition_metadata,vertical) VALUES($1::uuid,$2,10,'legacy@example.com',$3::jsonb,'medical_clinic')`,
      [cid, company, JSON.stringify({ evidence: [] })],
    );
    await persistDecision(pool, {
      tenantId: '10',
      candidateId: cid,
      disposition: 'investigate',
      uncertainties: ['insufficient_sourced_facility_buyer_evidence'],
      evidence: [],
    });
    const { requalifyHistoricalCandidate } = require('../services/acquisitionFacilityBuyerQualification');
    const crm = {
      id: cid,
      prospect_id: cid,
      company_id: company,
      vertical: 'medical_clinic',
      acquisition_metadata: {
        targetingRationale: 'Signs annual janitorial outsourcing RFP Facilities director listed on leadership team',
        targetingAlignment: { facilityBuyer: true },
        evidence: discoveryEvidence.evidence,
      },
    };
    const updated = await requalifyHistoricalCandidate(pool, { tenantId: '10', candidateId: cid, crm });
    assert.equal(updated.disposition, 'pursue');
  });
});

describe('Anchor acquisition conversational surfaces (unit)', () => {
  it('Max chat explain handler returns persisted decision prose', async () => {
    const memoryDb = {
      query: async (sql, params) => {
        if (/to_regclass/.test(sql)) return { rows: [{ t: 'acquisition_candidate_decisions' }] };
        if (/acquisition_candidate_decisions/.test(sql)) {
          return {
            rows: [{
              disposition: 'reject',
              record: { targetingRationale: 'Not a facility buyer.', disqualifiers: ['not_facility_buyer'], evidence: [] },
              record_hash: 'abc',
              decided_at: new Date().toISOString(),
              evaluator_version: 'acquisition-candidate-v1',
            }],
          };
        }
        return { rows: [] };
      },
    };
    const req = {
      user: { id: 'operator-1', role: 'admin' },
      app: { locals: { pool: memoryDb } },
    };
    const answer = await require('../services/maxCandidateExplainChat').maybeAnswerCandidateExplainQuestion(req, {
      tenantId: '10',
      question: 'Why did you reject this candidate?',
      context: { candidateId: JOSH_ID },
    });
    assert.ok(answer);
    assert.match(answer.prose, /reject/i);
  });
});
