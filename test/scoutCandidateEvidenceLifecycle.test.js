'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  classifyInsufficientEvidenceOutcome,
  isAffirmativePolicyExclusion,
  reconsiderCountFromEvidence,
  MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS,
} = require('../services/scoutCandidateEvidenceLifecycle');
const {
  scheduleEvidenceReconsiderationAfterCursorAdvance,
  RECONSIDER_DEFER_REASON,
} = require('../services/scoutBusinessEvidenceReconsideration');
const {
  deferPaidVerificationBeforeBouncer,
  extractQualificationEvidenceFromNotes,
} = require('../utils/scoutUnenrichedQueueHygiene');
const { hasSubstantiveBuyerEvidence } = require('../services/acquisitionFacilityBuyerQualification');

const admissionContext = {
  tenantId: '10',
  missionCities: ['Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn'],
  cities: ['Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn'],
};

test('affirmative exclusion terminalizes as policy_excluded', () => {
  const result = classifyInsufficientEvidenceOutcome({
    admission: { admitted: false, reason: 'contradictory_business_type' },
    evidenceOutcome: { outcome: 'no_evidence' },
    reconsiderCount: 0,
    company: { name: 'Bad Co', domain: 'bad.example', location: 'Manchester, NH' },
    admissionContext,
  });
  assert.equal(result.disposition, 'disqualified');
  assert.equal(result.finish.state, 'handled');
  assert.equal(result.finish.reason, 'policy_excluded');
});

test('insufficient evidence schedules Scout-owned reconsider before operator review', () => {
  const result = classifyInsufficientEvidenceOutcome({
    admission: { admitted: false, reason: 'unclassifiable_vertical' },
    evidenceOutcome: { outcome: 'no_evidence' },
    priorEvidence: null,
    reconsiderCount: 0,
    company: { name: 'Maybe Co', domain: 'maybe.example', location: 'Manchester, NH', website: 'https://maybe.example' },
    admissionContext,
  });
  assert.equal(result.disposition, 'research_reconsider');
  assert.equal(result.finish.state, 'blocked');
  assert.equal(result.finish.evidence.autonomousReconsiderCount, 1);
});

test('exhausted autonomous research with plausible fit escalates operator_review_required', () => {
  const result = classifyInsufficientEvidenceOutcome({
    admission: { admitted: false, reason: 'unclassifiable_vertical' },
    evidenceOutcome: { outcome: 'no_evidence', durableCrawl: { quote: 'We manage facilities', source: 'company_website' } },
    priorEvidence: { autonomousReconsiderCount: MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS - 1 },
    reconsiderCount: MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS - 1,
    company: {
      name: 'Plausible Co',
      domain: 'plausible.example',
      location: 'Manchester, NH',
      website: 'https://plausible.example',
      _scoutWorkMeta: { candidateKey: 'a'.repeat(64) },
    },
    admissionContext,
  });
  assert.equal(result.disposition, 'operator_review_required');
  assert.ok(result.operatorPackage.unresolvedQuestion);
  assert.ok(result.operatorPackage.evidenceMissing.length);
  assert.equal(result.operatorPackage.evidenceEstablished.length, 1);
  assert.match(result.operatorPackage.whyPlausible, /no affirmative policy exclusion/i);
});

test('normalize quote-only business_evidence without manufacturing a second item', () => {
  const notes = ' | business_evidence: {"source":"company_website","quote":"We manage commercial properties","vertical":"managed_facilities"}';
  const evidence = extractQualificationEvidenceFromNotes(notes);
  assert.equal(evidence.length, 1);
  assert.equal(evidence[0].statement, 'We manage commercial properties');
  assert.equal(hasSubstantiveBuyerEvidence(evidence), false);
  const deferral = deferPaidVerificationBeforeBouncer({
    client_id: 10,
    company: 'Quote Co',
    vertical: 'managed_facilities',
    notes: ` | facility_decision: {"admission":{"status":"deferred"}} ${notes}`,
  });
  assert.equal(deferral.reason, 'qualification_evidence_deferred');
});

test('substantive buyer evidence still required after normalization', () => {
  const notes = ' | business_evidence: {"evidence":[{"kind":"outsourcing_signal","source":"website","statement":"Annual janitorial RFP"},{"kind":"facility_operator","source":"website","statement":"Facilities director listed"}]}'
    + ' | facility_decision: {"admission":{"status":"admitted","downstreamAuthorized":true}}';
  const evidence = extractQualificationEvidenceFromNotes(notes);
  assert.equal(hasSubstantiveBuyerEvidence(evidence), true);
  assert.equal(deferPaidVerificationBeforeBouncer({ client_id: 10, company: 'Ok', vertical: 'managed_facilities', notes }), null);
});

test('tenant 13 reconsider scheduling is idempotent per cursor sequence', async () => {
  const { startDisposablePostgres } = require('./helpers/disposablePostgres');
  const fs = require('node:fs');
  const path = require('node:path');
  const { createCandidateTicketStore, TICKET_VERSION } = require('../services/scoutCandidateTickets');
  const { PLAN_VERSION } = require('../services/scoutQueryCheckpoints');
  const instance = await startDisposablePostgres('scout-evidence-lifecycle-');
  const { Pool } = require('pg');
  const db = new Pool({ connectionString: instance.connectionString, max: 3 });
  try {
    for (const file of ['2026-10-17-scout-query-checkpoints.sql', '2026-10-19-scout-candidate-tickets.sql', '2026-12-04-scout-candidate-operator-review.sql']) {
      await db.query(fs.readFileSync(path.join(__dirname, '../migrations', file), 'utf8'));
    }
    await db.query(`CREATE TABLE agent_actions(id serial PRIMARY KEY,created_by text,action_type text,title text,description text,payload jsonb,status text,client_id int)`);
    const fingerprint = 'f'.repeat(32);
    await db.query(`INSERT INTO scout_candidate_work(tenant_id,search_fingerprint,plan_version,ticket_version,candidate_key,state,reason,outcome_evidence)
      VALUES('13',$1,$2,$3,$4,'blocked','unresolved_business_evidence','{"autonomousReconsiderCount":0}'::jsonb)`,
    [fingerprint, PLAN_VERSION, TICKET_VERSION, 'b'.repeat(64)]);
    const first = await scheduleEvidenceReconsiderationAfterCursorAdvance(db, {
      tenantId: '13', fingerprint, planVersion: PLAN_VERSION, ticketVersion: TICKET_VERSION, cursorSequence: 1,
    });
    assert.equal(first.scheduled, 1);
    const row = (await db.query(`SELECT state,reason,outcome_evidence FROM scout_candidate_work WHERE candidate_key=$1`, ['b'.repeat(64)])).rows[0];
    assert.equal(row.state, 'deferred');
    assert.equal(row.reason, RECONSIDER_DEFER_REASON);
    assert.equal(row.outcome_evidence.reconsiderEligibleAtSequence, 1);
    const second = await scheduleEvidenceReconsiderationAfterCursorAdvance(db, {
      tenantId: '13', fingerprint, planVersion: PLAN_VERSION, ticketVersion: TICKET_VERSION, cursorSequence: 1,
    });
    assert.equal(second.scheduled, 0);
    await db.query(`UPDATE scout_candidate_work SET state='blocked',reason='unresolved_business_evidence' WHERE candidate_key=$1`, ['b'.repeat(64)]);
    const third = await scheduleEvidenceReconsiderationAfterCursorAdvance(db, {
      tenantId: '13', fingerprint, planVersion: PLAN_VERSION, ticketVersion: TICKET_VERSION, cursorSequence: 2,
    });
    assert.equal(third.scheduled, 1);
  } finally {
    await db.end();
    await instance.stop();
  }
});

test('tenant 10 never schedules orphaned evidence from a cursor alone', async () => {
  const { startDisposablePostgres } = require('./helpers/disposablePostgres');
  const fs = require('node:fs');
  const path = require('node:path');
  const { createCandidateTicketStore, TICKET_VERSION } = require('../services/scoutCandidateTickets');
  const { PLAN_VERSION } = require('../services/scoutQueryCheckpoints');
  const instance = await startDisposablePostgres('scout-evidence-lifecycle-');
  const { Pool } = require('pg');
  const db = new Pool({ connectionString: instance.connectionString, max: 3 });
  try {
    for (const file of ['2026-10-17-scout-query-checkpoints.sql', '2026-10-19-scout-candidate-tickets.sql', '2026-12-04-scout-candidate-operator-review.sql']) {
      await db.query(fs.readFileSync(path.join(__dirname, '../migrations', file), 'utf8'));
    }
    await db.query(`CREATE TABLE agent_actions(id serial PRIMARY KEY,created_by text,action_type text,title text,description text,payload jsonb,status text,client_id int)`);
    const fingerprint = 'f'.repeat(32);
    await db.query(`INSERT INTO scout_candidate_work(tenant_id,search_fingerprint,plan_version,ticket_version,candidate_key,state,reason,outcome_evidence)
      VALUES('10',$1,$2,$3,$4,'blocked','unresolved_business_evidence','{"autonomousReconsiderCount":0}'::jsonb)`,
    [fingerprint, PLAN_VERSION, TICKET_VERSION, 'b'.repeat(64)]);
    const before=(await db.query('SELECT * FROM scout_candidate_work')).rows;
    for (const cursorSequence of [1,1,2]) {
      const result=await scheduleEvidenceReconsiderationAfterCursorAdvance(db,{
        tenantId:'10',fingerprint,planVersion:PLAN_VERSION,ticketVersion:TICKET_VERSION,cursorSequence,
      });
      assert.equal(result.scheduled,0);
      assert.equal(result.reconsidered,0);
      assert.equal(result.escalated,0);
      assert.deepEqual((await db.query('SELECT * FROM scout_candidate_work')).rows,before);
      assert.equal((await db.query('SELECT FROM agent_actions')).rowCount,0);
    }
  } finally {
    await db.end();
    await instance.stop();
  }
});

test('identity cohort is not scheduled for reconsideration', async () => {
  const { startDisposablePostgres } = require('./helpers/disposablePostgres');
  const fs = require('node:fs');
  const path = require('node:path');
  const { TICKET_VERSION } = require('../services/scoutCandidateTickets');
  const { PLAN_VERSION } = require('../services/scoutQueryCheckpoints');
  const instance = await startDisposablePostgres('scout-evidence-lifecycle-identity-');
  const { Pool } = require('pg');
  const db = new Pool({ connectionString: instance.connectionString, max: 2 });
  try {
    for (const file of ['2026-10-17-scout-query-checkpoints.sql', '2026-10-19-scout-candidate-tickets.sql', '2026-12-04-scout-candidate-operator-review.sql']) {
      await db.query(fs.readFileSync(path.join(__dirname, '../migrations', file), 'utf8'));
    }
    const fingerprint = 'g'.repeat(32);
    await db.query(`INSERT INTO scout_candidate_work(tenant_id,search_fingerprint,plan_version,ticket_version,candidate_key,state,reason)
      VALUES('10',$1,$2,$3,$4,'blocked','identity_incomplete')`, [fingerprint, PLAN_VERSION, TICKET_VERSION, 'c'.repeat(64)]);
    const result = await scheduleEvidenceReconsiderationAfterCursorAdvance(db, {
      tenantId: '10', fingerprint, planVersion: PLAN_VERSION, ticketVersion: TICKET_VERSION, cursorSequence: 3,
    });
    assert.equal(result.scheduled, 0);
  } finally {
    await db.end();
    await instance.stop();
  }
});

test('reconsiderCountFromEvidence reads durable counter', () => {
  assert.equal(reconsiderCountFromEvidence({ autonomousReconsiderCount: 2 }), 2);
  assert.equal(isAffirmativePolicyExclusion({ admitted: false, reason: 'segment_mismatch' }), true);
});