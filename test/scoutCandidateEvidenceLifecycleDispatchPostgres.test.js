'use strict';

require('./helpers/denyExternalProviders.cjs');
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const websitePath = require.resolve('../services/scoutWebsiteBusinessEvidence');
const website = require(websitePath);
const fetchLog = [];
const websiteAdmissionStub = async (candidate, context, options) => {
  fetchLog.push(candidate.name);
  if (options?.reportOutcome && fetchLog.length > 1) {
    assert.fail('HTTP crawl should be reused without a second provider call on reconsider');
  }
  return website.acquireBusinessEvidence(candidate, context, {
    ...options,
    fetchPage: async url => ({
      ok: true,
      url,
      text: '<html><h1>Local business</h1><p>Contact us to learn more about services.</p></html>',
    }),
  });
};
require.cache[websitePath].exports = {
  ...website,
  acquireBusinessEvidence: websiteAdmissionStub,
  acquireAdmissionWebsiteEvidence: websiteAdmissionStub,
};
const { _test: { persistDiscoveredCompanies } } = require('../services/maxOutboundControlLoop');
const { createCandidateTicketStore } = require('../services/scoutCandidateTickets');
const { createCandidateTicketDispatcher, candidateTicketDependencyKey, claimedCompanies } = require('../services/scoutCandidateTicketDispatch');
const { PLAN_VERSION } = require('../services/scoutQueryCheckpoints');
const { TICKET_VERSION } = require('../services/scoutCandidateTickets');
const { scheduleEvidenceReconsiderationAfterCursorAdvance } = require('../services/scoutBusinessEvidenceReconsideration');
const { createBusinessEvidenceCursorStore } = require('../services/scoutBusinessEvidenceCursor');
const { MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS } = require('../services/scoutCandidateEvidenceLifecycle');

const source = { payload: { structuredMission: {
  market: { segment: 'managed_facilities', eligibleSubsegments: ['managed_facilities'] },
  geography: { cities: ['Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn'] },
} } };
const program = { id: 'fixture-program', tenant_id: '10', policy: {} };
const raw = (id, name = 'Biz One') => ({ placeId: id, companyName: name,
  website: `https://${id}.example`, address: '512 Ash Street, Manchester, NH 03101', industry: 'unknown operator Manchester NH',
  discoveryQuery: 'unknown operator Manchester NH', discoveryConcept: 'Unknown' });

test('ticket dispatch: reconsider reuses durable evidence; exhaustion escalates operator review', { timeout: 120000 }, async t => {
  const previous = process.env.SCOUT_DURABLE_CANDIDATES_ENABLED;
  process.env.SCOUT_DURABLE_CANDIDATES_ENABLED = 'true';
  const instance = await startDisposablePostgres('scout-lifecycle-dispatch-');
  const db = new Pool({ connectionString: instance.connectionString, max: 4 });
  t.after(async () => {
    if (previous == null) delete process.env.SCOUT_DURABLE_CANDIDATES_ENABLED;
    else process.env.SCOUT_DURABLE_CANDIDATES_ENABLED = previous;
    await db.end();
    await instance.stop();
  });
  for (const file of ['2026-10-17-scout-query-checkpoints.sql', '2026-10-19-scout-candidate-tickets.sql', '2026-12-04-scout-candidate-operator-review.sql']) {
    await db.query(fs.readFileSync(path.join(__dirname, '../migrations', file), 'utf8'));
  }
  await db.query(`CREATE TABLE scout_unenriched(id serial PRIMARY KEY,client_id int,company text,website_url text,
    domain text,vertical text,location text,source text,enrichment_attempts int,last_attempt_at timestamptz,notes text);
    CREATE TABLE agent_actions(id serial PRIMARY KEY,created_by text,action_type text,title text,description text,payload jsonb,status text,client_id int);
    CREATE TABLE acquisition_outbound_events(id text PRIMARY KEY,tenant_id text,event_type text,payload jsonb,created_at timestamptz DEFAULT now());`);

  await require('./helpers/scoutDiscoveryHistorySchema.cjs')(db);
  const fingerprint = 'approved-anchor-mission';
  const pool = {
    connect: (...args) => db.connect(...args),
    query: async (sql, params) => {
      if (/FROM prospects\b/i.test(String(sql))) return { rows: [] };
      return db.query(sql, params);
    },
  };
  const store = { tenantId: '10', clientId: 10, candidateOwnership: async () => null, suppression: async () => null };
  const dependencyKey = candidateTicketDependencyKey({ tenantId: '10', program, source });
  const tickets = createCandidateTicketStore({ pool: db, tenantId: '10', fingerprint });
  const scope = source.payload.structuredMission;
  const scoutContextBase = {
    scope: { segment: 'managed_facilities', eligibleSubsegments: ['managed_facilities'], cities: scope.geography.cities },
    source, allowedCities: scope.geography.cities, serviceAreas: scope.geography.cities,
    clientId: 10, program, investigateBusinessEvidence: true, searchFingerprint: fingerprint,
  };
  const persist = async (input, ticketPass) => {
    const cursor = createBusinessEvidenceCursorStore({ pool, tenantId: '10', fingerprint });
    return cursor.withPass(({ select, take, assertTenant }) => persistDiscoveredCompanies(pool, store, {
      ...input,
      tenantId: '10',
      scoutContext: { ...scoutContextBase, evidenceCursor: { select, take, assertTenant }, ticketPass },
    }));
  };
  await db.query(`INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
    VALUES('10',$1,'q1',$2,'fetched',$3::jsonb)`, [fingerprint, PLAN_VERSION, JSON.stringify([raw('biz1')])]);
  await tickets.transferQuery('q1');
  const transferred = (await db.query(`SELECT * FROM scout_candidate_memberships WHERE tenant_id='10'`)).rows;
  const claims = await tickets.claimDue({ dependencyKey, limit: 10 });
  const companies = claimedCompanies(claims, '10');
  fetchLog.length = 0;
  await persist({ companies, tenantId: '10' }, {
    finish: (refs, outcome, write) => tickets.finish(refs, { ...outcome, dependencyKey }, write),
    renew: refs => tickets.renew(refs),
  });

  const afterFirst = (await db.query(`SELECT state,reason,outcome_evidence FROM scout_candidate_work WHERE tenant_id='10'`)).rows[0];
  assert.equal(afterFirst.state, 'blocked');
  assert.ok(['unresolved_business_evidence', 'business_evidence_dependency'].includes(afterFirst.reason));
  await scheduleEvidenceReconsiderationAfterCursorAdvance(db, {
    tenantId: '10', fingerprint, planVersion: PLAN_VERSION, ticketVersion: TICKET_VERSION, cursorSequence: 1,
  });
  await db.query(`UPDATE scout_candidate_work SET outcome_evidence = COALESCE(outcome_evidence,'{}'::jsonb) || $1::jsonb`,
  [JSON.stringify({ autonomousReconsiderCount: 0, durableCrawl: { quote: 'Contact us', source: 'company_website' }, evidenceOutcome: 'no_evidence' })]);
  assert.equal(transferred.length, 1);
  assert.ok((await tickets.snapshot({ dependencyKey })).due >= 1);
  fetchLog.length = 0;
  const reclaim = await tickets.claimDue({ dependencyKey, limit: 10 });
  await persist({ companies: claimedCompanies(reclaim, '10'), tenantId: '10' }, {
    finish: (refs, outcome, write) => tickets.finish(refs, { ...outcome, dependencyKey }, write),
    renew: refs => tickets.renew(refs),
  });
  assert.equal(fetchLog.length, 0);

  const keyRow = (await db.query(`SELECT candidate_key FROM scout_candidate_work WHERE tenant_id='10'`)).rows[0];
  await db.query(`UPDATE scout_candidate_work SET state='blocked',reason='unresolved_business_evidence',
    outcome_evidence = jsonb_set(COALESCE(outcome_evidence,'{}'::jsonb), '{autonomousReconsiderCount}', to_jsonb($2::int), true)
    WHERE candidate_key=$1`,
  [keyRow.candidate_key, MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS - 1]);
  await scheduleEvidenceReconsiderationAfterCursorAdvance(db, {
    tenantId: '10', fingerprint, planVersion: PLAN_VERSION, ticketVersion: TICKET_VERSION, cursorSequence: 5,
  });
  const finalClaim = await tickets.claimDue({ dependencyKey, limit: 10 });
  await persist({ companies: claimedCompanies(finalClaim, '10'), tenantId: '10' }, {
    finish: (refs, outcome, write) => tickets.finish(refs, { ...outcome, dependencyKey }, write),
    renew: refs => tickets.renew(refs),
  });
  const work = (await db.query(`SELECT state,reason FROM scout_candidate_work WHERE tenant_id='10'`)).rows[0];
  assert.equal(work.state, 'operator_review');
  assert.equal(work.reason, 'operator_review_required');
  const actions = (await db.query(`SELECT action_type,payload FROM agent_actions WHERE client_id=10`)).rows;
  assert.equal(actions.length, 1);
  assert.equal(actions[0].action_type, 'scout_acquisition_operator_review');
  assert.ok(actions[0].payload.unresolvedQuestion);
  assert.equal((await tickets.claimDue({ dependencyKey: 'e'.repeat(64), limit: 10 })).length, 0);

  const alternateDependencyKey = 'f'.repeat(64);
  await db.query(`UPDATE scout_candidate_work SET next_attempt_at=NULL, dependency_key=$1,
    claim_token=NULL, lease_until=NULL WHERE tenant_id='10'`, [alternateDependencyKey]);
  assert.deepEqual(await tickets.claimDue({ dependencyKey, limit: 10 }), []);
  assert.deepEqual(await tickets.claimDue({ dependencyKey: alternateDependencyKey, limit: 10 }), []);
  await db.query(`UPDATE scout_candidate_work SET next_attempt_at=clock_timestamp()-interval '1 hour'
    WHERE tenant_id='10'`);
  assert.deepEqual(await tickets.loadDue({ dependencyKey: alternateDependencyKey, limit: 10 }), []);
});