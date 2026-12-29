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
      text: candidate.name==='Different Business' ? '<html><p>Contact us.</p></html>' : '<html><h1>Local business</h1><p>Contact us to learn more about services.</p></html>',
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
  assert.equal(transferred.length, 1);
  assert.equal(fetchLog.length,1);
  const context = {tenantId:'10', missionSegment:scope.market.segment, missionSegments:scope.market.eligibleSubsegments,
    missionCities:scope.geography.cities,allowedCities:scope.geography.cities};
  const inspect = async ()=>(await db.query("SELECT * FROM scout_candidate_work WHERE tenant_id='10' ORDER BY candidate_key")).rows;
  const [original]=await inspect();
  assert.equal(Number(original.attempts),1);
  assert.equal(afterFirst.outcome_evidence.autonomousReconsiderCount,1);
  const schedule = (n, change={}) => scheduleEvidenceReconsiderationAfterCursorAdvance(db, {
    tenantId:'10',fingerprint,planVersion:PLAN_VERSION,ticketVersion:TICKET_VERSION,cursorSequence:n,
    reconsideration:{dependencyKey,admissionContext:context},...change,
  });
  const noClaim = async () => {
    for (const key of [dependencyKey,'e'.repeat(64)]) {
      const restarted = createCandidateTicketStore({pool:db,tenantId:'10',fingerprint});
      assert.equal((await restarted.snapshot({dependencyKey:key})).due,0);
      assert.deepEqual(await restarted.claimDue({dependencyKey:key,limit:10}),[]);
    }
  };
  const advance = (n,authorized=false)=>createBusinessEvidenceCursorStore({pool:db,tenantId:'10',fingerprint})
    .withPass(({select})=>select([{domain:'advance-'+n+'.example'}],
      authorized ? {dependencyKey,admissionContext:context} : null));

  // A guessed cursor, changed authority or missing evidence cannot stage work.
  assert.equal((await schedule(2)).scheduled,0);
  assert.equal((await schedule(1,{reconsideration:{dependencyKey:'other',admissionContext:context}})).scheduled,0);
  assert.deepEqual((await inspect())[0],original);
  await noClaim();

  // The real crawler emits the heading as a first-party observation, with
  // no supported vertical. Reuse only that committed receipt. No injected
  // evidence, counter reset or manually edited completion is involved.
  const ticket=claims[0];
  const prior=original;
  const crawl=prior.outcome_evidence.durableCrawl;
  assert.equal(crawl.quote,'Local business');
  assert.equal(crawl.source,'company_website');
  assert.equal(new URL(crawl.source_url).hostname,'biz1.example');
  assert.ok(Number.isFinite(Date.parse(crawl.observed_at)));
  assert.equal(prior.outcome_evidence.evidenceOutcome,'no_evidence');
  const find=async()=>(await inspect()).find(w=>w.candidate_key===ticket.candidateKey);
  const rediscovered=raw('biz1');
  fetchLog.length=0;
  await advance(2);
  const outcomes=await Promise.all([schedule(2),schedule(2)]);
  assert.ok(outcomes.every(o=>o.scheduled===0));
  assert.equal(outcomes.reduce((n,o)=>n+o.reconsidered,0),1);
  assert.equal((await schedule(2)).reconsidered,0);
  const reviewed=await find();
  assert.equal(reviewed.state,'blocked');
  assert.equal(reviewed.outcome_evidence.autonomousReconsiderCount,MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS-1);
  assert.deepEqual(reviewed.outcome_evidence.durableCrawl,crawl);
  assert.equal(reviewed.outcome_evidence.reused,true);
  assert.equal(reviewed.attempts,prior.attempts);
  assert.equal(reviewed.last_completion_token,prior.last_completion_token);
  assert.equal(reviewed.last_completion_outcome,prior.last_completion_outcome);
  assert.equal(fetchLog.length,0);
  await noClaim();
  await advance(3);
  // If review persistence fails, the original completion and evidence stay intact.
  await db.query(`CREATE FUNCTION reject_review() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'review rollback'; END $$;
    CREATE TRIGGER reject_review BEFORE INSERT ON agent_actions FOR EACH ROW EXECUTE FUNCTION reject_review()`);
  await assert.rejects(schedule(3),/review rollback/);
  assert.deepEqual(await find(),reviewed);
  await db.query('DROP TRIGGER reject_review ON agent_actions');
  const {progression:{evidenceReview:escalation}}=await advance(4,true);
  assert.equal(escalation.escalated,1);
  assert.equal(escalation.scheduled,0);
  assert.equal((await schedule(3)).escalated,0);
  const work=await find();
  assert.equal(work.attempts,prior.attempts);
  assert.equal(work.last_completion_token,prior.last_completion_token);
  assert.equal(work.last_completion_outcome,prior.last_completion_outcome);
  assert.equal(work.claim_token,null);
  assert.equal(work.outcome_evidence.candidateKey,ticket.candidateKey);
  assert.equal(work.outcome_evidence.provenance.searchFingerprint,fingerprint);
  assert.deepEqual(work.outcome_evidence.provenance.outcomeEvidence.durableCrawl,crawl);
  assert.equal(fetchLog.length,0);
  assert.equal((await db.query('SELECT FROM scout_unenriched')).rowCount,0);
  await noClaim();
  assert.equal(work.state, 'operator_review');
  assert.equal(work.reason, 'operator_review_required');
  const actions = (await db.query(`SELECT action_type,payload FROM agent_actions WHERE client_id=10`)).rows;
  assert.equal(actions.length, 1);
  assert.equal(actions[0].action_type, 'scout_acquisition_operator_review');
  assert.ok(actions[0].payload.unresolvedQuestion);
  assert.equal(actions[0].payload.candidateKey,ticket.candidateKey);
  assert.equal(actions[0].payload.identity.place,require('node:crypto').createHash('sha256').update(JSON.stringify(rediscovered.placeId)).digest('hex'));
  assert.equal(actions[0].payload.evidenceEstablished[0].statement,crawl.quote);
  await advance(5,true);
  assert.equal((await schedule(5)).reconsidered,0);
  const successor='successor-fingerprint';
  await db.query(`INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
    VALUES('10',$1,'q3',$2,'fetched',$3::jsonb)`,[successor,PLAN_VERSION,JSON.stringify([rediscovered])]);
  const later=createCandidateTicketStore({pool:db,tenantId:'10',fingerprint:successor});
  await later.transferQuery('q3');
  assert.equal((await later.snapshot({dependencyKey})).due,0);
  assert.deepEqual(await later.claimDue({dependencyKey,limit:10}),[]);
  assert.deepEqual(await find(),work);
  assert.equal((await db.query('SELECT FROM agent_actions')).rowCount,1);
  assert.equal(require('./helpers/denyExternalProviders.cjs').attempts(),0);
  assert.equal((await tickets.claimDue({ dependencyKey: 'e'.repeat(64), limit: 10 })).length, 0);

  // A page without a reusable observation stays blocked without new work.
  const blank=raw('biz2','Different Business');
  blank.address='101 Cedar Street, Manchester, NH 03101';
  await db.query(`INSERT INTO scout_query_checkpoints(tenant_id,search_fingerprint,query_key,plan_version,state,candidates)
    VALUES('10',$1,'q2',$2,'fetched',$3::jsonb)`,[fingerprint,PLAN_VERSION,JSON.stringify([blank])]);
  await tickets.transferQuery('q2');
  const otherClaims=await tickets.claimDue({dependencyKey,limit:10});
  assert.equal(otherClaims.length,1);
  await persist({companies:claimedCompanies(otherClaims,'10')}, {
    finish:(refs,outcome,write)=>tickets.finish(refs,{...outcome,dependencyKey},write),
    renew:refs=>tickets.renew(refs),
  });
  const blankTicket=async()=>(await inspect()).find(w=>w.candidate_key===otherClaims[0].candidateKey);
  const held=await blankTicket();
  assert.equal(held.state,'blocked');
  assert.equal(held.outcome_evidence.durableCrawl,null);
  assert.equal((await advance(7,true)).progression.evidenceReview.reconsidered,0);
  assert.deepEqual(await blankTicket(),held);
  assert.deepEqual(fetchLog,['Different Business']);
  assert.equal((await db.query('SELECT FROM agent_actions')).rowCount,1);
  await noClaim();

  const alternateDependencyKey = 'f'.repeat(64);
  await db.query(`UPDATE scout_candidate_work SET next_attempt_at=NULL, dependency_key=$1,
    claim_token=NULL, lease_until=NULL WHERE tenant_id='10'`, [alternateDependencyKey]);
  assert.deepEqual(await tickets.claimDue({ dependencyKey, limit: 10 }), []);
  assert.deepEqual(await tickets.claimDue({ dependencyKey: alternateDependencyKey, limit: 10 }), []);
  await db.query(`UPDATE scout_candidate_work SET next_attempt_at=clock_timestamp()-interval '1 hour'
    WHERE tenant_id='10'`);
  assert.deepEqual(await tickets.loadDue({ dependencyKey: alternateDependencyKey, limit: 10 }), []);
});