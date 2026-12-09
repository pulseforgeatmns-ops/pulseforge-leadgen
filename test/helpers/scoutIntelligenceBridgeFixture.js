'use strict';

// Loaded exclusively by the disposable PostgreSQL test. Production never imports
// this module and there is no environment switch that can select its transport.
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { loadClaimedIntelligenceBinding } = require('../../services/scoutResearchOnlyGrant');
const { bindObjectiveCycle } = require('../../services/maxReliability/researchObjectiveBinding');
const { openClaimedScoutIntelligenceTask, runOwnedScoutResearchCycle, reportClaimedScoutIntelligenceBlock } = require('../../services/maxReliability/scoutResearchCycle');
const { reserveApiCall, settleApiCall } = require('../../utils/apiSpendControl');
const { BUDGET_SCOPE } = require('../../services/anchorTriggerEventResearchBudget');
const { investigateSerpHit } = require('../../services/anchorTriggerEventSourceInvestigation');
const { qualifyTriggerEventCandidate } = require('../../services/anchorTriggerEventQualification');
const { createAllocator } = require('../../services/anchorTriggerEventAllocation');
const { fixtureFetchPage } = require('./triggerEventFixturePages');
const P = require('../../packages/scout/research/planning');
const { CASES, NOW } = require('../../packages/scout/research/eval/corpusIndex');
const { ev } = require('../../packages/scout/research/eval/readingBuilder');
const { createEvidenceReader } = require('../../packages/scout/research/EvidenceReader');
const { createAnthropicReaderProvider } = require('../../packages/scout/research/providers');

const APPROVAL = 'Disposable test only. Approve mocked Anthropic and SerpAPI Scout operations, with no external transport.';
const CATEGORY = 'opening_or_expansion';
const CITY = 'Manchester';
const LINK = 'https://fixture.example/civic-center';
const SUMMARY = 'The new clinic will open in Manchester';
const QUERIES = ['new clinic opening Manchester NH', 'medical facility ribbon cutting Manchester NH'];
const MODEL = 'claude-sonnet-5-5';
const SEARCH_USD = 0.05;
const MODEL_OPERATIONS = new Set(['scout_research_planner', 'scout_research_investigator', 'scout_research_reflector', 'scout_evidence_reader']);

function compact(reading) {
  return { version: reading.version, verdict: reading.verdict, documentType: reading.documentType,
    sourceContainsInstructions: reading.sourceContainsInstructions,
    publicationDateJson: JSON.stringify(reading.publicationDate),
    events: reading.events.map((event) => ({ id: event.id, category: event.category, actorName: event.actor.name,
      actorRole: event.actor.role, eventStatement: event.eventStatement.text, facilityKind: event.facility.kind,
      facilityDescription: event.facility.description, city: event.place.city, state: event.place.state,
      eventDate: event.eventDate.value || '', confidence: event.confidence,
      evidenceJson: JSON.stringify({ actorQuotes: event.actor.quotes, eventStatementQuotes: event.eventStatement.quotes,
        facilityQuotes: event.facility.quotes, placeQuotes: event.place.quotes, eventDateBasis: event.eventDate.basis,
        eventDateQuotes: event.eventDate.quotes, observedFacts: event.observedFacts,
        derivedConclusions: event.derivedConclusions, uncertainties: event.uncertainties,
        missingEvidence: event.missingEvidence, contradictions: event.contradictions, followUp: event.followUp }) })) };
}

function createScoutIntelligenceFixture({ pool, searches, fault = () => null, admission = false,
  readerOutcome = 'ok', readerDispatches = [] }) {
  return async function runFixture(candidatePool) {
    assert.equal(candidatePool, pool, 'fixture cannot run against another pool');
    const binding = await loadClaimedIntelligenceBinding();
    if (binding.approvalStatement !== APPROVAL) return reportClaimedScoutIntelligenceBlock(pool);
    assert.ok(binding.cities.includes(CITY), 'fixture searches must stay within approved geography');
    const { tenantId, cycleId, cycleNumber, grantId, missionId, targetingRevision, rootTaskId } = binding;
    const previous = (await pool.query(`SELECT result->>'taskId' AS task_id FROM scout_research_only_cycles
      WHERE tenant_id=$1 AND grant_id=$2 AND state='completed' AND cycle_number<$3 AND cycle_id LIKE $4
      ORDER BY cycle_number DESC LIMIT 1`, [tenantId, grantId, cycleNumber, `obj:${rootTaskId}:%`])).rows[0];
    let stageKey;
    const opened = await openClaimedScoutIntelligenceTask(pool, {
      async runScoped(key, work) {
        stageKey = key;
        try { return await work(); } finally { stageKey = undefined; }
      },
      async recoverPending(key) {
        return (await pool.query(`SELECT id,status FROM api_usage_events
          WHERE tenant_id=$1 AND mission_id=$2 AND usage->>'scoutResearchStage'=$3`, [tenantId, missionId, key])).rows;
      },
    }, previous?.task_id);
    if (opened.existing) return opened.existing;
    const { owner, ownership, requestId } = opened;
    const { taskId, ownershipToken, fenceEpoch } = owner;
    const debits = new Map();
    const request = { tenantId, missionId, cycleId, requestId, objectiveText: 'Find opening medical facilities in Manchester' };
    const mission = {
      missionId, targetingHash: targetingRevision, categories: new Set([CATEGORY]), cities: new Set([CITY]),
      serpQueries: 3, excludedPatterns: [/\bjobs?\b/i], observationIds: new Set(),
    };
    const allocation = createAllocator({ triggerCategoryAllocation: { [CATEGORY]: 1 }, hiringShortageMaxShare: 0.2, batchSize: 1 });
    const obj = { missionId, targetingHash: targetingRevision };
    const researchRow = admission ? (await pool.query('SELECT * FROM scout_research_missions WHERE id=$1 AND tenant_id=$2',
      [missionId, tenantId])).rows[0] : null;
    const admissionSource = researchRow && require('../../services/scoutResearchMission').researchSource(researchRow);
    const positive = CASES.find((c) => c.id === 'g12_grammar_friendly_expansion');
    const rejectedSentence = `Northgate Plastics opened a new plant in ${CITY}, NH on December 1, 2026.`;
    const pageText = positive.pageText.replaceAll('Merrimack', CITY) + (admission ? `\n${rejectedSentence}` : '');
    const reading = JSON.parse(JSON.stringify(positive.honest).replaceAll('Merrimack', CITY));
    if (admission) reading.events.push(ev({ id: 'e2', category: CATEGORY,
      actor: ['Northgate Plastics', 'facility_owner_or_operator', rejectedSentence],
      statement: [rejectedSentence, rejectedSentence],
      facility: ['manufacturing_plant', 'new plant', rejectedSentence],
      place: [CITY, 'NH', rejectedSentence],
      date: ['2026-12-01', 'stated_in_source', rejectedSentence],
    }));

    async function reserve({ operation, provider, estimatedUsd }) {
      assert.ok(stageKey);
      assert.ok(provider === 'anthropic' ? MODEL_OPERATIONS.has(operation)
        : provider === 'serpapi' && operation === 'trigger_event_serp_query');
      assert.ok(Number.isFinite(estimatedUsd) && estimatedUsd > 0);
      const verified = await loadClaimedIntelligenceBinding();
      assert.deepEqual(verified, binding);
      await ownership.requireOwner(owner);
      const micros = Math.ceil(estimatedUsd * 1e6);
      const db = await pool.connect();
      try {
        await db.query('BEGIN');
        // The production grant's debit lock and objective check count all prior
        // fixture attempts, including reserved, failed and uncertain outcomes.
        await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', ['scout-research-google:10']);
        const live = (await db.query(`SELECT g.daily_google_usd_micros FROM scout_research_only_cycles c
          JOIN scout_research_only_grants g USING (grant_id)
          WHERE c.tenant_id=$1 AND c.grant_id=$2 AND c.cycle_number=$3 AND c.cycle_id=$4
            AND c.state='claimed' AND c.lease_expires_at>clock_timestamp()
            AND g.revoked_at IS NULL AND g.expires_at>clock_timestamp() FOR SHARE OF c,g`,
        [tenantId, grantId, cycleNumber, cycleId])).rows[0];
        if (!live) throw new P.BudgetRefusal('cycle_fenced');
        const owned = (await db.query(`SELECT id FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2
          AND ownership_token=$3 AND fence_epoch=$4 AND state='running' AND lease_expires_at>clock_timestamp()
          AND deadline_at>clock_timestamp() FOR SHARE`, [taskId, tenantId, ownershipToken, fenceEpoch])).rows[0];
        if (!owned) throw new P.BudgetRefusal('task_fenced');
        const objective = await bindObjectiveCycle(db, { cycleId, nextMicros: micros });
        if (!objective.bound || objective.refused) throw new P.BudgetRefusal(objective.reason || 'objective_not_authorized');
        const { rows: [day] } = await db.query(`SELECT COALESCE(sum(reserved_usd_micros),0)::bigint AS used
          FROM scout_research_google_spend WHERE tenant_id=$1 AND usage_day=(clock_timestamp() AT TIME ZONE 'UTC')::date`, [tenantId]);
        if (Number(day.used) + micros > live.daily_google_usd_micros) throw new P.BudgetRefusal('grant_daily_budget');
        const usage = { budgetScope: BUDGET_SCOPE, cycleId, targetingHash: targetingRevision, scoutResearchStage: stageKey, fixture: true };
        const id = await reserveApiCall({ provider, operation, tenantId, missionId,
          estimatedUsd: micros / 1e6, pricingBasis: 'disposable_fixture', usage }, { db: pool, client: db, existingSchemaOnly: true });
        const debitId = randomUUID();
        await db.query(`INSERT INTO scout_research_google_spend
          (id,tenant_id,grant_id,cycle_number,usage_day,operation,reserved_usd_micros,api_usage_id)
          VALUES($1,$2,$3,$4,(clock_timestamp() AT TIME ZONE 'UTC')::date,$5,$6,$7)`,
        [debitId, tenantId, grantId, cycleNumber, operation, micros, id]);
        await db.query('COMMIT');
        debits.set(id, { debitId, usage, micros });
        return id;
      } catch (err) {
        await db.query('ROLLBACK');
        throw err;
      } finally { db.release(); }
    }

    async function settle(id, { status }) {
      const debit = debits.get(id);
      assert.ok(debit, 'settlement must own the reservation');
      await settleApiCall(id, { status, estimatedUsd: debit.micros / 1e6, usage: debit.usage }, { db: pool });
      await pool.query(`UPDATE scout_research_google_spend SET state=$2,finished_at=clock_timestamp()
        WHERE id=$1 AND state='reserved'`, [debit.debitId, status]);
    }

    async function search(intent) {
      const action = fault(cycleId, intent);
      if (action === 'before') throw Error('fixture interruption before reservation');
      const id = await reserve({ operation: 'trigger_event_serp_query', provider: 'serpapi', estimatedUsd: SEARCH_USD });
      if (action === 'reserved') throw Error('fixture interruption after reservation');
      await ownership.requireOwner(owner);
      // The only transport is a local fixture returning fixed results below.
      searches.push({ cycleId, query: intent.queryText });
      if (action === 'uncertain') {
        await settle(id, { status: 'uncertain' });
        throw Error('fixture lost response');
      }
      if (action === 'failed') {
        await settle(id, { status: 'error' });
        throw new P.BudgetRefusal('fixture_provider_failed');
      }
      await settle(id, { status: 'ok' });
      if (action === 'empty' || intent.queryText === QUERIES[0]) return { hits: [], facts: [{ id: 'empty-a' }] };
      if (intent.queryText === QUERIES[1]) return {
        hits: [{ sourceId: 'summary', pageText: SUMMARY, linkedUrls: new Set([LINK]), outcome: 'needs_investigation', missing: 'named operator' }],
        facts: [],
      };
      if (admission) {
        const reader = createEvidenceReader({
          provider: createAnthropicReaderProvider({ client: { messages: { create: async () => {
            readerDispatches.push(cycleId);
            if (readerOutcome === 'uncertain') throw new Error('fixture lost reader response');
            return {
            stop_reason: 'end_turn', model: MODEL, content: [{ type: 'text', text: JSON.stringify(compact(reading)) }],
            usage: { input_tokens: 500, output_tokens: 600, cache_read_input_tokens: 0, cache_creation_input_tokens: 0 },
            };
          } } } }), model: MODEL, budget,
        });
        const out = await reader.read({ pageText, category: CATEGORY, pageUrl: LINK, now: NOW });
        if (readerOutcome === 'uncertain') {
          assert.equal(out.status, 'degraded');
          throw new P.BudgetRefusal('evidence_reader_uncertain');
        }
        assert.equal(out.status, 'read', out.reason);
        assert.deepEqual(out.events.map((event) => event.status), ['verified', 'verified']);
        return { hits: [{ sourceId: LINK, outcome: 'verified', pageText, reading: out.reading,
          verification: out.verification, sourceReceipt: { status: 'retrieved', httpStatus: 200, finalUrl: LINK,
            observedAt: NOW.toISOString() } }], facts: [{ id: 'qualified-b',
              sourceId: LINK, actor: out.events[0].claim.organizationName }] };
      }
      const finding = await investigateSerpHit({
        title: 'Acme Health new location expansion',
        link: LINK,
        snippet: 'Medical clinic grand opening and ribbon cutting in Manchester NH',
      }, {
        triggerCategory: intent.category, city: intent.city,
        fetchPage: fixtureFetchPage([{ link: LINK, triggerCategory: CATEGORY }]),
      });
      assert.equal(finding.rejected, false, finding.reason);
      const canonical = qualifyTriggerEventCandidate(finding.candidate, { missionCities: [...mission.cities] });
      assert.equal(canonical.qualified, true, canonical.reason);
      assert.equal(qualifyTriggerEventCandidate(finding.candidate, { missionCities: ['Nashua'] }).reason, 'out_of_territory');
      assert.ok(canonical.organizationKey);
      assert.equal(allocation.tryAssign(canonical).accepted, true);
      assert.equal(allocation.tryAssign(canonical).reason, 'duplicate');
      return { hits: [{ sourceId: LINK, outcome: 'verified' }], facts: [{ id: 'qualified-b', organizationKey: canonical.organizationKey }] };
    }

    const budget = {
      async startCycle() {},
      reserve: (metadata) => reserve({ ...metadata, provider: 'anthropic' }),
      settle,
      async snapshot() {
        const { rows: [row] } = await pool.query(`SELECT COALESCE(sum(reserved_usd_micros),0) AS micros
          FROM scout_research_google_spend WHERE tenant_id=$1 AND grant_id=$2 AND cycle_number=$3`, [tenantId, grantId, cycleNumber]);
        return { committedUsd: Number(row.micros) / 1e6 };
      },
    };
    const models = {
      comprehend: async () => ({
        version: P.COMPREHENSION_VERSION, objectiveRef: obj, restatement: request.objectiveText, targetBuyer: 'Facility operator',
        categories: [CATEGORY], cities: [CITY], successCriteria: ['A named operator'], ambiguities: [],
      }),
      plan: async () => ({
        version: P.PLAN_VERSION, objectiveRef: obj, attempt: 1,
        hypotheses: [{ id: 'h1', statement: 'Local openings are discoverable', category: CATEGORY, basisObservationIds: [], falsifier: 'Empty results' }],
        intents: QUERIES.map((queryText, i) => ({
          id: `i${i + 1}`, category: CATEGORY, city: CITY, queryText, rank: i + 1,
          rationale: 'Research objective', expectedSignal: 'Opening announcement', hypothesisId: 'h1',
        })), abstentions: [],
      }),
      investigate: async () => ({
        version: P.NEXT_STEP_VERSION, hitRef: { sourceId: 'summary' }, action: 'search_for_operator',
        target: 'new clinic will open Manchester operator', derivedFromQuote: SUMMARY, reason: 'Verify the buyer',
      }),
      reflect: async () => ({
        version: P.REFLECTION_VERSION, cycleRef: { missionId, cycleId }, diagnoses: [], proposedMemoryNotes: [],
        proposedPlanChanges: [{ action: 'raise_rank', target: 'i2', reason: 'Found a qualified operator', citedFacts: ['qualified-b'] }],
      }),
    };
    const fencedModels = Object.fromEntries(Object.entries(models).map(([name, respond]) => [name, async () => {
      await ownership.requireOwner(owner);
      return respond();
    }]));
    const result = await runOwnedScoutResearchCycle({ ...opened, request, budget }, {
      owner, mission, models: fencedModels, modelId: MODEL,
      ports: { executeIntent: search, ...(admission ? { admissionSource } : {}) },
    });
    return result.maxReport;
  };
}

module.exports = { APPROVAL, QUERIES, createScoutIntelligenceFixture };
