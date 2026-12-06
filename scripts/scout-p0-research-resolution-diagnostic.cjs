#!/usr/bin/env node
'use strict';
/**
 * SCOUT-P0 research resolution / qualification yield diagnostic (READ ONLY).
 *
 * Render production shell (service pulseforge-api-migration, cwd /app):
 *
 *   cd /app && node scripts/scout-p0-research-resolution-diagnostic.cjs \
 *     --cycle moc_10_284a84518043be10
 *
 * Uses DATABASE_URL from the Render service environment. No mutations.
 */

const { Pool } = require('pg');

const CYCLE_RE = /^moc_[1-9][0-9]{0,9}_[a-f0-9]{16}$/;
const { buildEnrichmentEligibilitySql } = require('../utils/scoutEnrichmentEligibility');
const { CANONICAL_ENRICHABLE_SCOUT_VERTICALS } = require('../utils/replenishmentVertical');
const { isResearchRetainedUnclassifiableVertical } = require('../utils/replenishmentAdmissionAccounting');
const LONG_HOLD = require('../utils/scoutEnrichmentEligibility').LONG_HOLD_AFTER_ATTEMPT;
const VERTICALS = CANONICAL_ENRICHABLE_SCOUT_VERTICALS.map(v => v.toLowerCase());
// Eligibility SQL always binds verticals at $2::text[] (client_id = $1).
const ELIGIBILITY_SQL = buildEnrichmentEligibilitySql({ alias: 'u.', verticals: '$2::text[]' });
const TICKET_PLAN = 'scout-query-checkpoint-v1';
const TICKET_VER = 'scout-candidate-ticket-v1';
const TICKET_BIND = { tenant: '$3', fingerprint: '$4', plan: '$5', version: '$6' };

function parseArgs(argv) {
  const out = { cycle: null, tenant: '10', limitExamples: 8 };
  for (let i = 2; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--cycle' && argv[i + 1]) { out.cycle = argv[++i]; continue; }
    if (arg === '--tenant' && argv[i + 1]) { out.tenant = argv[++i]; continue; }
    if (arg === '--examples' && argv[i + 1]) { out.limitExamples = Math.min(20, Number(argv[++i]) || 8); continue; }
    throw new Error(`Unknown argument: ${arg}`);
  }
  if (!out.cycle || !CYCLE_RE.test(out.cycle)) throw new Error('Missing or invalid --cycle moc_<tenant>_<16hex>');
  return out;
}

function redactName(name) {
  const t = String(name || '').trim();
  if (!t) return '(unnamed)';
  if (t.length <= 4) return '****';
  return `${t.slice(0, 2)}***${t.slice(-2)}`;
}

function redactDomain(domain) {
  const d = String(domain || '').toLowerCase().replace(/^https?:\/\//, '').split('/')[0];
  if (!d) return null;
  const parts = d.split('.');
  if (parts.length < 2) return '***';
  return `***.${parts.slice(-2).join('.')}`;
}

function bump(map, key, n = 1) {
  map[key] = (map[key] || 0) + n;
}

function mapTicketReasonToPrimary({ ticketReason, ticketState, ev = {}, admissionEval = {}, queueEligibility }) {
  if (queueEligibility === 'attempt_limit_hold') return 'enrichment_attempt_limit_hold';
  if (ticketState === 'operator_review' || ticketReason === 'operator_review_required') return 'operator_review';
  if (ticketReason === 'identity_incomplete') return 'identity_incomplete';
  if (ticketReason === 'geography_unresolved') return 'geography_unresolved';
  if (ticketReason === 'evidence_budget_deferred') return 'per_cycle_evidence_budget';
  const fetchFailed = ev.evidenceOutcome === 'fetch_failed' || ev.outcome === 'fetch_failed';
  if (fetchFailed) return 'website_fetch_failed';
  const investigated = Boolean(ev.evidenceOutcome || ev.outcome || ev.durableCrawl);
  if (investigated && !(ev.outcome === 'evidence' || ev.evidenceOutcome === 'evidence')) {
    return 'website_no_facility_evidence';
  }
  if (admissionEval.reason === 'contradictory_business_type' || admissionEval.reason === 'segment_mismatch') {
    return 'affirmative_disqualification';
  }
  if (admissionEval.admitted === true) return 'qualified_admitted';
  if (ticketReason === 'business_evidence_dependency' || ticketReason === 'unresolved_business_evidence') {
    return 'autonomous_evidence_incomplete';
  }
  if (admissionEval.reason === 'unclassifiable_vertical') return 'facility_category_unresolved';
  return 'other_or_unknown';
}

function primaryBlockerFromCycleReceipt(admissionReceipt) {
  const counts = admissionReceipt?.counts || {};
  const we = admissionReceipt?.websiteEvidence || {};
  const evaluated = Number(counts.evaluated || 0);
  const investigated = Number(we.investigated ?? we.classificationAttempted ?? 0);
  const noEvidence = Number(we.noEvidence ?? we.reasons?.no_supported_business_evidence ?? 0);
  const fetchFailed = Number(we.fetchFailed ?? 0);
  const admitted = Number(we.classificationAdmitted ?? 0);
  const fit = Number(counts.fit || 0);
  const terminallyRejected = Number(counts.terminallyRejected || 0);
  const retained = Number(counts.retainedForResearch || 0);
  const rejected = admissionReceipt?.rejected || {};

  const exclusive = {
    qualified_admitted: fit,
    website_no_facility_evidence: noEvidence,
    website_fetch_failed: fetchFailed,
    per_cycle_evidence_budget: Math.max(0, evaluated - investigated),
    affirmative_disqualification: Number(rejected.contradictory_business_type || 0)
      + Number(rejected.segment_mismatch || 0)
      + Number(rejected.restaurant_boh_only || 0),
    outside_geography: Number(rejected.outside_geography || 0),
    identity_incomplete: Number(rejected.insufficient_business_fit || 0),
    terminal_other_rejected: Math.max(0, terminallyRejected
      - Number(rejected.contradictory_business_type || 0)
      - Number(rejected.segment_mismatch || 0)
      - Number(rejected.outside_geography || 0)
      - Number(rejected.insufficient_business_fit || 0)),
    operator_review: 0,
  };
  const sum = Object.values(exclusive).reduce((a, b) => a + b, 0);
  return {
    source: 'persisted_scoutAdmissionReceipt_plus_websiteEvidence',
    evaluated,
    retainedForResearch: retained,
    terminallyRejected,
    exclusive,
    sum,
    reconcilesToEvaluated: sum === evaluated,
    residualIfMismatch: evaluated - sum,
    note: retained > 0 && fit === 0
      ? 'retainedForResearch rows are unclassifiable_vertical research continuation; per_cycle_evidence_budget counts unevaluated website slots this cycle.'
      : null,
  };
}

function placesCoverageFromPayload(providerReceipt, queryProgression) {
  const out = {
    insufficient_coverage_blocker: providerReceipt?.discovery?.blocker || null,
    provider_reports: (providerReceipt?.providers || []).map(p => ({
      provider: p.provider,
      status: p.status,
      executed: p.executed,
      rawResultCount: p.rawResultCount,
      queryCount: p.queryCount,
    })),
    continuation_statuses: queryProgression?.continuation?.statuses || null,
    observedQueries: queryProgression?.observedQueries ?? null,
    handledQueries: queryProgression?.handledQueries ?? null,
    unresolvedQueries: queryProgression?.unresolvedQueries ?? null,
    tenantMemory: queryProgression?.tenantMemory || null,
  };
  const statuses = out.continuation_statuses || {};
  out.orchestration_budget_signals = {
    cycle_page_budget_reached: statuses.cycle_page_budget_reached ?? 0,
    finite_query_exhausted: statuses.finite_query_exhausted ?? 0,
    page_token_not_ready: statuses.page_token_not_ready ?? 0,
    tenant_query_evidence_partial: statuses.tenant_query_evidence_partial ?? 0,
    tenant_query_previously_searched: statuses.tenant_query_previously_searched ?? 0,
  };
  const places = out.provider_reports.find(r => r.provider === 'google_places');
  out.places_executed_with_results = places?.executed === true && (places?.rawResultCount || 0) > 0;
  out.places_executed_empty = places?.executed === true && (places?.rawResultCount || 0) === 0;
  out.places_not_executed = places?.executed !== true;
  return out;
}

function staticCodePathAudit() {
  const fs = require('node:fs');
  const loop = fs.readFileSync(require.resolve('../services/maxOutboundControlLoop'), 'utf8');
  const admissionUsesPm = /acquireBusinessEvidence\(/.test(loop);
  const admissionUsesFacility = /acquireFacilityBuyerEvidence/.test(loop);
  return {
    admissionWebsitePath: admissionUsesPm && !admissionUsesFacility
      ? 'acquireBusinessEvidence (PM/STR-oriented)' : 'mixed_or_unknown',
    facilityBuyerEvidenceModule: 'services/scoutFacilityBuyerEvidenceCompletion.js',
    facilityBuyerOnAdmissionPath: admissionUsesFacility,
    facilityBuyerOnEnrichmentPath: fs.readFileSync(
      require.resolve('../services/scoutFacilityBuyerEvidenceCompletion'), 'utf8',
    ).includes('attemptBuyerEvidenceCompletionBeforeBouncer'),
    facilityResearchRecoveryGate: 'SCOUT_ANCHOR_FACILITY_RECOVERY_ENABLED + researchCandidateSink (research-only scope)',
    fitVsRetainedSemantics: {
      fit: 'counters.fit: admitted evaluateFacilityResearch / replenishment admission only',
      retainedForResearch: 'recordUnclassifiableVerticalAccounting when unclassifiable_vertical + autonomous research path remains (NOT fit)',
      reference: 'utils/replenishmentAdmissionAccounting.js',
    },
  };
}

async function loadCycleEvent(client, tenant, cycle) {
  return (await client.query(
    `SELECT id, created_at, payload
     FROM acquisition_outbound_events
     WHERE tenant_id = $1 AND event_type = 'max_outbound_control'
       AND payload->>'cycleId' = $2
     ORDER BY created_at DESC LIMIT 1`,
    [tenant, cycle],
  )).rows[0];
}

async function loadAuxEvents(client, tenant, cycle, fingerprint) {
  const progression = (await client.query(
    `SELECT created_at, payload FROM acquisition_outbound_events
     WHERE tenant_id = $1 AND event_type = 'scout_query_progression'
       AND (payload->>'cycleId' = $2 OR id LIKE $3)
     ORDER BY created_at DESC LIMIT 3`,
    [tenant, cycle, `%${cycle.slice(-16)}%`],
  )).rows;
  const candidateProg = (await client.query(
    `SELECT created_at, payload FROM acquisition_outbound_events
     WHERE tenant_id = $1 AND event_type = 'scout_candidate_work_progression'
       AND payload::text LIKE $2
     ORDER BY created_at DESC LIMIT 3`,
    [tenant, `%${cycle}%`],
  )).rows;
  const cursor = (await client.query(
    `SELECT created_at, payload FROM acquisition_outbound_events
     WHERE tenant_id = $1 AND event_type = 'scout_business_evidence_cursor'
       AND payload::text LIKE $2
     ORDER BY (payload->>'sequence')::int DESC LIMIT 2`,
    [tenant, fingerprint ? `%${fingerprint.slice(0, 24)}%` : `%${cycle.slice(-16)}%`],
  )).rows;
  return { queryProgressionEvents: progression, candidateWorkEvents: candidateProg, evidenceCursorEvents: cursor };
}

async function main() {
  const { cycle, tenant, limitExamples } = parseArgs(process.argv);
  const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: String(process.env.DATABASE_SSL || '').toLowerCase() === 'false' ? false : { rejectUnauthorized: false },
    max: 1,
  });
  const client = await pool.connect();
  const report = {
    schemaVersion: 2,
    readOnly: true,
    cycleId: cycle,
    tenantId: tenant,
    generatedAt: new Date().toISOString(),
    renderShellCommand: `cd /app && node scripts/scout-p0-research-resolution-diagnostic.cjs --cycle ${cycle}`,
    codePathAudit: staticCodePathAudit(),
    warnings: [],
  };
  try {
    await client.query('BEGIN TRANSACTION READ ONLY');
    await client.query("SET LOCAL statement_timeout = '180s'");
    await client.query("SET LOCAL lock_timeout = '2s'");
    report.observedAt = (await client.query('SELECT transaction_timestamp() AS ts, current_database() AS db')).rows[0];

    const cycleRow = await loadCycleEvent(client, tenant, cycle);
    if (!cycleRow) {
      report.error = 'cycle_event_not_found';
      throw new Error('cycle_event_not_found');
    }
    const p = cycleRow.payload || {};
    const admissionReceipt = p.scoutAdmissionReceipt || {};
    const counts = admissionReceipt.counts || {};

    report.cycle = {
      createdAt: cycleRow.created_at,
      researchOnly: p.researchOnly === true,
      scoutDiscoveryAttempted: p.scoutDiscoveryAttempted === true,
      scoutRetainedForResearch: p.scoutRetainedForResearch ?? null,
      scoutSearchFingerprint: p.scoutSearchFingerprint || null,
      replenishment: p.replenishment || null,
      evidenceProgression: p.scoutEvidenceProgression || null,
      candidateWorkSnapshot: p.scoutCandidateWork || null,
      queryProgression: p.scoutQueryProgression || null,
      websiteEvidence: p.scoutWebsiteEvidence || admissionReceipt.websiteEvidence || null,
    };

    report.fitRetentionSemantics = {
      production: {
        fit: counts.fit ?? null,
        retainedForResearch: counts.retainedForResearch ?? null,
        terminallyRejected: counts.terminallyRejected ?? null,
        admittedToEnrichment: counts.admittedToEnrichment ?? null,
        evaluated: counts.evaluated ?? null,
        discovered: counts.discovered ?? null,
      },
      explanation: report.codePathAudit.fitVsRetainedSemantics,
      contradictionResolved: (counts.fit === 0 && (counts.retainedForResearch || 0) > 0)
        ? 'EXPECTED on migration/render-current-main: retainedForResearch counts research-in-progress unclassifiable_vertical tickets, not admission fit.'
        : 'No fit/retention tension in receipt.',
      researchLedgerInsertsThisCycle: null,
    };

    const fingerprint = p.scoutSearchFingerprint;
    const aux = await loadAuxEvents(client, tenant, cycle, fingerprint);
    report.auxiliaryEvents = aux;

    const grantCycle = (await client.query(
      `SELECT grant_id, cycle_number, state, result FROM scout_research_only_cycles WHERE cycle_id = $1 LIMIT 1`,
      [cycle],
    )).rows[0];
    if (grantCycle) {
      report.fitRetentionSemantics.researchLedgerInsertsThisCycle = (await client.query(
        `SELECT count(*)::int AS n FROM scout_research_candidates
         WHERE tenant_id = $1 AND grant_id = $2 AND cycle_number = $3`,
        [tenant, grantCycle.grant_id, grantCycle.cycle_number],
      )).rows[0].n;
      report.researchOnlyCycle = {
        retainedCandidates: grantCycle.result?.retainedCandidates ?? null,
        acceptedCandidates: grantCycle.result?.acceptedCandidates ?? null,
        scorecard: grantCycle.result?.scorecard || null,
      };
    }

    report.placesCoverage = placesCoverageFromPayload(p.scoutProviderReceipt, p.scoutQueryProgression);
    report.primaryBlockerFromCycleReceipt = primaryBlockerFromCycleReceipt(admissionReceipt);
    report.deployedRenderCommit = process.env.RENDER_GIT_COMMIT || null;

    const clientId = Number(tenant);
    report.attemptLimitHold = await analyzeAttemptLimits(client, clientId, fingerprint);

    const evalWindowStart = new Date(new Date(cycleRow.created_at).getTime() - 45 * 60 * 1000).toISOString();
    const evalWindowEnd = new Date(new Date(cycleRow.created_at).getTime() + 45 * 60 * 1000).toISOString();

    const cycleCandidateAnalysis = await analyzeCycleCandidates(client, {
      tenant,
      fingerprint,
      clientId,
      evalWindowStart,
      evalWindowEnd,
      limitExamples,
      expectedEvaluated: counts.evaluated,
    });
    report.hundredCandidateAccounting = cycleCandidateAnalysis;

    report.backlogOverlap = await analyzeBacklogIdentityGeography(client, tenant, fingerprint, p.scoutCandidateWork);

    report.lifecycleOperatorReview = await analyzeOperatorReview(client, tenant, fingerprint);

    report.websiteEvidenceRoutes = {
      persistedTelemetry: report.cycle.websiteEvidence,
      admissionPathModule: 'scoutWebsiteBusinessEvidence.acquireBusinessEvidence',
      enrichmentPathModule: 'scoutFacilityBuyerEvidenceCompletion.acquireFacilityBuyerEvidence',
      facilityBuyerInvocationsOnAdmissionPath: 0,
      pmStrInvocationsInferred: report.cycle.websiteEvidence?.investigated ?? null,
      note: 'Admission path never calls acquireFacilityBuyerEvidence in deployed code; outcome_evidence on tickets reflects PM/STR crawler only.',
    };

    await client.query('ROLLBACK');
    console.log(JSON.stringify(report, null, 2));
    process.exit(0);
  } catch (error) {
    try { await client.query('ROLLBACK'); } catch (_) { /* ignore */ }
    report.fatal = error.message || String(error);
    console.log(JSON.stringify(report, null, 2));
    process.exit(error.message === 'cycle_event_not_found' ? 2 : 1);
  } finally {
    client.release();
    await pool.end();
  }
}

async function analyzeAttemptLimits(client, clientId, fingerprint) {
  const total = (await client.query(
    `SELECT count(*)::int AS n FROM scout_unenriched u
     WHERE u.client_id = $1 AND (${ELIGIBILITY_SQL}) = 'attempt_limit_hold'`,
    [clientId, VERTICALS],
  )).rows[0].n;

  const breakdown = (await client.query(
    `SELECT
       count(*) FILTER (WHERE COALESCE(enrichment_attempts,0) >= $3 AND last_attempt_at IS NULL)::int AS attempts_ge_cap_null_last,
       count(*) FILTER (WHERE COALESCE(enrichment_attempts,0) >= $3 AND last_attempt_at > NOW() - INTERVAL '7 days')::int AS attempts_ge_cap_recent,
       count(*) FILTER (WHERE COALESCE(enrichment_attempts,0) >= $3 AND last_attempt_at <= NOW() - INTERVAL '7 days')::int AS attempts_ge_cap_stale,
       count(*) FILTER (WHERE COALESCE(enrichment_attempts,0) = 0)::int AS attempts_zero,
       count(*) FILTER (WHERE COALESCE(enrichment_attempts,0) = 1)::int AS attempts_one,
       count(*) FILTER (WHERE COALESCE(enrichment_attempts,0) = 2)::int AS attempts_two,
       count(*) FILTER (WHERE COALESCE(enrichment_attempts,0) >= 3)::int AS attempts_three_plus
     FROM scout_unenriched u WHERE u.client_id = $1 AND (${ELIGIBILITY_SQL}) = 'attempt_limit_hold'`,
    [clientId, VERTICALS, LONG_HOLD],
  )).rows[0];

  const ticketJoinParams = fingerprint
    ? [clientId, VERTICALS, String(clientId), fingerprint, TICKET_PLAN, TICKET_VER]
    : null;
  const tb = TICKET_BIND;

  const deferredOverlap = fingerprint ? (await client.query(
    `SELECT count(*)::int AS n FROM scout_unenriched u
     WHERE u.client_id = $1 AND (${ELIGIBILITY_SQL}) = 'attempt_limit_hold'
       AND EXISTS (
         SELECT 1 FROM scout_candidate_work w
         WHERE w.tenant_id = ${tb.tenant} AND w.search_fingerprint = ${tb.fingerprint}
           AND w.plan_version = ${tb.plan} AND w.ticket_version = ${tb.version}
           AND w.state IN ('deferred','blocked','pending')
           AND lower(trim(u.domain)) = lower(trim(
             COALESCE(
               (SELECT m.raw_candidate->>'domain' FROM scout_candidate_memberships m
                WHERE m.candidate_key = w.candidate_key AND m.tenant_id = w.tenant_id
                  AND m.search_fingerprint = w.search_fingerprint LIMIT 1),
               ''
             )))
       )`,
    ticketJoinParams,
  )).rows[0].n : null;

  const overlap = fingerprint ? (await client.query(
    `SELECT w.reason AS ticket_reason, count(DISTINCT u.id)::int AS n
     FROM scout_unenriched u
     JOIN scout_candidate_work w ON w.tenant_id = ${tb.tenant} AND w.search_fingerprint = ${tb.fingerprint}
       AND w.plan_version = ${tb.plan} AND w.ticket_version = ${tb.version}
     JOIN scout_candidate_memberships m ON m.candidate_key = w.candidate_key
       AND m.tenant_id = w.tenant_id AND m.search_fingerprint = w.search_fingerprint
       AND m.plan_version = w.plan_version AND m.ticket_version = w.ticket_version
     WHERE u.client_id = $1 AND (${ELIGIBILITY_SQL}) = 'attempt_limit_hold'
       AND lower(trim(u.domain)) = lower(trim(COALESCE(m.raw_candidate->>'domain', '')))
     GROUP BY w.reason ORDER BY n DESC LIMIT 20`,
    ticketJoinParams,
  )).rows : [];

  const holdIdentityOverlap = fingerprint ? (await client.query(
    `SELECT count(DISTINCT u.id)::int AS n FROM scout_unenriched u
     JOIN scout_candidate_work w ON w.tenant_id = ${tb.tenant} AND w.search_fingerprint = ${tb.fingerprint}
       AND w.plan_version = ${tb.plan} AND w.ticket_version = ${tb.version} AND w.reason = 'identity_incomplete'
     JOIN scout_candidate_memberships m ON m.candidate_key = w.candidate_key AND m.tenant_id = w.tenant_id
       AND m.search_fingerprint = w.search_fingerprint AND m.plan_version = w.plan_version
       AND m.ticket_version = w.ticket_version
     WHERE u.client_id = $1 AND (${ELIGIBILITY_SQL}) = 'attempt_limit_hold'
       AND lower(trim(u.domain)) = lower(trim(COALESCE(m.raw_candidate->>'domain', '')))`,
    ticketJoinParams,
  )).rows[0].n : null;

  const holdGeoOverlap = fingerprint ? (await client.query(
    `SELECT count(DISTINCT u.id)::int AS n FROM scout_unenriched u
     JOIN scout_candidate_work w ON w.tenant_id = ${tb.tenant} AND w.search_fingerprint = ${tb.fingerprint}
       AND w.plan_version = ${tb.plan} AND w.ticket_version = ${tb.version} AND w.reason = 'geography_unresolved'
     JOIN scout_candidate_memberships m ON m.candidate_key = w.candidate_key AND m.tenant_id = w.tenant_id
       AND m.search_fingerprint = w.search_fingerprint AND m.plan_version = w.plan_version
       AND m.ticket_version = w.ticket_version
     WHERE u.client_id = $1 AND (${ELIGIBILITY_SQL}) = 'attempt_limit_hold'
       AND lower(trim(u.domain)) = lower(trim(COALESCE(m.raw_candidate->>'domain', '')))`,
    ticketJoinParams,
  )).rows[0].n : null;

  const holdAutonomousRoutes = fingerprint ? (await client.query(
    `SELECT count(DISTINCT u.id)::int AS n FROM scout_unenriched u
     JOIN scout_candidate_work w ON w.tenant_id = ${tb.tenant} AND w.search_fingerprint = ${tb.fingerprint}
       AND w.plan_version = ${tb.plan} AND w.ticket_version = ${tb.version}
     JOIN scout_candidate_memberships m ON m.candidate_key = w.candidate_key AND m.tenant_id = w.tenant_id
       AND m.search_fingerprint = w.search_fingerprint AND m.plan_version = w.plan_version
       AND m.ticket_version = w.ticket_version
     WHERE u.client_id = $1 AND (${ELIGIBILITY_SQL}) = 'attempt_limit_hold'
       AND w.state IN ('deferred','blocked','pending')
       AND w.reason IN ('business_evidence_dependency','unresolved_business_evidence',
         'evidence_budget_deferred','transient_business_evidence_failure','geography_unresolved')
       AND lower(trim(u.domain)) = lower(trim(COALESCE(m.raw_candidate->>'domain', '')))`,
    ticketJoinParams,
  )).rows[0].n : null;

  const holdShouldBeOperatorReview = fingerprint ? (await client.query(
    `SELECT count(DISTINCT u.id)::int AS n FROM scout_unenriched u
     JOIN scout_candidate_work w ON w.tenant_id = ${tb.tenant} AND w.search_fingerprint = ${tb.fingerprint}
       AND w.plan_version = ${tb.plan} AND w.ticket_version = ${tb.version}
     JOIN scout_candidate_memberships m ON m.candidate_key = w.candidate_key AND m.tenant_id = w.tenant_id
       AND m.search_fingerprint = w.search_fingerprint AND m.plan_version = w.plan_version
       AND m.ticket_version = w.ticket_version
     WHERE u.client_id = $1 AND (${ELIGIBILITY_SQL}) = 'attempt_limit_hold'
       AND w.state IN ('blocked','deferred')
       AND (w.outcome_evidence->>'autonomousExhausted')::boolean IS TRUE
       AND lower(trim(u.domain)) = lower(trim(COALESCE(m.raw_candidate->>'domain', '')))`,
    ticketJoinParams,
  )).rows[0].n : null;

  const holdTerminalHandled = fingerprint ? (await client.query(
    `SELECT count(DISTINCT u.id)::int AS n FROM scout_unenriched u
     JOIN scout_candidate_work w ON w.tenant_id = ${tb.tenant} AND w.search_fingerprint = ${tb.fingerprint}
       AND w.plan_version = ${tb.plan} AND w.ticket_version = ${tb.version} AND w.state = 'handled'
     JOIN scout_candidate_memberships m ON m.candidate_key = w.candidate_key AND m.tenant_id = w.tenant_id
       AND m.search_fingerprint = w.search_fingerprint AND m.plan_version = w.plan_version
       AND m.ticket_version = w.ticket_version
     WHERE u.client_id = $1 AND (${ELIGIBILITY_SQL}) = 'attempt_limit_hold'
       AND lower(trim(u.domain)) = lower(trim(COALESCE(m.raw_candidate->>'domain', '')))`,
    ticketJoinParams,
  )).rows[0].n : null;

  return {
    scout_unenriched_total: total,
    drivenByField: 'enrichment_attempts (NOT scout_candidate_work.attempts)',
    holdThreshold: LONG_HOLD,
    breakdown,
    ticketReasonOverlapOnHoldRows: overlap,
    holdRowsWithOpenTicketWork: deferredOverlap,
    holdOverlapIdentityIncomplete: holdIdentityOverlap,
    holdOverlapGeographyUnresolved: holdGeoOverlap,
    holdRowsWithAutonomousTicketRoutesRemaining: holdAutonomousRoutes,
    holdRowsLinkedToAutonomousExhaustedTicket: holdShouldBeOperatorReview,
    holdRowsLinkedToHandledTickets: holdTerminalHandled,
    ticketAttemptsNote: 'scout_candidate_work.attempts increments on claimDue per control cycle',
  };
}

async function analyzeCycleCandidates(client, opts) {
  const { tenant, fingerprint, clientId, evalWindowStart, evalWindowEnd, limitExamples, expectedEvaluated } = opts;
  if (!fingerprint) {
    return { error: 'no_fingerprint', primaryBlockerExclusive: {}, reconcilesTo100: false };
  }

  const { evaluateReplenishmentAdmission } = require('../utils/replenishmentVertical');
  const { resolveMissionAllowedCities } = require('../utils/missionGeography');
  const mission = (await client.query(
    `SELECT m.payload FROM acquisition_missions m
     JOIN acquisition_outbound_programs p ON p.source_mission_id = m.id AND p.tenant_id = m.tenant_id
     WHERE m.tenant_id = $1 AND p.mode <> 'revoked' ORDER BY p.authorized_at DESC LIMIT 1`,
    [tenant],
  )).rows[0]?.payload;
  const structured = mission?.structuredMission || {};
  const admissionContext = {
    tenantId: tenant,
    facilityResearchRecovery: true,
    missionSegments: structured.market?.eligibleSubsegments || null,
    missionCities: structured.geography?.cities || null,
    allowedCities: resolveMissionAllowedCities({ missionCities: structured.geography?.cities }),
  };

  const rows = (await client.query(
    `SELECT DISTINCT ON (w.candidate_key)
            w.candidate_key, w.state, w.reason, w.attempts, w.outcome_evidence, m.raw_candidate
     FROM scout_candidate_work w
     JOIN scout_candidate_memberships m USING (tenant_id, search_fingerprint, plan_version, ticket_version, candidate_key)
     WHERE w.tenant_id = $1 AND w.search_fingerprint = $2
       AND w.plan_version = $3 AND w.ticket_version = $4
       AND w.updated_at BETWEEN $5::timestamptz AND $6::timestamptz
     ORDER BY w.candidate_key, w.updated_at DESC`,
    [tenant, fingerprint, TICKET_PLAN, TICKET_VER, evalWindowStart, evalWindowEnd],
  )).rows;

  const primary = {};
  const overlapping = { missing_website: 0, missing_name: 0, geo_deferred: 0, identity_ticket: 0 };
  const examples = [];
  let facilityBuyerPath = 0;
  let pmPath = 0;

  for (const row of rows) {
    const raw = row.raw_candidate || {};
    const name = raw.name || raw.company || raw.companyName;
    const domain = raw.domain || raw.website || raw.url;
    const ev = row.outcome_evidence && typeof row.outcome_evidence === 'object' ? row.outcome_evidence : {};
    const admissionEval = evaluateReplenishmentAdmission(raw, admissionContext);
    const fd = admissionEval.facilityDecision || {};

    if (!String(raw.website || raw.url || raw.domain || '').trim()) overlapping.missing_website += 1;
    if (!String(name || '').trim()) overlapping.missing_name += 1;
    if (fd.geography?.status === 'deferred') overlapping.geo_deferred += 1;
    if (row.reason === 'identity_incomplete') overlapping.identity_ticket += 1;

    const domainNorm = String(domain || '').replace(/^https?:\/\//, '').split('/')[0];
    let queueEligibility = null;
    if (domainNorm) {
      const q = (await client.query(
        `SELECT (${ELIGIBILITY_SQL}) AS eligibility FROM scout_unenriched u
         WHERE u.client_id = $1 AND lower(u.domain) = lower($3) LIMIT 1`,
        [clientId, VERTICALS, domainNorm],
      )).rows[0];
      queueEligibility = q?.eligibility || null;
    }

    const blocker = mapTicketReasonToPrimary({
      ticketReason: row.reason,
      ticketState: row.state,
      ev,
      admissionEval,
      queueEligibility,
    });
    bump(primary, blocker);

    if (ev.buyer_evidence_completion || ev.facilityBuyer) facilityBuyerPath += 1;
    else if (ev.evidenceOutcome || ev.outcome || ev.durableCrawl) pmPath += 1;

    if (examples.length < limitExamples) {
      examples.push({
        candidateKey: row.candidate_key,
        company: redactName(name),
        domain: redactDomain(domain),
        ticketState: row.state,
        ticketReason: row.reason,
        primaryBlocker: blocker,
        admissionReason: admissionEval.reason,
        evidenceOutcome: ev.evidenceOutcome || ev.outcome || null,
        evidenceReason: ev.reason || ev.crawlReason || null,
        researchRetained: isResearchRetainedUnclassifiableVertical({
          ticketOutcome: { state: row.state, reason: row.reason, evidence: ev },
        }),
      });
    }
  }

  const sum = Object.values(primary).reduce((a, b) => a + b, 0);
  return {
    window: { from: evalWindowStart, to: evalWindowEnd },
    distinctCandidatesInWindow: rows.length,
    expectedEvaluatedFromReceipt: expectedEvaluated,
    primaryBlockerExclusive: primary,
    primaryBlockerSum: sum,
    reconcilesTo100: sum === expectedEvaluated,
    reconciliationNote: sum === expectedEvaluated ? null
      : `Distinct ticket rows in window=${rows.length} vs receipt evaluated=${expectedEvaluated}. Use receipt websiteEvidence + candidateWork byReason for cycle-level allocation when window under-counts.`,
    overlappingDimensions: overlapping,
    websitePathInference: { pmStrOutcomeEvidenceRows: pmPath, facilityBuyerMarkedRows: facilityBuyerPath },
    examples,
  };
}

const TICKET_SCOPE_WHERE = `w.tenant_id = $1::text AND w.search_fingerprint = $2::text
  AND w.plan_version = $3::text AND w.ticket_version = $4::text`;

function ticketScopeParams(tenant, fingerprint) {
  return [String(tenant), String(fingerprint), TICKET_PLAN, TICKET_VER];
}

async function analyzeBacklogIdentityGeography(client, tenant, fingerprint, snapshot) {
  const byReason = snapshot?.byReason || {};
  const scope = fingerprint ? ticketScopeParams(tenant, fingerprint) : null;
  const dbCounts = scope ? (await client.query(
    `SELECT reason, count(*)::int AS n FROM scout_candidate_work w
     WHERE ${TICKET_SCOPE_WHERE}
       AND w.reason IN ('identity_incomplete','geography_unresolved')
     GROUP BY w.reason`,
    scope,
  )).rows : [];
  const missingWebsite = scope ? (await client.query(
    `SELECT count(DISTINCT w.candidate_key)::int AS n
     FROM scout_candidate_work w
     JOIN scout_candidate_memberships m USING (tenant_id, search_fingerprint, plan_version, ticket_version, candidate_key)
     WHERE ${TICKET_SCOPE_WHERE}
       AND w.reason = 'identity_incomplete'
       AND COALESCE(m.raw_candidate->>'website', m.raw_candidate->>'url', m.raw_candidate->>'domain', '') = ''`,
    scope,
  )).rows[0].n : null;

  const both = scope ? (await client.query(
    `SELECT count(DISTINCT w.candidate_key)::int AS n FROM scout_candidate_work w
     WHERE ${TICKET_SCOPE_WHERE}
       AND w.reason IN ('identity_incomplete','geography_unresolved')
       AND EXISTS (
         SELECT 1 FROM scout_candidate_memberships m
         WHERE m.candidate_key = w.candidate_key AND m.tenant_id = w.tenant_id
           AND m.search_fingerprint = w.search_fingerprint AND m.plan_version = w.plan_version
           AND m.ticket_version = w.ticket_version
           AND COALESCE(m.raw_candidate->>'source', m.raw_candidate->>'discoverySource', '') LIKE '%places%'
       )`,
    scope,
  )).rows[0].n : null;

  const identityGeoFieldIntersection = scope ? (await client.query(
    `SELECT count(DISTINCT w.candidate_key)::int AS n
     FROM scout_candidate_work w
     JOIN scout_candidate_memberships m USING (tenant_id, search_fingerprint, plan_version, ticket_version, candidate_key)
     WHERE ${TICKET_SCOPE_WHERE}
       AND COALESCE(m.raw_candidate->>'website', m.raw_candidate->>'url', m.raw_candidate->>'domain', '') = ''
       AND COALESCE(NULLIF(trim(m.raw_candidate->>'location'), ''),
         NULLIF(trim(m.raw_candidate->>'address'), ''),
         NULLIF(trim(m.raw_candidate->>'formattedAddress'), ''), '') = ''`,
    scope,
  )).rows[0].n : null;

  const identityAndGeographyTicketUnion = scope ? (await client.query(
    `SELECT count(DISTINCT w.candidate_key)::int AS n FROM scout_candidate_work w
     WHERE ${TICKET_SCOPE_WHERE}
       AND w.reason IN ('identity_incomplete', 'geography_unresolved')`,
    scope,
  )).rows[0].n : null;

  const snapIdentity = byReason.identity_incomplete ?? null;
  const snapGeo = byReason.geography_unresolved ?? null;
  const dbIdentity = scope ? (dbCounts.find(r => r.reason === 'identity_incomplete')?.n ?? 0) : null;
  const dbGeo = scope ? (dbCounts.find(r => r.reason === 'geography_unresolved')?.n ?? 0) : null;

  return {
    cycleEndSnapshotByReason: byReason,
    cycleEndSnapshot: { identity_incomplete: snapIdentity, geography_unresolved: snapGeo },
    currentDbByReason: { identity_incomplete: dbIdentity, geography_unresolved: dbGeo },
    dbIdentityIncomplete: dbIdentity,
    dbGeographyUnresolved: dbGeo,
    identityIncompleteMissingWebsiteField: missingWebsite,
    identityOrGeoWithPlacesSource: both,
    membershipMissingWebsiteAndLocation: identityGeoFieldIntersection,
    distinctKeysWithIdentityOrGeographyTicketReason: identityAndGeographyTicketUnion,
    receiptVsCurrentDb: scope ? {
      sameFingerprintScope: true,
      searchFingerprint: fingerprint,
      explanation: 'scoutCandidateWork.byReason on the cycle event is a point-in-time ticket-store snapshot at cycle end. currentDb* re-queries scout_candidate_work now for the same tenant/fingerprint/plan/ticket scope. Lower current counts with higher cycle-end snapshot counts mean ticket reasons/states moved after this cycle (e.g. into evidence_budget_deferred / business_evidence_dependency). null db fields without scope mean scoutSearchFingerprint was missing on the cycle payload.',
      snapshotMinusCurrentIdentity: snapIdentity != null && dbIdentity != null ? snapIdentity - dbIdentity : null,
      snapshotMinusCurrentGeography: snapGeo != null && dbGeo != null ? snapGeo - dbGeo : null,
    } : { sameFingerprintScope: false, explanation: 'No scoutSearchFingerprint on cycle event; use cycleEndSnapshot only.' },
    overlapNote: 'Ticket reason is one row per candidate_key; intersection counts memberships missing both website and location fields (upstream payload gaps).',
  };
}

async function analyzeOperatorReview(client, tenant, fingerprint) {
  if (!fingerprint) return null;
  const scope = ticketScopeParams(tenant, fingerprint);
  const exhaustedBlocked = (await client.query(
    `SELECT count(*)::int AS n FROM scout_candidate_work w
     WHERE ${TICKET_SCOPE_WHERE}
       AND w.state IN ('blocked','deferred')
       AND (w.outcome_evidence->>'autonomousExhausted')::boolean IS TRUE
       AND w.reason NOT IN ('operator_review_required')`,
    scope,
  )).rows[0].n;
  const operatorState = (await client.query(
    `SELECT count(*)::int AS n FROM scout_candidate_work w
     WHERE ${TICKET_SCOPE_WHERE}
       AND w.state = 'operator_review'`,
    scope,
  )).rows[0].n;
  const pendingActions = (await client.query(
    `SELECT count(*)::int AS n FROM agent_actions
     WHERE client_id = $1::integer
       AND action_type = 'scout_acquisition_operator_review' AND status = 'pending'`,
    [Number(tenant)],
  )).rows[0].n;
  return {
    operatorReviewTicketState: operatorState,
    pendingOperatorActions: pendingActions,
    autonomousExhaustedStillBlockedOrDeferred: exhaustedBlocked,
    lifecycleViolationCount: exhaustedBlocked,
    plausibleExhaustedNotOperatorReview: exhaustedBlocked,
  };
}

main();