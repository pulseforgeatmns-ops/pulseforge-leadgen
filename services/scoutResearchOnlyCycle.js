'use strict';
// SPEC-SCOUT-P0-003 scheduler branch. Runs only for Tenant 10, only while the
// email recovery is in maintenance, and only with an open research-only grant.
// It runs Scout discovery and raw queue admission, then returns: the existing
// recovery halt still covers enrichment, preparation, AO refill and outbound.
const grants = require('./scoutResearchOnlyGrant');

// Discovery only needs a positive deficit to run; one page per cycle is
// enforced by the durable page store, spend by the Tenant 10 meter.
const RESEARCH_PLAN = Object.freeze({ shouldReplenish: true, deficit: 20, targetDays: 0, targetInventory: 0,
  cleanInventory: 0, planningDailyCapacity: 0, dispatchCapacityNow: 0, recommendedSafeDailyCapacity: 0 });

async function openGrant(pool) {
  const { rows } = await pool.query(`SELECT to_regclass('public.scout_research_only_grants') IS NOT NULL
    AND to_regclass('public.scout_research_missions') IS NOT NULL AS present`);
  if (!rows[0]?.present) return 'schema_missing';
  return (await pool.query("SELECT grant_id,search_fingerprint FROM scout_research_only_grants WHERE tenant_id='10' AND revoked_at IS NULL LIMIT 1")).rows[0] || null;
}

// Read-only admission hint for the direct Max dispatcher. The research cycle
// still performs every canonical grant, lease, revision and spend check.
async function hasResearchOnlyOpportunity(pool, env = process.env) {
  if (!grants.schedulerEnabled(env)) return false;
  const recovery = await require('./anchorEmailRecovery').loadRecoveryState(pool, { env });
  if (recovery.mode !== 'maintenance') return false;
  const grant = await openGrant(pool);
  return Boolean(grant) && grant !== 'schema_missing';
}

async function spendForCycle(pool, claim) {
  const { rows } = await pool.query(`SELECT operation,state,count(*)::int AS attempts,sum(reserved_usd_micros)::int AS micros
    FROM scout_research_google_spend WHERE grant_id=$1 AND cycle_number=$2 GROUP BY operation,state ORDER BY operation,state`,
  [claim.grantId, claim.cycleNumber]);
  return { attempts: rows, reservedUsdMicros: rows.reduce((sum, row) => sum + row.micros, 0) };
}

async function readDurableRetainedCount(pool, claim) {
  const retained = await pool.query(`SELECT count(*)::int AS retained FROM scout_research_candidates
    WHERE tenant_id=$1 AND grant_id=$2 AND cycle_number=$3`, ['10', claim.grantId, claim.cycleNumber]);
  const count = Number(retained.rows[0]?.retained);
  if (!Number.isSafeInteger(count) || count < 0) throw Error('Invalid durable research retention count');
  return count;
}

function reconcileDurableYield(result, durableRetained, reservedUsdMicros) {
  result.retainedCandidates = durableRetained;
  result.netNewRetained = durableRetained;
  result.scorecard.newlyRetained = durableRetained;
  result.scorecard.netNewQualified = durableRetained;
  result.scorecard.costPerNetNewQualifiedUsdMicros = durableRetained > 0
    ? Math.round(reservedUsdMicros / durableRetained) : null;
  return result;
}

// Returns null when this branch does not apply (the caller keeps its existing
// behavior), otherwise a complete research-only cycle result or governed halt.
async function runResearchOnlyCycleIfGranted({ pool, store, program, governed, cycleId, now = new Date(), logger = console,
  env = process.env, ramp = null, recordHold }) {
  if (!grants.schedulerEnabled(env) || String(governed?.tenantId) !== '10' || String(program?.tenant_id) !== '10') return null;
  const { loadRecoveryState } = require('./anchorEmailRecovery');
  const recovery = await loadRecoveryState(pool, { now });
  if (recovery.mode !== 'maintenance') return null;
  const open = await openGrant(pool);
  const control = require('./maxOutboundControlLoop');
  const halt = async (reason, diagnostic = null) => {
    // SPEC-SCOUT-P0-005: a revision hold names its grant and both revisions,
    // so a new grant or revision is a new durable hold, not a merged one.
    const detail = diagnostic ? `research_only:grant=${diagnostic.grantId.slice(0, 12)}`
      + `:pinned=${String(diagnostic.pinnedRevision || diagnostic.pinnedPolicyVersion).slice(0, diagnostic.pinnedRevision ? 12 : 32)}`
      + `:deployed=${String(diagnostic.deployedRevision || diagnostic.deployedPolicyVersion || 'unknown').slice(0, diagnostic.pinnedRevision ? 12 : 32)}` : 'research_only';
    await recordHold({ reason, detail });
    return { halted: reason, programId: program.id, recoveryMode: recovery.mode,
      researchOnly: { status: reason === 'research_only_awaiting_cycle_release' ? 'awaiting_cycle_release'
        : reason === 'research_only_cycles_exhausted' ? 'cycles_exhausted'
          : reason === 'research_only_revision_mismatch' ? 'revision_mismatch'
            : reason === 'research_only_authorization_policy_mismatch' ? 'authorization_policy_mismatch' : 'blocked', reason,
      ...(diagnostic ? { diagnostic } : {}) },
      prepareRequested: false, preparedAdded: 0, sent: 0 };
  };
  if (open === 'schema_missing') return halt('research_only_schema_unavailable');
  if (!open) return null;
  const source = await control._test.loadSource(pool, program, '10');
  // An exhausted approved research plan buys nothing; never spend a cycle observing it.
  const backoff = await control.loadScoutDiscoveryBackoff(pool, '10', open.search_fingerprint, now);
  if (backoff?.reason === 'approved_search_plan_exhausted') return halt('scout_approved_search_plan_exhausted');
  const intelligence = env.SCOUT_RESEARCH_LOOP === 'true' && env.SCOUT_GOVERNED_INTELLIGENCE_BRIDGE === 'true'
    && require('./maxReliability/researchObjectiveBinding').isObjectiveCycleId(cycleId)
    ? require('./maxReliability/scoutResearchCycle') : null;
  let claim;
  try { claim = await grants.claimResearchCycle(pool, { program, source, cycleId, env }); }
  catch (error) {
    // Replay can recover a terminal task disposition if publication of the
    // enclosing cycle failed. The claimed cycle is never executed again.
    if (intelligence && error.code === 'research_only_cycle_already_claimed') {
      const disposition = await intelligence.readClaimedScoutIntelligenceReport(pool, {
        tenantId: '10', cycleId, grantId: open.grant_id,
      });
      if (disposition) return { ...(await halt(error.code)), intelligenceDisposition: disposition };
    }
    return halt(error.code === '23505' ? 'research_only_cycle_already_claimed'
      : /^research_only_[a-z_]+$/.test(error.code || '') ? error.code : 'research_only_claim_failed',
    ['research_only_revision_mismatch', 'research_only_authorization_policy_mismatch'].includes(error.code) ? error.diagnostic || null : null);
  }
  if (!claim) return null;

  if (intelligence) {
    const disposition = await grants.runInResearchScope(claim, () => intelligence.reportClaimedScoutIntelligenceBlock(pool), pool);
    const completed = disposition.replenishment.state === 'completed'
      && ['replenished', 'zero_yield'].includes(disposition.replenishment.status);
    await grants.finishResearchCycle(pool, claim, { completed, result: disposition });
    const result = completed ? {} : await halt(disposition.replenishment.stoppedBy || 'research_only_intelligence_incomplete');
    return { ...result, intelligenceDisposition: disposition };
  }

  let scout = null, failure = null;
  try {
    // Discovery sees only the research mission (program view with the research
    // mission as its source). Candidates go to the retained-candidate ledger.
    scout = await grants.runInResearchScope(claim, () => (ramp || control.defaultScoutRamp)({
      pool, store, program: claim.researchProgram, source: claim.researchSource, plan: RESEARCH_PLAN, logger, governedContext: governed,
      searchFingerprint: claim.manifest.fingerprint, now, cycleId, researchOnly: true, skipVerificationRetry: true,
      researchCandidateSink: Object.freeze({ grantId: claim.grantId, cycleNumber: claim.cycleNumber, researchMissionId: claim.researchMissionId }),
    }), pool);
  } catch (error) { failure = error; }
  const spend = await spendForCycle(pool, claim);
  let durableRetained = 0;
  try {
    durableRetained = await readDurableRetainedCount(pool, claim);
  } catch (error) {
    failure ||= Object.assign(error, { reason: 'research_retention_reconciliation_failed' });
  }
  const result = {
    status: failure ? 'stopped' : 'completed', reason: failure ? (failure.reason || failure.code || 'research_cycle_failed') : null,
    discoveryAttempted: Boolean(scout?.discoveryAttempted), discovery: scout?.discovery?.kind || null,
    discoveryReason: scout?.discovery?.reason || null, researchMissionId: claim.researchMissionId,
    // Accepted = passed admission; retained = a new research ledger row. They
    // differ when an accepted business is already retained or already queued.
    acceptedCandidates: Number(scout?.admission?.fit || 0), evaluatedCandidates: Number(scout?.admission?.evaluated || 0),
    retainedCandidates: durableRetained, queuedForEnrichment: 0,
    // SPEC-SCOUT-P0-007: known identities (CRM, queue, research ledger) are
    // reported, never retained or counted as net-new. Retention is research
    // evidence only: it is never outreach-ready clean inventory.
    previouslyKnownCandidates: Number(scout?.admission?.previouslyKnown || 0),
    identityCollisions: Number(scout?.admission?.identityCollisions || 0),
    netNewRetained: durableRetained, netNewCleanInventory: 0, outreachReady: false,
    backlogTicketsProcessed: Number(scout?.researchTicketYield?.backlogTicketsProcessed || 0),
    selectedPageTicketsStaged: Number(scout?.researchTicketYield?.selectedPageTicketsStaged || 0),
    selectedPageTicketsProcessed: Number(scout?.researchTicketYield?.selectedPageTicketsProcessed || 0),
    selectedPageTicketsPending: Number(scout?.researchTicketYield?.selectedPageTicketsPending || 0),
    totalTicketClaims: Number(scout?.researchTicketYield?.totalTicketClaims || 0),
    discoveredMemberships: Number(scout?.researchTicketYield?.discoveredMemberships || 0),
    preClaimExclusions: scout?.researchTicketYield?.preClaimExclusions || {},
    candidateLedger: scout?.candidateWork ? { total: scout.candidateWork.total, byState: scout.candidateWork.byState,
      byReason: scout.candidateWork.byReason } : null,
    searchGeneration: Number(scout?.searchGeneration || 0), searchGenerationExhausted: scout?.searchGenerationExhausted === true,
    googleReservedUsdMicros: spend.reservedUsdMicros, googleAttempts: spend.attempts,
    providerReceipt: require('./outboundControlDiagnostics').providerReceiptDiagnostic('10', cycleId, scout?.discovery, { researchOnly: true }),
    ...(scout?.queryProgression?.researchCoverage ? { researchCoverage: scout.queryProgression.researchCoverage } : {}),
    enrichment: false, verification: false, preparation: false, outbound: false,
  };
  result.scorecard = control.replenishmentScorecard(scout, 0, { researchOnly: true, paidResearchUsdMicros: spend.reservedUsdMicros });
  reconcileDurableYield(result, durableRetained, spend.reservedUsdMicros);
  await grants.finishResearchCycle(pool, claim, { completed: !failure, result });
  const researchOnly = { grantId: claim.grantId, cycleNumber: claim.cycleNumber, cyclesRemaining: claim.maxCycles - claim.cycleNumber,
    releasedCycles: claim.releasedCycles, releasedCyclesRemaining: Math.max(0, claim.releasedCycles - claim.cycleNumber),
    ...result };
  if (scout) {
    // Same event the discovery backoff and search-generation rotation read, so
    // later cycles advance instead of replaying a handled generation.
    await store.event('max_outbound_control', [program.id, cycleId], {
      programId: program.id, cycleId, researchOnly: true, researchOnlyGrantId: claim.grantId, researchOnlyCycle: claim.cycleNumber,
      sendingEnabled: false, preparationEnabled: false, prepareRequested: false, preparedAdded: 0,
      scoutInvoked: true, scoutSearchFingerprint: claim.manifest.fingerprint,
      scoutSearchGeneration: result.searchGeneration, scoutSearchGenerationExhausted: result.searchGenerationExhausted,
      scoutDiscoveryAttempted: result.discoveryAttempted, scoutQueued: 0, researchRetained: result.retainedCandidates,
      scoutPreviouslyKnown: result.previouslyKnownCandidates, scoutNetNewQualified: result.netNewRetained,
      researchMissionId: claim.researchMissionId,
      netCleanInventoryDelta: 0, newCleanInventoryAdded: 0, newPromotions: 0, recoveredExisting: 0,
      googleReservedUsdMicros: spend.reservedUsdMicros, discoveryBlockedReason: result.discoveryReason,
    });
  }
  logger.log?.('[max-outbound-control] research-only cycle', JSON.stringify({ tenant: '10', cycleId, ...researchOnly,
    googleAttempts: undefined }));
  if (failure) {
    await recordHold({ reason: result.reason, detail: `research_only_cycle:${claim.cycleNumber}` });
    return { halted: 'research_only_cycle_stopped', programId: program.id, researchOnly, prepareRequested: false, preparedAdded: 0, sent: 0 };
  }
  return { cycleId, programId: program.id, mode: program.mode, recoveryMode: recovery.mode, researchOnly, scout,
    replenishment: { status: 'research_only', reason: null, newQueueAdmissions: 0, retainedCandidates: result.retainedCandidates,
      researchYield: result.netNewRetained > 0 ? 'retained_research_candidates'
        : result.selectedPageTicketsPending > 0 ? 'awaiting_qualification' : 'zero_yield',
      newQualifiedInventory: 0, scorecard: result.scorecard },
    prepareRequested: false, preparedAdded: 0, sent: 0 };
}

module.exports = { RESEARCH_PLAN, runResearchOnlyCycleIfGranted, hasResearchOnlyOpportunity,
  _test: { readDurableRetainedCount, reconcileDurableYield } };
