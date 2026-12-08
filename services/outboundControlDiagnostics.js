'use strict';

// Logging-only projections. Never feed these values back into control decisions.
function count(value) {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : null;
}
function correlation(tenantId, cycleId) {
  const tenant = typeof tenantId === 'number' ? String(tenantId) : tenantId;
  return {
    tenantId: typeof tenant === 'string' && /^[1-9][0-9]{0,9}$/.test(tenant) ? tenant : null,
    cycleId: typeof cycleId === 'string' && (/^moc_[1-9][0-9]{0,9}_[a-f0-9]{16}$/.test(cycleId)
      || /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(cycleId)) ? cycleId : null,
  };
}
function choice(value, allowed) { return allowed.includes(value) ? value : 'unknown'; }
function boundedErrorCode(code, allowed) {
  if (typeof code !== 'string' || !code) return 'unknown';
  if (allowed.includes(code)) return code;
  if (code.startsWith('google_places_') && code.length <= 128) return code;
  return 'unknown';
}
const PAGE_CONTINUITY_STAGES = ['text_search', 'place_details_partial', 'place_enrichment',
  'continuation_token', 'provider_denial', 'checkpoint_stage'];
const PAGE_BLOCK_REASONS = ['continuation_token_invalid', 'page_provider_denied', 'page_provider_failure',
  'page_enrichment_failed', 'page_checkpoint_failed'];
function evidenceProgressionDiagnostic(value) {
  const status = value == null ? 'not_observed' : value.status
    || (value.advanced === true ? 'advanced' : value.selected === 0 ? 'no_candidates' : 'failed');
  return { status: choice(status, ['not_observed', 'advanced', 'no_candidates', 'stale', 'busy', 'failed']),
    selected: count(value?.selected), investigated: count(value?.investigated),
    advanced: value?.advanced === true && status === 'advanced', sequence: count(value?.sequence) };
}
// New observational receipts deliberately bypass legacy evidence/control fields.
// Explicit null means unavailable; only older payloads fall back to execution.
function discoveryProviderReceipts(payload = {}) {
  if (!payload || typeof payload !== 'object') return undefined;
  return Object.hasOwn(payload, 'providerReceipts') ? payload.providerReceipts : payload.providerExecution;
}
function discoveryDiagnostic(discovery, { researchOnly = false } = {}) {
  const result = discovery?.result || discovery || {};
  const payload = result.payload || {};
  const receipts = discoveryProviderReceipts(payload);
  if (researchOnly) return researchDiscoveryDiagnostic(discovery,
    require('./scoutResearchProviderSummary').summarizeResearchProviderIssues(result, receipts));
  const reports = Array.isArray(receipts) ? receipts.slice(0, 20) : [];
  const reportErrors = row => [
    ...(Array.isArray(row?.errors) ? row.errors.slice(0, 100) : []),
    ...(Array.isArray(row?.execution?.errors) ? row.execution.errors.slice(0, 100) : []),
  ];
  // Exact code matching only. Error messages, URLs and arbitrary provider fields never leave here.
  const observedErrors = [...(Array.isArray(result.errors) ? result.errors.slice(0, 100) : []),
    ...reports.flatMap(reportErrors)];
  const errors = observedErrors.slice(0, 100);
  const codes = [payload.blockerCode, ...errors.flatMap(row => [row?.code, row?.googleStatus])];
  let blocker = 'unknown';
  if (discovery?.kind === 'backoff') blocker = 'backoff';
  else if (codes.some(code => ['REQUEST_DENIED', 'google_places_status_REQUEST_DENIED'].includes(code))) blocker = 'provider_denied';
  else if (codes.some(code => ['OVER_QUERY_LIMIT', 'RESOURCE_EXHAUSTED', 'google_places_status_OVER_QUERY_LIMIT'].includes(code))) blocker = 'provider_quota';
  else if (codes.some(code => ['provider_unavailable', 'external_discovery_capability_unavailable', 'adapter_unavailable'].includes(code))) blocker = 'provider_unavailable';
  else if (codes.some(code => ['provider_error', 'provider_failed', 'discovery_provider_failed'].includes(code))) blocker = 'provider_failed';
  else if (codes.includes('insufficient_coverage')) blocker = 'insufficient_coverage';
  else if (codes.includes('invalid_target')) blocker = 'invalid_target';
  else if (reports.some(report => report?.status === 'failed')) blocker = 'provider_failed';
  const outcome = choice(result.status || payload.outcome, ['completed', 'partial', 'blocked', 'failed', 'success']);
  return {
    kind: choice(discovery?.kind, ['backoff', 'investigated', 'reused', 'skipped']),
    outcome,
    blocker,
  };
}
function researchDiscoveryDiagnostic(discovery, analysis) {
  const result = discovery?.result || discovery || {};
  return { kind: choice(discovery?.kind, ['backoff', 'investigated', 'reused', 'skipped']),
    outcome: choice(result.status || result.payload?.outcome, ['completed', 'partial', 'blocked', 'failed', 'success']),
    ...analysis.diagnostic,
    ...(discovery?.kind === 'backoff' ? { blocker: 'backoff' } : {}) };
}
// Defaults allocated before admission runs are not a measured zero.
function queueMatchesDiagnostic(value) {
  const available = value != null && typeof value === 'object' && !Array.isArray(value);
  return {
    available, scope: 'distinct_matched_queue_rows', partition: 'vertical_then_attempts_then_cooldown',
    ...Object.fromEntries(['duplicateCandidateMatches', 'unobservedCandidateMatches', 'distinctMatchedRows']
      .map(key => [key, available ? count(value[key]) : null])),
    firstFailureCounts: Object.fromEntries(require('./scoutQueueAccounting').BUCKETS
      .map(key => [key, available ? count(value.firstFailureCounts?.[key]) : null])),
  };
}
function admissionReceiptDiagnostic(tenantId, cycleId, admission, measured = false) {
  const keys = ['outside_geography', 'segment_mismatch', 'contradictory_business_type',
    'unclassifiable_vertical', 'suppressed', 'owned_elsewhere', 'valid_ownership_collision',
    'stale_ownership', 'same_company_different_contact', 'insufficient_business_fit',
    'restaurant_boh_only', 'service_area_not_confirmed', 'mission_segment_mismatch',
    'public_website_required', 'pulseforge_reviewed_offer_required', 'pulseforge_prior_manual_first_touch'];
  const available = measured === true && admission != null && typeof admission === 'object';
  const rejected = available && admission.rejected && typeof admission.rejected === 'object'
    && !Array.isArray(admission.rejected) ? admission.rejected : null;
  const values = rejected ? Object.values(rejected) : [];
  const total = rejected && values.every(v => count(v) !== null)
    ? count(values.reduce((sum, v) => sum + v, 0)) : null;
  return {
    ...correlation(tenantId, cycleId), measured: available,
    // Fit is qualification, not new stock. Existing matches remain distinct.
    netNewAdmitted: available ? count(admission.admittedToEnrichment) : null,
    existingQueueCandidateMatches: available ? count(admission.alreadyQueued) : null,
    queueMatches: queueMatchesDiagnostic(available ? admission.queueMatches : null),
    counts: Object.fromEntries(['discovered', 'evaluated', 'fit', 'admittedToEnrichment', 'retainedForResearch',
      'terminallyRejected', 'alreadyUsable', 'alreadyQueued', 'recoveryBackoff', 'recovered'].map(k => [k, available ? count(admission[k]) : null])),
    rejected: Object.fromEntries(keys.map(k => [k, count(rejected?.[k])])),
    recordedRejectedTotal: total,
    // Preserve the sum without exposing arbitrary reason text or inventing a cause.
    unrecognizedReasonCount: rejected && values.every(v => count(v) !== null)
      ? count(Object.entries(rejected).reduce((sum, [k, v]) => sum + (keys.includes(k) ? 0 : v), 0)) : null,
    websiteEvidence: require('./scoutWebsiteEvidenceTelemetry')
      .websiteEvidenceDiagnostic(available ? admission.websiteEvidence : null),
  };
}
// Durable, bounded observations only; never infer network spend from executed/status.
function providerReceiptDiagnostic(tenantId, cycleId, discovery, options = {}) {
  const result = discovery?.result || discovery || {};
  const reports = discoveryProviderReceipts(result.payload);
  const researchAnalysis = options.researchOnly
    ? require('./scoutResearchProviderSummary').summarizeResearchProviderIssues(result, reports) : null;
  const statuses = ['completed', 'partial', 'blocked', 'failed', 'skipped', 'success', 'empty'];
  const providers = ['google_places', 'google_maps', 'county_records', 'linkedin', 'facebook', 'website', 'news', 'prospeo', 'existing_pf', 'apollo'];
  const codes = ['OK', 'ZERO_RESULTS', 'REQUEST_DENIED', 'OVER_QUERY_LIMIT', 'RESOURCE_EXHAUSTED', 'INVALID_REQUEST', 'UNKNOWN_ERROR', 'UNKNOWN_STATUS', 'insufficient_coverage', 'provider_error', 'provider_failed', 'provider_unavailable', 'external_discovery_capability_unavailable', 'adapter_unavailable', 'discovery_provider_failed', 'invalid_target', 'enrichment_unavailable', 'facility_research_identity_only', 'facility_research_request_scope_mismatch', 'google_places_status_REQUEST_DENIED', 'google_places_status_OVER_QUERY_LIMIT', 'google_places_details_failed', 'google_places_fetch_failed', 'unexpected_page_size', 'page_checkpoint_stage_failed'];
  const boolean = v => typeof v === 'boolean' ? v : null;
  const time = v => typeof v === 'string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z$/.test(v) && Number.isFinite(Date.parse(v)) ? v : null;
  const array = (v, limit) => Array.isArray(v) ? v.slice(0, limit) : [];
  const errors = v => array(v, 20).map(e => ({ code: boundedErrorCode(e?.code, codes), status: choice(e?.googleStatus, codes),
    ...(e?.partialEnrichment === true ? { partialEnrichment: true } : {}),
    ...(['facility_research_identity_only', 'facility_research_request_scope_mismatch'].includes(e?.causeCode)
      ? { cause: e.causeCode } : {}) }));
  const providerErrors = report => {
    const normalized = errors([...array(report?.execution?.errors, 20), ...array(report?.errors, 20)]);
    return normalized.filter((error, i) => normalized.findIndex(other =>
      other.code === error.code && other.status === error.status && other.cause === error.cause) === i);
  };
  const primaryExecution = array(reports, 20)[0]?.execution || {};
  const pageContinuity = primaryExecution.pageContinuity && typeof primaryExecution.pageContinuity === 'object'
    ? {
      failureStage: choice(primaryExecution.pageContinuity.failureStage, PAGE_CONTINUITY_STAGES),
      errorCode: boundedErrorCode(primaryExecution.pageContinuity.errorCode, codes),
      durableBlockedReason: choice(primaryExecution.pageContinuity.durableBlockedReason, PAGE_BLOCK_REASONS),
      searchSucceeded: typeof primaryExecution.pageContinuity.searchSucceeded === 'boolean'
        ? primaryExecution.pageContinuity.searchSucceeded : null,
      candidatesStaged: count(primaryExecution.pageContinuity.candidatesStaged),
      candidatesDiscardedDueToError: count(primaryExecution.pageContinuity.candidatesDiscardedDueToError),
      ...(primaryExecution.pageContinuity.partialEnrichment === true ? { partialEnrichment: true } : {}),
    } : null;
  return {
    ...correlation(tenantId, cycleId), schemaVersion: 1,
    discovery: researchAnalysis ? researchDiscoveryDiagnostic(discovery, researchAnalysis) : discoveryDiagnostic(discovery, options),
    ...(researchAnalysis ? { providerIssueSummary: researchAnalysis.summary } : {}),
    ...(pageContinuity ? { pageContinuity } : {}),
    reportsAvailable: Array.isArray(reports),
    reportsTruncated: Array.isArray(reports) && reports.length > 20,
    startedAt: time(result.startedAt), completedAt: time(result.completedAt),
    errors: errors(result.errors),
    providers: array(reports, 20).map(report => {
      const execution = report?.execution || {};
      return {
        provider: choice(report?.providerId, providers), status: choice(report?.status, statuses),
        executed: boolean(execution.executed), executedAt: time(report?.executedAt),
        rawResultCount: count(report?.results ?? report?.rawResultCount), mappedCandidateCount: count(report?.qualified ?? report?.mappedCandidateCount),
        queryCount: count(execution.totals?.queries), resultCount: count(execution.totals?.results),
        errors: providerErrors(report),
        queriesTruncated: Array.isArray(execution.queries) && execution.queries.length > 20,
        queries: array(execution.queries, 20).map(query => ({
          status: choice(query?.googleStatus, codes),
          httpStatus: Number.isInteger(query?.httpStatus) && query.httpStatus >= 100 && query.httpStatus <= 599 ? query.httpStatus : null,
          resultCount: count(query?.resultCount),
          // Older attempts omit cache metadata. Unknown stays unknown.
          cacheHit: boolean(query?.cacheHit),
          cacheStrategy: choice(query?.cacheStrategy, ['memory_ttl', 'memory_inflight']),
          cacheAgeMs: count(query?.cacheAgeMs), cacheExpiresInMs: count(query?.cacheExpiresInMs),
          origin: query?.cacheHit === true ? 'cache' : query?.cacheHit === false ? 'uncached' : 'unknown',
        })),
      };
    }),
  };
}
const DISCOVERY_SKIP_REASONS = [
  'none', 'scout_acquisition_not_requested', 'discovery_blocked_pre_ramp', 'scout_ramp_not_invoked',
  'existing_inventory_recovered', 'inventory_deficit_gate_closed', 'coverage_epoch_config_invalid',
  'scout_discovery_memory_required', 'discovery_backoff_active', 'discovery_blocked_in_ramp',
  'anchor_research_provider_paused', 'scout_funnel_unavailable', 'preparation_research_not_authorized',
  'anchor_recovery_separate_preparation_approval_required', 'anchor_scoped_resume_research_unavailable',
  'scout_work_budget_zero', 'unknown',
];
const SELECTED_WORK_KINDS = ['none', 'enrichment_only', 'discovery', 'candidate_tickets', 'existing_recovery', 'mixed'];

function queueEligibilityFields(snapshot) {
  const available = snapshot?.available === true && snapshot.byBucket;
  return {
    candidateQueueEligibleNow: available ? count(snapshot.byBucket.eligible_now) : null,
    candidateQueueCooldown: available ? count(snapshot.byBucket.retry_cooldown) : null,
    candidateQueueTerminal: available ? count(snapshot.byBucket.terminal_excluded) : null,
    candidateQueueUnknown: available ? count(snapshot.byBucket.unknown) : null,
    candidateQueueAttemptLimitHold: available ? count(snapshot.byBucket.attempt_limit_hold) : null,
    candidateQueueUnsupportedVertical: available ? count(snapshot.byBucket.unsupported_vertical) : null,
    candidateQueueTotal: available ? count(snapshot.total) : null,
    researchEligibleNow: available ? count(snapshot.byBucket.eligible_now) : null,
  };
}

function mapDiscoveryBlockedReason(reason) {
  if (typeof reason !== 'string' || !reason) return null;
  return DISCOVERY_SKIP_REASONS.includes(reason) ? reason : 'discovery_blocked_pre_ramp';
}

function resolveScoutAcquisitionDemand(plan = {}) {
  const outboundDeficit = Math.max(0, Number(plan.deficit || 0));
  const acquisitionBudget = plan.shouldRunScoutAcquisition
    ? Math.max(0, Number(plan.scoutWorkBudget || 0))
    : 0;
  return Math.max(outboundDeficit, acquisitionBudget);
}

function buildScoutReplenishmentDecisionDiagnostic({
  plan = null,
  scoutAcquisitionTarget = null,
  discoveryBlockedReason = null,
  scoutInvoked = false,
  promoted = 0,
  recoveredExistingCount = 0,
  discoveryPathEntered = false,
  discoveryAttempted = false,
  discovery = null,
  discoveryBackoff = null,
  providerBudgetEligible = null,
  queueSnapshot = null,
  candidateTicketSummary = null,
  candidateWork = null,
  preCycleCleanInventory = null,
  enrichmentConsidered = 0,
} = {}) {
  const inventoryTarget = count(plan?.targetInventory);
  const cleanInventoryObserved = count(preCycleCleanInventory ?? plan?.cleanInventory);
  const inventoryDeficit = count(plan?.deficit);
  const enrichmentWorkBudget = count(plan?.scoutWorkBudget);
  const shouldRunScoutAcquisition = plan?.shouldRunScoutAcquisition === true;
  const scoutDemand = Number.isFinite(Number(scoutAcquisitionTarget))
    ? Math.max(0, Number(scoutAcquisitionTarget))
    : resolveScoutAcquisitionDemand(plan);
  const deficitGateOpen = Number(promoted || 0) < scoutDemand && recoveredExistingCount <= 0;
  const discoveryCadenceEligible = discoveryBackoff == null || discoveryBackoff.diversify === true;
  const discoveryNeededPolicy = shouldRunScoutAcquisition
    && !discoveryBlockedReason
    && scoutDemand > 0
    && recoveredExistingCount <= 0;
  const discoveryRequested = discoveryNeededPolicy && deficitGateOpen;
  let discoverySkippedReason = 'none';
  if (!shouldRunScoutAcquisition) discoverySkippedReason = 'scout_acquisition_not_requested';
  else if (scoutDemand <= 0) discoverySkippedReason = 'scout_work_budget_zero';
  else if (discoveryBlockedReason) {
    discoverySkippedReason = mapDiscoveryBlockedReason(discoveryBlockedReason) || 'discovery_blocked_pre_ramp';
  } else if (!scoutInvoked) discoverySkippedReason = 'scout_ramp_not_invoked';
  else if (recoveredExistingCount > 0) discoverySkippedReason = 'existing_inventory_recovered';
  else if (!deficitGateOpen && Number(promoted || 0) >= scoutDemand) discoverySkippedReason = 'none';
  else if (!deficitGateOpen) discoverySkippedReason = 'inventory_deficit_gate_closed';
  else if (!discoveryPathEntered) discoverySkippedReason = 'unknown';
  else if (discovery?.kind === 'blocked') {
    const code = discovery.reason;
    discoverySkippedReason = DISCOVERY_SKIP_REASONS.includes(code) ? code : 'discovery_blocked_in_ramp';
  } else if (discovery?.kind === 'backoff' && discoveryBackoff && !discoveryBackoff.diversify) {
    discoverySkippedReason = 'discovery_backoff_active';
  } else if (!discoveryAttempted) discoverySkippedReason = 'unknown';

  let selectedWorkKind = 'none';
  const enrichmentRan = Number(enrichmentConsidered || 0) > 0;
  const ticketsDue = Number(candidateWork?.due || candidateTicketSummary?.due || 0) > 0;
  if (discoveryAttempted) selectedWorkKind = 'discovery';
  else if (recoveredExistingCount > 0 && !enrichmentRan && !ticketsDue) selectedWorkKind = 'existing_recovery';
  else if (ticketsDue && enrichmentRan) selectedWorkKind = 'mixed';
  else if (ticketsDue) selectedWorkKind = 'candidate_tickets';
  else if (enrichmentRan) selectedWorkKind = 'enrichment_only';

  const nextEligibleScoutWorkAt = (typeof discoveryBackoff?.retryAt === 'string' && discoveryBackoff.retryAt) || null;
  return {
    shouldRunScoutAcquisition,
    discoveryNeeded: discoveryNeededPolicy,
    discoveryRequested,
    discoverySkippedReason: choice(discoverySkippedReason, DISCOVERY_SKIP_REASONS),
    inventoryTarget,
    cleanInventoryObserved,
    inventoryDeficit,
    enrichmentWorkBudget,
    scoutAcquisitionTarget: count(scoutDemand),
    deficitGateOpen,
    discoveryPathEntered: discoveryPathEntered === true,
    discoveryCadenceEligible,
    providerBudgetEligible: typeof providerBudgetEligible === 'boolean' ? providerBudgetEligible : null,
    ...queueEligibilityFields(queueSnapshot),
    candidateTicketsDue: candidateTicketSummary?.available === true ? count(candidateTicketSummary.due) : null,
    nextEligibleScoutWorkAt: nextEligibleScoutWorkAt && Number.isFinite(Date.parse(nextEligibleScoutWorkAt))
      ? nextEligibleScoutWorkAt : null,
    selectedWorkKind: choice(selectedWorkKind, SELECTED_WORK_KINDS),
  };
}

function replenishmentDecisionDiagnostic(value) {
  if (!value || typeof value !== 'object') return null;
  return {
    shouldRunScoutAcquisition: value.shouldRunScoutAcquisition === true,
    discoveryNeeded: value.discoveryNeeded === true,
    discoveryRequested: value.discoveryRequested === true,
    discoverySkippedReason: choice(value.discoverySkippedReason, DISCOVERY_SKIP_REASONS),
    inventoryTarget: count(value.inventoryTarget),
    cleanInventoryObserved: count(value.cleanInventoryObserved),
    inventoryDeficit: count(value.inventoryDeficit),
    enrichmentWorkBudget: count(value.enrichmentWorkBudget),
    scoutAcquisitionTarget: count(value.scoutAcquisitionTarget),
    deficitGateOpen: value.deficitGateOpen === true,
    discoveryPathEntered: value.discoveryPathEntered === true,
    discoveryCadenceEligible: value.discoveryCadenceEligible === true,
    providerBudgetEligible: typeof value.providerBudgetEligible === 'boolean' ? value.providerBudgetEligible : null,
    candidateQueueEligibleNow: count(value.candidateQueueEligibleNow),
    candidateQueueCooldown: count(value.candidateQueueCooldown),
    candidateQueueTerminal: count(value.candidateQueueTerminal),
    candidateQueueUnknown: count(value.candidateQueueUnknown),
    candidateQueueAttemptLimitHold: count(value.candidateQueueAttemptLimitHold),
    researchEligibleNow: count(value.researchEligibleNow),
    nextEligibleScoutWorkAt: typeof value.nextEligibleScoutWorkAt === 'string' ? value.nextEligibleScoutWorkAt : null,
    selectedWorkKind: choice(value.selectedWorkKind, SELECTED_WORK_KINDS),
  };
}

function scoutRampDiagnostic({
  tenantId,
  cycleId,
  requested,
  promoted,
  recoveredExisting,
  discoveredQueued,
  admission,
  enrichment,
  discovery,
  researchOnly = false,
  plan = null,
  replenishmentDecision = null,
  preCycleCleanInventory = null,
}) {
  return {
    ...correlation(tenantId, cycleId), phase: 'scout_ramp',
    requested: count(requested), promoted: count(promoted), recoveredExisting: count(recoveredExisting),
    discoveredQueued: researchOnly ? 0 : count(discoveredQueued),
    inventoryDeficit: count(plan?.deficit ?? requested),
    enrichmentWorkBudget: count(plan?.scoutWorkBudget),
    shouldRunScoutAcquisition: plan?.shouldRunScoutAcquisition === true,
    inventoryTarget: count(plan?.targetInventory),
    ...(researchOnly ? { researchOnly: true, retainedForResearch: count(admission?.retainedForResearch) } : {}),
    admission: Object.fromEntries(['discovered', 'evaluated', 'fit', 'admittedToEnrichment', 'retainedForResearch'].map(key => [key, count(admission?.[key])])),
    enrichment: Object.fromEntries(['considered', 'emailResolved', 'emailVerified'].map(key => [key, count(enrichment?.[key])])),
    inventoryMeasured: false,
    preCycleCleanInventory: count(preCycleCleanInventory), postCycleCleanInventory: null, netCleanInventoryDelta: null,
    replenishmentDecision: replenishmentDecisionDiagnostic(replenishmentDecision),
    discovery: discoveryDiagnostic(discovery, { researchOnly }),
    ...(researchOnly ? { providerReceipt: providerReceiptDiagnostic(tenantId, cycleId, discovery, { researchOnly: true }) } : {}),
  };
}
// First-failure counts across the loaded inventory, not the newly promoted cohort.
// SQL-prefiltered rows (missing email, DNC, outreach review) are outside this scope.
function cleanInventoryExclusionDiagnostic(value) {
  const keys = ['business_fit', 'geography', 'contact_not_verified', 'dnc',
    'duplicate_company_or_email', 'missing_row', 'do_not_contact', 'outreach_review_required',
    'invalid_outreach_email', 'email_not_verified', 'email_status_not_verified',
    'contaminated_email_domain', 'inferred_pattern_provenance', 'unobserved_provenance',
    'contact_tenant_mismatch', 'synthetic_contact', 'missing_email_provenance',
    'contact_classification_not_sendable', 'contact_classification_address_missing',
    'contact_classification_email_changed', 'contact_classification_not_authorized',
    'missing_company_domain', 'shared_profile_company_domain', 'recipient_company_domain_mismatch',
    'prior_contact_or_human_owned', 'ao_owned_alias', 'ao_owned', 'already_attempted',
    'prior_canonical_execution', 'prior_reply_or_booked', 'reply_received', 'engaged',
    'quote_requested', 'incumbent_vendor', 'wrong_contact', 'closed', 'nurture', 'paused',
    'service_area_not_confirmed',
    'mission_segment_mismatch', 'public_website_required', 'pulseforge_reviewed_offer_required',
    'pulseforge_prior_manual_first_touch'];
  const available = value != null && typeof value === 'object' && !Array.isArray(value);
  const entries = available ? Object.entries(value) : [];
  const valid = available && entries.every(([, n]) => count(n) !== null);
  return {
    available, scope: 'loaded_inventory_first_failure',
    counts: Object.fromEntries(keys.map(key => [key, available
      ? (Object.hasOwn(value, key) ? count(value[key]) : 0) : null])),
    recordedExcludedTotal: valid ? count(entries.reduce((sum, [, n]) => sum + n, 0)) : null,
    unrecognizedReasonCount: valid
      ? count(entries.reduce((sum, [key, n]) => sum + (keys.includes(key) ? 0 : n), 0)) : null,
  };
}
function promotionCleanDiagnostic(value) {
  return {
    available: value != null && typeof value === 'object' && !Array.isArray(value),
    scope: 'enrichment_promoted_or_recovered',
    ...Object.fromEntries(['outcomes', 'identifiedProspects', 'unidentifiedOutcomes',
      'duplicateOutcomeReferences', 'clean', 'unmatched'].map(key => [key, count(value?.[key])])),
    exclusions: { ...cleanInventoryExclusionDiagnostic(value?.exclusionCounts),
      scope: 'enrichment_cohort_first_failure' },
  };
}
// Fixed internal gates only: raw exception messages must never reach runtime logs.
// Keep projection-only; these categories cannot authorize preparation or sending.
const PREPARATION_SKIP_REASONS = [
  'no_clean_inventory', 'preparation_backoff', 'discovery_evidence', 'verified_inventory_shortfall',
  'no_remaining_capacity', 'preparation_disabled', 'no_deficit', 'control_execute_disabled',
  'send_lock_overlap', 'preparation_not_executed', 'governor_halt', 'grant_inactive', 'shadow_refill_not_authorized',
  'daily_authorization_exhausted', 'total_authorization_exhausted', 'no_remaining_slots',
  'pending_covers_capacity', 'batch_limit_reached',
  'no_program', 'shadow_mode', 'program_disabled', 'policy_changed',
  'not_started', 'authorization_expired', 'source_scope_changed',
  'tenant_inactive_or_legacy_autosend_enabled', 'sender_changed',
  'anchor_reply_mailbox_not_ready', 'ao_owner_unavailable', 'suppression_triggers_missing',
  'sender_not_ready', 'tenant_mailbox_not_ready', 'capacity_mailbox_changed',
  'emmett_capacity_unavailable', 'emmett_capacity_exhausted', 'emmett_governor_halted',
  'uncertain_send_requires_reconciliation', 'cap_reached', 'environment_kill_switch',
  'daily_envelope_already_used', 'daily_mission_not_ready',
  'preparation_budget_exhausted', 'preparation_envelope_invalid',
  'inventory_evaluation_failed', 'envelope_not_refillable', 'no_eligible_prepared_candidates',
  'preparation_research_not_authorized', 'replenishment_reservation_changed',
  'replenishment_requires_operator_review', 'max_prioritization_missing',
  'preparation_requires_operator_judgment', 'preparation_step_budget',
  'mission_not_executable', 'daily_mission_scope_changed', 'missing_prepared_artifacts',
  'message_binding_contamination', 'prepared_governor_halted', 'capacity_sender_changed',
  'capacity_copy_binding_mismatch', 'approved_copy_binding_mismatch', 'replenishment_grant_changed',
];
function controlCycleDiagnostic(tenantId, event) {
  return {
    ...correlation(tenantId, event.cycleId), phase: 'control_cycle', eventWriteCompleted: true,
    state: choice(event.state, ['healthy', 'critical', 'delivery_halted', 'replenish']),
    scoutPromotionCleanCohort: promotionCleanDiagnostic(event.scoutPromotionCleanCohort),
    scoutEvidenceProgression: evidenceProgressionDiagnostic(event.scoutEvidenceProgression),
    scoutWebsiteEvidence: require('./scoutWebsiteEvidenceTelemetry')
      .websiteEvidenceDiagnostic(event.scoutWebsiteEvidence),
    scoutCandidateWork: require('./scoutCandidateTicketDispatch').candidateTicketDiagnostic(event.scoutCandidateWork),
    scoutQueryProgression: require('./scoutCandidateTicketDispatch').queryProgressionDiagnostic(event.scoutQueryProgression),
    cleanInventoryExclusions: cleanInventoryExclusionDiagnostic(event.cleanInventoryExclusions),
    cleanInventoryBefore: count(event.cleanInventoryBefore), cleanInventoryAfter: count(event.cleanInventoryAfter),
    pendingPrepared: event.pendingPreparedMeasured === true ? count(event.pendingPrepared) : null, preparedAdded: count(event.preparedAdded),
    prepareRequested: count(event.prepareRequested), sentToday: event.sentTodayMeasured === true ? count(event.sentToday) : null,
    dispatchCapacityNow: count(event.dispatchCapacityNow),
    prepareSkippedReason: choice(event.prepareSkippedReason, PREPARATION_SKIP_REASONS),
    scoutReplenishmentDecision: replenishmentDecisionDiagnostic(event.scoutReplenishmentDecision),
  };
}
function emitDiagnostic(logger, label, value) {
  try { logger.log?.(label, JSON.stringify(value)); } catch (_) { /* Diagnostics must not change execution. */ }
}
module.exports = {
  admissionReceiptDiagnostic,
  providerReceiptDiagnostic,
  scoutRampDiagnostic,
  controlCycleDiagnostic,
  discoveryDiagnostic,
  evidenceProgressionDiagnostic,
  buildScoutReplenishmentDecisionDiagnostic,
  replenishmentDecisionDiagnostic,
  emitDiagnostic,
};
