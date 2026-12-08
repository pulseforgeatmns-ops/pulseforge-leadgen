'use strict';

/**
 * ANCHOR-ACQ-TARGET-002 / SPEC-SCOUT-P0-YIELD-001 — accountable per-cycle research funnel.
 *
 * Counts every stage between a SerpAPI response and a durable qualification
 * outcome, including rejected investigations, so a cycle with zero qualified
 * buyers still explains where each organic result went. Observational only:
 * nothing here gates, authorizes or alters research.
 *
 *   search response → organic results → preliminary screen → source retrieval
 *   → evidence extraction → candidate → durable qualification
 */

const MAX_DISPOSITIONS = 200;

function bump(map, key, by = 1) {
  const k = String(key || 'unspecified');
  map[k] = (map[k] || 0) + by;
}

function mergeCounts(into, from = {}) {
  for (const [key, n] of Object.entries(from || {})) bump(into, key, Number(n) || 0);
}

function emptyFunnel() {
  return {
    searchWorkloads: 0,
    searchCalls: 0,
    searchResponses: 0,
    searchFailures: {},
    organicResults: 0,
    preliminaryScreening: { screened: 0, passed: 0, rejected: 0, rejectedByReason: {} },
    sourceRetrieval: { attempted: 0, retrieved: 0, failed: 0, httpResponses: 0, failedByReason: {} },
    evidenceExtraction: { attempted: 0, extracted: 0, failed: 0, failedByReason: {} },
    candidatesProduced: 0,
    crossCategoryRecovery: { candidates: 0, byRoute: {}, byCategoryPair: {} },
    inCycleDuplicates: { count: 0, byReason: {} },
    qualification: {
      evaluated: 0, qualified: 0, deferred: 0, rejected: 0, duplicates: 0,
      rejectedByReason: {}, duplicatesByReason: {},
    },
    dispositions: [],
    dispositionsTruncated: 0,
  };
}

/** Stage disposition for one organic result. Exactly one per result. */
function dispositionForOutcome(hit = {}, outcome = {}, workload = {}) {
  const base = {
    url: hit.link || null,
    triggerCategory: workload.triggerCategory || null,
    city: workload.city || null,
  };
  if (!outcome.rejected) {
    const cross = outcome.candidate?.crossCategoryRecovery;
    return { ...base, stage: 'candidate', disposition: 'candidate_produced', reason: null,
      ...(cross ? { evaluatedCategory: cross.evaluatedCategory, crossCategoryRoute: cross.route } : {}) };
  }
  return {
    ...base,
    stage: outcome.stage || 'unknown',
    disposition: outcome.stage === 'preliminary_screening' ? 'rejected_preliminary'
      : outcome.stage === 'source_retrieval' ? 'retrieval_failed'
        : outcome.stage === 'evidence_extraction' ? 'extraction_failed' : 'rejected',
    reason: outcome.detail ? `${outcome.reason}:${outcome.detail}` : outcome.reason,
  };
}

function createResearchFunnel() {
  const funnel = emptyFunnel();
  const producedOrganizations = new Set();
  const duplicateUrls = new Set();

  function addDisposition(row) {
    if (funnel.dispositions.length < MAX_DISPOSITIONS) funnel.dispositions.push(row);
    else funnel.dispositionsTruncated += 1;
  }

  return {
    /**
     * One Serp workload. `response` is the provider result ({organicResults, error,
     * requestCount}); `outcomes` pairs each organic result with its investigation outcome.
     */
    recordSearchWorkload({ workload = {}, response = null, outcomes = [] } = {}) {
      funnel.searchWorkloads += 1;
      funnel.searchCalls += Number(response?.requestCount ?? (response ? 1 : 0));
      if (response?.error) bump(funnel.searchFailures, response.error.code || 'serp_error');
      else if (response) funnel.searchResponses += 1;
      funnel.organicResults += (response?.organicResults || []).length;
      for (const { hit, outcome } of outcomes) {
        funnel.preliminaryScreening.screened += 1;
        const stage = outcome.rejected ? outcome.stage : 'candidate';
        if (stage === 'preliminary_screening') {
          funnel.preliminaryScreening.rejected += 1;
          bump(funnel.preliminaryScreening.rejectedByReason, outcome.reason);
        } else {
          funnel.preliminaryScreening.passed += 1;
          funnel.sourceRetrieval.attempted += 1;
          // An HTTP response was received (vs. no response / transport failure).
          if (outcome.sourceInvestigation?.httpStatus != null) funnel.sourceRetrieval.httpResponses += 1;
          if (stage === 'source_retrieval') {
            funnel.sourceRetrieval.failed += 1;
            bump(funnel.sourceRetrieval.failedByReason, outcome.detail ? `${outcome.reason}:${outcome.detail}` : outcome.reason);
          } else {
            funnel.sourceRetrieval.retrieved += 1;
            funnel.evidenceExtraction.attempted += 1;
            if (stage === 'evidence_extraction') {
              funnel.evidenceExtraction.failed += 1;
              bump(funnel.evidenceExtraction.failedByReason, outcome.detail || outcome.reason);
            } else {
              funnel.evidenceExtraction.extracted += 1;
              funnel.candidatesProduced += 1;
              const cross = outcome.candidate?.crossCategoryRecovery;
              if (cross) {
                funnel.crossCategoryRecovery.candidates += 1;
                bump(funnel.crossCategoryRecovery.byRoute, cross.route);
                bump(funnel.crossCategoryRecovery.byCategoryPair, `${cross.queriedCategory}->${cross.evaluatedCategory}`);
              }
              // One buyer is qualified once per cycle; a second article about the
              // same organization is an accountable duplicate, not a lost result.
              const key = outcome.candidate?.organizationKey;
              if (key && producedOrganizations.has(key)) {
                funnel.inCycleDuplicates.count += 1;
                bump(funnel.inCycleDuplicates.byReason, 'duplicate_organization_in_cycle');
                duplicateUrls.add(hit.link);
              } else if (key) producedOrganizations.add(key);
            }
          }
        }
        const row = dispositionForOutcome(hit, outcome, workload);
        if (duplicateUrls.has(hit.link)) {
          Object.assign(row, { stage: 'cycle_dedupe', disposition: 'duplicate', reason: 'duplicate_organization_in_cycle' });
        }
        addDisposition(row);
      }
    },

    /** Durable qualification/allocation outcome for the cycle's candidates. */
    recordQualification(summary = {}) {
      const q = funnel.qualification;
      q.evaluated += Number(summary.evaluated || 0);
      q.qualified += Number(summary.qualified || 0);
      q.deferred += Number(summary.deferred || 0);
      q.rejected += Number(summary.rejected || 0);
      q.duplicates += Number(summary.duplicates || 0);
      mergeCounts(q.rejectedByReason, summary.rejectedByReason);
      mergeCounts(q.duplicatesByReason, summary.duplicatesByReason);
      for (const row of summary.dispositions || []) addDisposition(row);
    },

    snapshot() {
      return JSON.parse(JSON.stringify(funnel));
    },
  };
}

/** Merge several snapshots (e.g. one per workload coverage report). */
function mergeFunnelSnapshots(snapshots = []) {
  const merged = emptyFunnel();
  for (const snap of snapshots) {
    if (!snap) continue;
    for (const key of ['searchWorkloads', 'searchCalls', 'searchResponses', 'organicResults', 'candidatesProduced']) {
      merged[key] += Number(snap[key] || 0);
    }
    mergeCounts(merged.searchFailures, snap.searchFailures);
    merged.crossCategoryRecovery.candidates += Number(snap.crossCategoryRecovery?.candidates || 0);
    mergeCounts(merged.crossCategoryRecovery.byRoute, snap.crossCategoryRecovery?.byRoute);
    mergeCounts(merged.crossCategoryRecovery.byCategoryPair, snap.crossCategoryRecovery?.byCategoryPair);
    merged.inCycleDuplicates.count += Number(snap.inCycleDuplicates?.count || 0);
    mergeCounts(merged.inCycleDuplicates.byReason, snap.inCycleDuplicates?.byReason);
    for (const part of ['preliminaryScreening', 'sourceRetrieval', 'evidenceExtraction']) {
      for (const [k, v] of Object.entries(snap[part] || {})) {
        if (typeof v === 'number') merged[part][k] += v;
        else mergeCounts(merged[part][k], v);
      }
    }
    for (const [k, v] of Object.entries(snap.qualification || {})) {
      if (typeof v === 'number') merged.qualification[k] += v;
      else mergeCounts(merged.qualification[k], v);
    }
    for (const row of snap.dispositions || []) {
      if (merged.dispositions.length < MAX_DISPOSITIONS) merged.dispositions.push(row);
      else merged.dispositionsTruncated += 1;
    }
    merged.dispositionsTruncated += Number(snap.dispositionsTruncated || 0);
  }
  return merged;
}

/**
 * Accountability check: every organic result has exactly one pre-qualification
 * disposition, and every produced candidate has exactly one qualification outcome.
 */
function funnelAccounting(snapshot) {
  if (!snapshot) return { accountable: null };
  const pre = snapshot.preliminaryScreening;
  const screenedAccounted = pre.screened === snapshot.organicResults
    && pre.rejected + pre.passed === pre.screened
    && snapshot.sourceRetrieval.attempted === pre.passed
    && snapshot.sourceRetrieval.retrieved + snapshot.sourceRetrieval.failed === snapshot.sourceRetrieval.attempted
    && snapshot.evidenceExtraction.extracted + snapshot.evidenceExtraction.failed === snapshot.evidenceExtraction.attempted
    && snapshot.candidatesProduced === snapshot.evidenceExtraction.extracted;
  const q = snapshot.qualification;
  const qualificationAccounted = q.qualified + q.deferred + q.rejected + q.duplicates === q.evaluated;
  const awaiting = snapshot.candidatesProduced - q.evaluated - snapshot.inCycleDuplicates.count;
  return {
    accountable: screenedAccounted && qualificationAccounted && awaiting === 0,
    organicResultsUnaccounted: snapshot.organicResults - pre.screened,
    candidatesAwaitingQualification: awaiting,
  };
}

module.exports = {
  MAX_DISPOSITIONS,
  createResearchFunnel,
  mergeFunnelSnapshots,
  funnelAccounting,
  dispositionForOutcome,
};
