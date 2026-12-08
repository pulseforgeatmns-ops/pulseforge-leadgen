'use strict';

const { buildProcurementTemplates, MAX_QUERIES_PER_CYCLE, SEARCH_TIMEOUT_MS } = require('../config/anchorGovernmentProcurementSources');
const { SERVICE_CITIES } = require('../config/anchorTriggerEventTargeting');
const { procurementRecord, toCandidate } = require('./anchorGovernmentProcurementDiscovery');
const { asText } = require('../packages/max/scoutAcquisition/Types');

function parseSolicitationFromResult(item = {}) {
  const link = asText(item.link);
  const title = asText(item.title);
  const snippet = asText(item.snippet);
  const text = `${title} ${snippet}`.toLowerCase();
  if (!/\b(janitorial|custodial|cleaning|custodial services)\b/i.test(text)) return null;
  const city = SERVICE_CITIES.find(c => text.includes(c.toLowerCase())) || null;
  const placeOfPerformance = city ? `${city}, NH` : null;
  const closedHit = text.match(/\b(expired|awarded|cancelled|closed)\b/i);
  if (closedHit && /\b(open for bid|currently open|status:\s*open|open solicitation)\b/i.test(text)) {
    return {
      status: 'conflicting',
      placeOfPerformance,
      title,
      officialUrl: link,
    };
  }
  if (closedHit) {
    return {
      status: text.match(/\bawarded\b/) ? 'awarded' : text.match(/\bcancelled\b/) ? 'cancelled' : 'expired',
      placeOfPerformance,
      title,
      officialUrl: link,
    };
  }
  const idMatch = text.match(/\b(rfp|bid|solicitation|tender)[#:\s-]*([a-z0-9-]{4,})\b/i);
  return {
    solicitationId: idMatch ? idMatch[2].toUpperCase() : hashLink(link),
    issuingOrganization: title.split(' - ')[0].slice(0, 120),
    title,
    placeOfPerformance,
    publicationDate: null,
    submissionDeadline: null,
    status: 'unknown',
    statusAuthority: 'search_snippet',
    officialUrl: link,
    eligibilityRequirements: null,
    insuranceBondingRequirements: null,
    observedFacts: [title, snippet].filter(Boolean),
    sourceQuery: item.sourceQuery || null,
    sourceLabel: item.sourceLabel || null,
  };
}

function hashLink(link) {
  const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
  return `link-${hash([link]).slice(0, 16)}`;
}

function inServiceTerritory(place) {
  const text = asText(place);
  if (!text) return false;
  const lower = text.toLowerCase();
  if (/\bnew hampshire\b|\bnh\b/.test(lower)) return true;
  return SERVICE_CITIES.some(c => lower.includes(c.toLowerCase()));
}

function funnelOutcome(stage, reason, detail, extra = {}) {
  return { rejected: true, stage, reason, ...(detail ? { detail } : {}), ...extra };
}

/**
 * Live procurement discovery. A search result only ever yields a candidate when
 * its official page is verified (authoritative host, explicit labelled fields,
 * open, future deadline, cleaning scope, in-territory); everything else is an
 * accountable funnel rejection. The final qualification gate is unchanged.
 */
async function discoverLiveProcurement(searchDefinition = {}, opts = {}) {
  const searchFn = opts.searchFn || require('../lib/serpapi').searchSerpApi;
  const { verifyProcurementPage, authorityFor } = require('./anchorProcurementPageVerifier');
  const budget = require('./anchorTriggerEventResearchBudget');
  const funnel = budget.getResearchBudgetScope()?.funnel || null;
  const tenantId = searchDefinition.tenantId || '10';
  const workload = searchDefinition._coverageWorkload || {};
  const allowlist = opts.allowlist || require('../config/anchorProcurementAuthority').getAuthorityAllowlist();
  const coverage = { queries: [], failures: [], deduped: 0, verification: { verified: 0, rejectedByReason: {} } };
  // No approved verified authority → no query: a search that could never yield a verifiable
  // result must not spend the shared Serp budget.
  if (!allowlist.length) {
    coverage.skipped = 'authority_allowlist_not_approved';
    return { candidates: [], coverage };
  }
  const templates = opts.templates || buildProcurementTemplates(allowlist);
  const maxQueries = Math.min(opts.maxQueries || MAX_QUERIES_PER_CYCLE, templates.length);
  const selected = templates.slice(0, maxQueries);
  const byId = new Map();
  const seenUrls = new Set();
  const documentCache = { results: new Map(), count: 0 }; // one bounded retrieval budget per discovery call
  const note = (reason) => { coverage.verification.rejectedByReason[reason] = (coverage.verification.rejectedByReason[reason] || 0) + 1; };
  for (const template of selected) {
    let response;
    try {
      response = await searchFn({
        query: template.query,
        num: 10,
        timeoutMs: opts.timeoutMs || SEARCH_TIMEOUT_MS,
        tenantId,
      });
    } catch (err) {
      const code = err.detail ? `${err.code}:${err.detail}` : (err.code || 'search_failed');
      coverage.failures.push({ sourceId: template.id, code, message: err.message });
      funnel?.recordSearchWorkload({ workload, response: { organicResults: [], requestCount: 0, error: { code } } });
      if (budget.isBudgetExhaustionError(err)) break;
      continue;
    }
    if (response?.error) {
      coverage.failures.push({ sourceId: template.id, ...response.error });
      funnel?.recordSearchWorkload({ workload, response: { ...response, organicResults: response.organicResults || [] } });
      continue;
    }
    coverage.queries.push({ sourceId: template.id, label: template.label, resultCount: response.organicResults?.length || 0 });
    const outcomes = [];
    for (const item of response.organicResults || []) {
      const hit = { ...item, sourceQuery: template.query, sourceLabel: template.label };
      const parsed = parseSolicitationFromResult(hit);
      const done = (outcome) => { outcomes.push({ hit, outcome }); if (outcome.rejected) note(outcome.reason); };
      if (!parsed) { done(funnelOutcome('preliminary_screening', 'snippet_not_cleaning_scope')); continue; }
      if (['expired', 'awarded', 'cancelled', 'closed', 'conflicting'].includes(parsed.status)) {
        done(funnelOutcome('preliminary_screening', `snippet_${parsed.status}`)); continue;
      }
      if (seenUrls.has(hit.link)) { coverage.deduped += 1; done(funnelOutcome('preliminary_screening', 'duplicate_result_url')); continue; }
      seenUrls.add(hit.link);
      const authority = authorityFor(hit.link, allowlist);
      if (!authority.ok) { done(funnelOutcome('preliminary_screening', authority.reason)); continue; }
      if (authority.entry.reader === 'manchester_bid_table') {
        // Listing-table + PDF reader (SPEC-SCOUT-P0-PROCUREMENT-MANCHESTER-001). One Serp hit may
        // verify several rows; a hit with none verified gets one accountable rejection.
        const { verifyManchesterSolicitations } = require('./anchorManchesterProcurement');
        const { verdicts, rowsSeen } = await verifyManchesterSolicitations(hit.link, {
          allowlist, fetchBytesOnce: opts.fetchBytesOnce, now: opts.now, limits: opts.documentLimits, cache: documentCache,
        });
        coverage.manchester = { listingRows: rowsSeen, ...(coverage.manchester || {}) };
        const verified = verdicts.filter((v) => v.verified);
        for (const v of verdicts.filter((x) => !x.verified)) note(v.reason);
        if (!verified.length) {
          const v = verdicts[0];
          outcomes.push({ hit, outcome: v.stage === 'evidence_extraction'
            ? funnelOutcome('evidence_extraction', 'procurement_page_unverified', v.reason, { sourceInvestigation: { httpStatus: null } })
            : funnelOutcome(v.stage, v.reason, v.stage === 'source_retrieval' ? v.detail : null, { sourceInvestigation: { httpStatus: null } }) });
          continue;
        }
        let emitted = false;
        for (const v of verified) {
          const proc = procurementRecord(v.record);
          if (byId.has(proc.solicitationId)) { coverage.deduped += 1; continue; }
          emitted = true;
          const candidate = toCandidate(v.record, searchDefinition);
          byId.set(proc.solicitationId, candidate);
          coverage.verification.verified += 1;
          done({ rejected: false, candidate, sourceInvestigation: { httpStatus: v.httpStatus } });
        }
        if (!emitted) done(funnelOutcome('evidence_extraction', 'duplicate_solicitation', null, { sourceInvestigation: { httpStatus: null } }));
        continue;
      }
      const verdict = await verifyProcurementPage(hit.link, { allowlist, fetchOnce: opts.fetchOnce, now: opts.now });
      if (!verdict.verified) {
        // Funnel convention: extraction failures bucket by `detail` (the specific
        // reason); retrieval failures read `reason:detail` (e.g. ..._inaccessible:http_403).
        note(verdict.reason);
        outcomes.push({ hit, outcome: verdict.stage === 'evidence_extraction'
          ? funnelOutcome('evidence_extraction', 'procurement_page_unverified', verdict.reason, { sourceInvestigation: { httpStatus: verdict.httpStatus ?? null } })
          : funnelOutcome(verdict.stage, verdict.reason, verdict.stage === 'source_retrieval' ? verdict.detail : null, { sourceInvestigation: { httpStatus: verdict.httpStatus ?? null } }) });
        continue;
      }
      const proc = procurementRecord(verdict.record);
      const key = proc.solicitationId || proc.officialUrl;
      if (byId.has(key)) {
        coverage.deduped += 1;
        done(funnelOutcome('evidence_extraction', 'duplicate_solicitation', null, { sourceInvestigation: { httpStatus: verdict.httpStatus } }));
        continue;
      }
      const candidate = toCandidate(verdict.record, searchDefinition);
      byId.set(key, candidate);
      coverage.verification.verified += 1;
      done({ rejected: false, candidate, sourceInvestigation: { httpStatus: verdict.httpStatus } });
    }
    funnel?.recordSearchWorkload({ workload, response, outcomes });
  }
  return { candidates: [...byId.values()], coverage };
}

module.exports = {
  discoverLiveProcurement,
  parseSolicitationFromResult,
  inServiceTerritory,
};