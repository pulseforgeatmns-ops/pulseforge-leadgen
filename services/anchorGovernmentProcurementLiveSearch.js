'use strict';

const { PROCUREMENT_QUERY_TEMPLATES, MAX_QUERIES_PER_CYCLE, SEARCH_TIMEOUT_MS } = require('../config/anchorGovernmentProcurementSources');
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
  const placeOfPerformance = city ? `${city}, NH` : 'New Hampshire';
  if (/\b(expired|awarded|cancelled|closed)\b/i.test(text)) {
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
    status: 'open',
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
  const text = asText(place).toLowerCase();
  if (!text) return false;
  if (/\bnew hampshire\b|\bnh\b/.test(text)) return true;
  return SERVICE_CITIES.some(c => text.includes(c.toLowerCase()));
}

async function discoverLiveProcurement(searchDefinition = {}, opts = {}) {
  const searchFn = opts.searchFn || require('../lib/serpapi').searchSerpApi;
  const tenantId = searchDefinition.tenantId || '10';
  const templates = opts.templates || PROCUREMENT_QUERY_TEMPLATES;
  const maxQueries = Math.min(opts.maxQueries || MAX_QUERIES_PER_CYCLE, templates.length);
  const selected = templates.slice(0, maxQueries);
  const coverage = { queries: [], failures: [], deduped: 0 };
  const byId = new Map();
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
      coverage.failures.push({ sourceId: template.id, code: err.code || 'search_failed', message: err.message });
      continue;
    }
    if (response?.error) {
      coverage.failures.push({ sourceId: template.id, ...response.error });
      continue;
    }
    coverage.queries.push({ sourceId: template.id, label: template.label, resultCount: response.organicResults?.length || 0 });
    for (const item of response.organicResults || []) {
      const parsed = parseSolicitationFromResult({ ...item, sourceQuery: template.query, sourceLabel: template.label });
      if (!parsed) continue;
      if (!inServiceTerritory(parsed.placeOfPerformance)) continue;
      const proc = procurementRecord(parsed);
      const key = proc.solicitationId || proc.officialUrl;
      if (!key || byId.has(key)) { coverage.deduped += 1; continue; }
      if (['expired', 'awarded', 'cancelled', 'closed'].includes(proc.status)) continue;
      byId.set(key, toCandidate(parsed, searchDefinition));
    }
  }
  return { candidates: [...byId.values()], coverage };
}

module.exports = {
  discoverLiveProcurement,
  parseSolicitationFromResult,
  inServiceTerritory,
};