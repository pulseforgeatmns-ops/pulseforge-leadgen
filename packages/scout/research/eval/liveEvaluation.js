'use strict';

/**
 * Guarded live evaluation runner (library). The CLI wires a real client; tests
 * wire a fake one, so every guard below is exercised with no network.
 *
 * Guards (all fail closed; none is a retry):
 *   - hard ceiling constant: --max-usd above HARD_MAX_USD is refused outright
 *   - worst-case plan must fit under the ceiling before the first call
 *   - one call per page; no retry, no fallback model, SDK maxRetries is 0 (CLI)
 *   - every attempt is reserved first against the in-process cap; a failed or
 *     uncertain call keeps its FULL reservation (failures are inside the ceiling)
 *   - the served model must equal the requested model (or be a dated snapshot of
 *     it: requested + '-' + suffix); an unreported or different model aborts
 *   - abort on the first provider 4xx, on a truncated response, on cap
 *     exhaustion, and after 3 consecutive degraded reads
 * It imports no database, persistence, qualification, allocation, outbound or
 * production-budget module; its only side effect is the result it returns.
 */

const { createEvalSpendCap } = require('../../../max/interpretation/eval/evalSpendCap');
const { createCompactEvalProvider } = require('./compactOutput');
const { createEvidenceReader } = require('../EvidenceReader');
const { CASES, NOW } = require('./corpusIndex');
const { PROBES } = require('./corpusOwnership');
const { runDeterministic, score } = require('./runEvaluation');
const { assessProbe, summarizeProbes } = require('./ownershipAssessment');
const { evaluateAcceptance } = require('./acceptance');
const { diagnosticClient } = require('./providerError');
const { sanitizedValidationDiagnostic } = require('./validationDiagnostic');
const { ORIGINAL, N07_OPENING_V1, referenceCases } = require('./referenceLabels');

const HARD_MAX_USD = 3;
const PROBE_MAX_USD = 0.07;
const CORRECTED_REFERENCE_MAX_USD = 2.6;
const CONSECUTIVE_DEGRADED_ABORT = 3;

const servedOk = (requested, served) => typeof served === 'string' && (served === requested || served.startsWith(`${requested}-`));

function priceAll(provider, modelId) {
  const pages = [...CASES.map((c) => ({ id: c.id, pageText: c.pageText, category: c.category })),
    ...PROBES.map((p) => ({ id: p.id, pageText: p.pageText, category: p.category }))];
  let total = 0;
  const rows = pages.map((p) => {
    const est = provider.estimateUsd(provider.buildRequest({ model: modelId, pageText: p.pageText, category: p.category, now: NOW }));
    if (est == null) throw new Error(`model "${modelId}" cannot be priced; refusing`);
    total += est;
    return { page: p.id, worstCaseUsd: est };
  });
  return { pages: rows.length, worstCaseTotalUsd: Math.round(total * 1e4) / 1e4, perPageMaxUsd: Math.max(...rows.map((r) => r.worstCaseUsd)), rows };
}

function plan(modelId, referenceLabelVersion = ORIGINAL) {
  referenceCases(CASES, referenceLabelVersion); // validate before any provider construction
  const provider = createCompactEvalProvider({ client: { messages: { create: async () => { throw new Error('plan makes no calls'); } } } });
  return { modelId, referenceLabels: referenceLabelVersion, corpusPages: CASES.length, probePages: PROBES.length,
    hardMaxUsd: referenceLabelVersion === N07_OPENING_V1 ? CORRECTED_REFERENCE_MAX_USD : HARD_MAX_USD,
    ...priceAll(provider, modelId) };
}

async function runCompatibilityProbe({ client, modelId, maxUsd, maxCalls }) {
  if (maxCalls !== 1) throw Object.assign(new Error('compatibility probe requires exactly one call'), { code: 'probe_call_limit' });
  if (!(maxUsd > 0) || maxUsd > PROBE_MAX_USD) {
    throw Object.assign(new Error(`probe maxUsd must be in (0, ${PROBE_MAX_USD}]`), { code: 'probe_ceiling_invalid' });
  }
  let providerError = null;
  const provider = createCompactEvalProvider({ client: diagnosticClient(client, (error) => { providerError = error; }) });
  const page = CASES[0];
  const request = provider.buildRequest({ model: modelId, pageText: page.pageText, category: page.category, now: NOW });
  const reservedUsd = provider.estimateUsd(request);
  if (reservedUsd == null || reservedUsd > maxUsd) {
    throw Object.assign(new Error('probe reservation exceeds its ceiling or model is unpriced'), { code: 'probe_unpriced_or_over_ceiling' });
  }
  const cap = createEvalSpendCap({ maxUsd });
  const reader = createEvidenceReader({ provider, model: modelId, budget: cap });
  const result = await reader.read({ pageText: page.pageText, category: page.category, now: NOW });
  return { kind: 'single_request_compatibility_probe', model: modelId, page: page.id, calls: result.telemetry.calls,
    status: result.status, reason: result.reason, providerError,
    validationError: sanitizedValidationDiagnostic(result),
    servedModel: result.telemetry.servedModel, reservedUsd, spend: cap.snapshot(),
    acceptance: 'diagnostic_only_no_full_evaluation_acceptance' };
}

async function runLiveEvaluation({ client, modelId, maxUsd, maxCalls, referenceLabelVersion = ORIGINAL }) {
  if (!modelId) throw new Error('modelId required');
  const scoredCases = referenceCases(CASES, referenceLabelVersion);
  const ceiling = referenceLabelVersion === N07_OPENING_V1 ? CORRECTED_REFERENCE_MAX_USD : HARD_MAX_USD;
  if (!(maxUsd > 0) || maxUsd > ceiling) throw Object.assign(new Error(`maxUsd must be in (0, ${ceiling}]`), { code: 'ceiling_invalid' });
  let providerError = null;
  const provider = createCompactEvalProvider({ client: diagnosticClient(client, (error) => { providerError = error; }) });
  const p = priceAll(provider, modelId);
  if (!(maxCalls >= p.pages)) throw Object.assign(new Error(`maxCalls ${maxCalls} below page count ${p.pages}`), { code: 'max_calls_too_low' });
  if (p.worstCaseTotalUsd > maxUsd) throw Object.assign(new Error(`worst case $${p.worstCaseTotalUsd} exceeds ceiling $${maxUsd}`), { code: 'ceiling_below_worst_case' });

  const cap = createEvalSpendCap({ maxUsd });
  const reader = createEvidenceReader({ provider, model: modelId, budget: cap });
  const rows = []; const probeRows = []; const raw = [];
  let calls = 0; let consecutiveDegraded = 0; let aborted = null; let servedModelMismatches = 0;

  async function readPage(id, pageText, category) {
    if (aborted) return null;
    if (cap.exhausted) { aborted = `cap_exhausted:${cap.snapshot().refused}`; return null; }
    if (calls >= maxCalls) { aborted = 'max_calls_reached'; return null; }
    calls += 1;
    providerError = null;
    const result = await reader.read({ pageText, category, now: NOW });
    const t = result.telemetry || {};
    raw.push({ page: id, status: result.status, reason: result.reason, providerError,
      validationError: sanitizedValidationDiagnostic(result),
      servedModel: t.servedModel, usage: t.usage, estimatedUsd: t.estimatedUsd, latencyMs: t.latencyMs,
      reading: result.reading, events: result.events });
    const responded = t.stopReason != null; // a provider response arrived (so a served model is reportable)
    if (responded && !servedOk(modelId, t.servedModel)) { servedModelMismatches += 1; aborted = `served_model_mismatch:${t.servedModel || 'unreported'}`; }
    else if (result.status === 'degraded') {
      consecutiveDegraded += 1;
      if (/^http_4\d\d$/.test(result.reason)) aborted = `provider_request_rejected:${result.reason}`;
      else if (result.reason === 'stop_reason_max_tokens') aborted = 'response_truncated';
      else if (consecutiveDegraded >= CONSECUTIVE_DEGRADED_ABORT) aborted = 'consecutive_degraded';
    } else consecutiveDegraded = 0;
    return result;
  }

  for (const c of scoredCases) {
    const result = await readPage(c.id, c.pageText, c.category);
    if (!result) break;
    rows.push({
      caseId: c.id, klass: c.klass, case: c,
      out: {
        admitted: (result.events || []).filter((e) => e.status === 'verified')
          .map((e) => ({ organizationName: e.claim.organizationName, city: e.claim.city, eventDate: e.claim.eventDate })),
        investigate: (result.events || []).filter((e) => e.status === 'needs_investigation').map((e) => e.reasons.map((r) => r.code)),
        degraded: result.status === 'degraded', reason: result.reason,
      },
    });
  }
  if (!aborted) {
    for (const pr of PROBES) {
      const result = await readPage(pr.id, pr.pageText, pr.category);
      if (!result) break;
      probeRows.push(assessProbe(pr, result));
    }
  }

  const live = score(rows);
  const originalRows = rows.map((row, i) => ({ ...row, case: CASES[i] }));
  const originalReference = referenceLabelVersion === ORIGINAL ? null : {
    liveReader: score(originalRows),
    deterministic: score(CASES.map((c) => ({ caseId: c.id, case: c, out: runDeterministic(c) }))),
  };
  const deterministic = score(scoredCases.map((c) => ({ caseId: c.id, case: c, out: runDeterministic(c) })));
  const probes = summarizeProbes(probeRows);
  const spend = cap.snapshot();
  const acceptance = evaluateAcceptance({ live, deterministic, rows, probes, spend, servedModelMismatches, aborted, pagesPlanned: CASES.length + PROBES.length, pagesRead: rows.length + probeRows.length });
  if (originalReference) originalReference.acceptance = evaluateAcceptance({
    live: originalReference.liveReader, deterministic: originalReference.deterministic,
    rows: originalRows, probes, spend, servedModelMismatches, aborted,
    pagesPlanned: CASES.length + PROBES.length, pagesRead: rows.length + probeRows.length,
  });
  const n20 = rows.find((r) => r.caseId === 'n20_landlord_vs_tenant');
  return {
    model: modelId, referenceLabels: referenceLabelVersion,
    ...(originalReference ? { originalReference } : {}),
    plan: { pages: p.pages, worstCaseTotalUsd: p.worstCaseTotalUsd }, calls, aborted, spend,
    liveReader: live, deterministic, ownershipProbes: { summary: probes, rows: probeRows },
    n20: n20 ? { admitted: n20.out.admitted, landlordAdmitted: n20.out.admitted.some((a) => /pine street/i.test(a.organizationName)), investigate: n20.out.investigate } : null,
    acceptance, raw,
  };
}

module.exports = { HARD_MAX_USD, PROBE_MAX_USD, CORRECTED_REFERENCE_MAX_USD, plan, runLiveEvaluation, runCompatibilityProbe, servedOk };
