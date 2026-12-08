'use strict';

/**
 * EvidenceReader — reads one retrieved page with a model and returns a
 * schema-validated, mechanically verified reading. It never admits anything.
 *
 * Fail-closed ladder (every branch returns { status:'degraded', reason } with
 * zero events; none falls back to an unverified reading):
 *   reader_not_configured      no provider / no explicit model
 *   reader_budget_unauthorized no budget port (no spend authorization exists)
 *   page_text_missing          nothing to read
 *   reader_unpriced            the request cannot be priced (cannot be bounded)
 *   budget_refused:<code>      the hard aggregate research budget refused it
 *   timeout | http_<status> | provider_error
 *   stop_reason_max_tokens | stop_reason_refusal | stop_reason_<x>
 *   no_text_block | invalid_json | reading_contract:<code>
 *
 * Spend: exactly one reservation per read through the injected budget port,
 * which in production is the research budget admission (the same hard cycle
 * ceiling Serp and Places use). There is no retry; a failed or uncertain call
 * keeps its full reservation. The client given to the provider must NOT also
 * be metered: this port is the single metering point.
 */

const { performance } = require('node:perf_hooks');
const { estimateClaudeUsage, sanitizedUsage } = require('../../../utils/apiPricing');
const { validateReading, ReadingContractError } = require('./contracts');
const { verifyReading } = require('./EvidenceVerifier');
const { isReaderProvider } = require('./providers');

const DEFAULT_TIMEOUT_MS = 30000;
const OPERATION = 'scout_evidence_reader';
// The fetch layer already bounds page text (12k chars); the reader never reads more.
const MAX_PAGE_CHARS = 12000;

function withTimeout(promise, ms, controller) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => { controller.abort(); reject(Object.assign(new Error('reader_timeout'), { code: 'timeout' })); }, ms);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

const degraded = (reason, telemetry, extra = {}) => ({
  status: 'degraded', reason, reading: null, verification: null, events: [], telemetry, ...extra,
});

function createEvidenceReader({ provider, model, budget, timeoutMs = DEFAULT_TIMEOUT_MS } = {}) {
  async function read({ pageText, category = null, pageUrl = null, now = new Date(), verifierOptions = {} } = {}) {
    const telemetry = { provider: provider && provider.name, model: model || null, servedModel: null, latencyMs: 0,
      usage: null, estimatedUsd: null, reservationId: null, stopReason: null, calls: 0 };

    if (!isReaderProvider(provider) || typeof model !== 'string' || !model.trim()) return degraded('reader_not_configured', telemetry);
    if (!budget || typeof budget.reserve !== 'function' || typeof budget.settle !== 'function') {
      return degraded('reader_budget_unauthorized', telemetry);
    }
    const text = typeof pageText === 'string' ? pageText.slice(0, MAX_PAGE_CHARS) : '';
    if (text.trim().length < 80) return degraded('page_text_missing', telemetry);

    const params = provider.buildRequest({ model, pageText: text, category, pageUrl, now });
    const estimate = provider.estimateUsd(params);
    if (estimate == null || !Number.isFinite(Number(estimate)) || Number(estimate) < 0) return degraded('reader_unpriced', telemetry);
    telemetry.estimatedUsd = Number(estimate);

    let reservationId;
    try {
      reservationId = await budget.reserve({
        provider: provider.name, operation: OPERATION, model, estimatedUsd: Number(estimate),
        usage: { purpose: 'evidence_reader_shadow', category: category || null },
      });
    } catch (err) {
      return degraded(`budget_refused:${(err && (err.code || err.message)) || 'unknown'}`, telemetry);
    }
    telemetry.reservationId = reservationId == null ? null : String(reservationId);

    const started = performance.now();
    const controller = new AbortController();
    let response;
    telemetry.calls = 1;
    try {
      response = await withTimeout(provider.complete(params, { timeoutMs, signal: controller.signal }), timeoutMs, controller);
    } catch (err) {
      telemetry.latencyMs = Math.round(performance.now() - started);
      await Promise.resolve(budget.settle(reservationId, { status: 'uncertain', httpStatus: err && err.status })).catch(() => {});
      const reason = err && err.code === 'timeout' ? 'timeout'
        : Number.isInteger(err && err.status) ? `http_${err.status}` : 'provider_error';
      return degraded(reason, telemetry);
    }
    telemetry.latencyMs = Math.round(performance.now() - started);
    telemetry.stopReason = (response && response.rawStopReason) || null;
    telemetry.servedModel = response && typeof response.servedModel === 'string' ? response.servedModel : null;
    telemetry.usage = (response && response.usage) || null;
    // The call happened and is paid for: settle before judging the output.
    await Promise.resolve(budget.settle(reservationId, {
      status: 'ok', httpStatus: 200, model: telemetry.servedModel || model,
      estimatedUsd: estimateClaudeUsage(telemetry.servedModel || model, telemetry.usage, params),
      usage: sanitizedUsage(telemetry.usage || {}),
    })).catch(() => {});

    if (!response || response.finish !== 'complete') {
      const f = response && response.finish;
      return degraded(f === 'truncated' ? 'stop_reason_max_tokens' : f === 'refused' ? 'stop_reason_refusal'
        : `stop_reason_${String(telemetry.stopReason || 'missing').toLowerCase()}`, telemetry);
    }
    if (typeof response.text !== 'string') return degraded('no_text_block', telemetry);
    let raw;
    try { raw = JSON.parse(response.text); } catch { return degraded('invalid_json', telemetry); }
    let reading;
    try { reading = validateReading(raw); } catch (err) {
      if (err instanceof ReadingContractError) return degraded(`reading_contract:${err.code}`, telemetry, { detail: err.detail });
      throw err;
    }
    const verification = verifyReading(reading, text, { ...verifierOptions, now });
    return { status: 'read', reason: null, reading, verification, events: verification.events, telemetry };
  }
  return { read, provider: provider && provider.name, model: model || null };
}

/**
 * Adapt the research budget admission (services/anchorTriggerEventResearchBudget
 * createResearchBudgetAdmission) to the reader's budget port. The admission is
 * the hard aggregate research budget: today it refuses any provider/operation it
 * does not enumerate, so with the current module this port refuses every model
 * call (`anchor_trigger_research_operation_not_authorized`). Enabling model
 * spend is a separately reviewed change to that module's authorization.
 */
function createResearchBudgetPort(admission) {
  if (!admission || typeof admission.admitAndReserve !== 'function' || typeof admission.settleApiCall !== 'function') {
    throw new Error('createResearchBudgetPort requires a research budget admission');
  }
  return {
    reserve: (metadata) => admission.admitAndReserve(metadata),
    settle: (id, outcome) => admission.settleApiCall(id, outcome),
  };
}

module.exports = { OPERATION, MAX_PAGE_CHARS, DEFAULT_TIMEOUT_MS, createEvidenceReader, createResearchBudgetPort };
