'use strict';

const { costUsd } = require('./pricing');

class MeterError extends Error {
  constructor(code, detail) { super(code); this.code = code; this.detail = detail || null; }
}

/**
 * Fail-closed request / token / spend accounting for one benchmark stage.
 *
 *  - every request is reserved at its worst case BEFORE it is sent;
 *  - a reservation that would breach any cap is refused and the meter latches
 *    `halted`, so nothing further is sent;
 *  - a failed or unreported call keeps its full reservation;
 *  - an actual above its reservation (the bound was wrong) latches `halted`;
 *  - no database, no shared spend ledger: this meter is in-process and writes
 *    only through the supplied `sink` (a local append-only file in the runner).
 */
function createBenchmarkMeter({ limits, priorProgramUsd = 0, programMaxUsd, perRequest, sink = () => {} }) {
  if (!limits || !programMaxUsd || !perRequest) throw new MeterError('meter_limits_required');
  if (!Number.isFinite(priorProgramUsd) || priorProgramUsd < 0) throw new MeterError('prior_spend_invalid');
  const open = new Map();
  const state = { requests: 0, inputTokens: 0, outputTokens: 0, usd: 0, uncertain: 0, overruns: 0, halted: null, seq: 0 };

  const committed = () => {
    let r = state.requests; let i = state.inputTokens; let o = state.outputTokens; let u = state.usd;
    for (const x of open.values()) { i += x.inputBound; o += x.outputBound; u += x.usd; }
    return { requests: r, inputTokens: i, outputTokens: o, usd: u };
  };
  const halt = (code, detail) => { if (!state.halted) state.halted = { code, detail: detail || null }; };

  function reserve({ cohortId, pricing, inputTokensBound, maxOutputTokens, label }) {
    if (state.halted) throw new MeterError('meter_halted', state.halted.code);
    if (!pricing) { halt('unpriced_request'); throw new MeterError('unpriced_request'); }
    if (!Number.isSafeInteger(inputTokensBound) || inputTokensBound < 1 || !Number.isSafeInteger(maxOutputTokens) || maxOutputTokens < 1) {
      throw new MeterError('request_bounds_invalid');
    }
    if (inputTokensBound > perRequest.maxInputTokens) { throw new MeterError('per_request_input_ceiling', inputTokensBound); }
    if (maxOutputTokens > perRequest.maxOutputTokens) { throw new MeterError('per_request_output_ceiling', maxOutputTokens); }
    const usd = costUsd(pricing, inputTokensBound, maxOutputTokens);
    const c = committed();
    const breach =
      c.requests + 1 > limits.maxRequests ? 'request_cap'
      : c.inputTokens + inputTokensBound > limits.maxInputTokens ? 'input_token_cap'
      : c.outputTokens + maxOutputTokens > limits.maxOutputTokens ? 'output_token_cap'
      : c.usd + usd > limits.maxUsd ? 'stage_spend_cap'
      : priorProgramUsd + c.usd + usd > programMaxUsd ? 'program_spend_cap' : null;
    if (breach) { halt(breach); sink({ event: 'refused', code: breach, cohortId, label }); throw new MeterError(breach); }
    const id = ++state.seq;
    open.set(id, { cohortId, label, inputBound: inputTokensBound, outputBound: maxOutputTokens, usd, pricing });
    sink({ event: 'reserved', id, cohortId, label, inputTokensBound, maxOutputTokens, usd });
    return id;
  }

  function settle(id, outcome = {}) {
    const r = open.get(id);
    if (!r) throw new MeterError('unknown_reservation');
    open.delete(id);
    state.requests += 1;
    const okUsage = outcome.status === 'ok' && Number.isSafeInteger(outcome.inputTokens) && Number.isSafeInteger(outcome.outputTokens)
      && outcome.inputTokens >= 0 && outcome.outputTokens >= 0;
    if (!okUsage) {
      // Failed or unreported: the charge is unknown, so the worst case stays committed.
      state.uncertain += 1;
      state.inputTokens += r.inputBound; state.outputTokens += r.outputBound; state.usd += r.usd;
      sink({ event: 'settled_uncertain', id, cohortId: r.cohortId, label: r.label, usd: r.usd });
      return { usd: r.usd, uncertain: true };
    }
    const usd = costUsd(r.pricing, outcome.inputTokens, outcome.outputTokens);
    state.inputTokens += outcome.inputTokens; state.outputTokens += outcome.outputTokens; state.usd += usd;
    if (outcome.inputTokens > r.inputBound || outcome.outputTokens > r.outputBound || usd > r.usd * 1.000001) {
      state.overruns += 1; halt('reservation_overrun', `${r.cohortId}:${r.label}`);
    }
    if (state.usd > limits.maxUsd) halt('stage_spend_cap_exceeded');
    sink({ event: 'settled', id, cohortId: r.cohortId, label: r.label, inputTokens: outcome.inputTokens, outputTokens: outcome.outputTokens, usd });
    return { usd, uncertain: false };
  }

  return {
    reserve, settle,
    get halted() { return state.halted; },
    snapshot() { return { ...state, openReservations: open.size, committed: committed(), priorProgramUsd, limits }; },
  };
}

module.exports = { createBenchmarkMeter, MeterError };
