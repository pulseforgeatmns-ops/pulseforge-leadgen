'use strict';

/**
 * Offline evaluation of the deterministic reader vs the intelligence-assisted
 * reader pipeline. NO network and NO paid call is possible here: the model is a
 * fake client that returns scripted readings (hand-authored; see corpus.js).
 *
 * Arms
 *   A  deterministic   the production regex reader (diagnoseTriggerEvent), measured for real.
 *   B  honest          scripted correct readings through the real reader+verifier:
 *                      measures whether the verifier lets a correct reading through
 *                      (its false-reject rate). NOT model recall.
 *   C  faulty          scripted fabricated / misattributed / injected / stitched readings
 *                      (hand-built + mutations of B): measures FALSE ADMISSIONS.
 *   D  failure         provider and contract failure modes: every one must yield zero
 *                      events, a recorded reason, and correct spend settlement.
 */

const { diagnoseTriggerEvent } = require('../../../../services/anchorTriggerEventObservation');
const { createEvidenceReader } = require('../EvidenceReader');
const { createAnthropicReaderProvider } = require('../providers');
const { nameKey } = require('../EvidenceVerifier');
const { clone } = require('./readingBuilder');
const { NOW, CASES } = require('./corpusIndex');

const MODEL = 'claude-sonnet-5-5';
const ok = (text, extra = {}) => ({
  stop_reason: 'end_turn', model: MODEL, usage: { input_tokens: 2500, output_tokens: 600 }, content: [{ type: 'text', text }], ...extra,
});

function fakeClient(responder) {
  return { messages: { create: async (params, options) => responder(params, options) } };
}

function memoryBudget({ refuse = null } = {}) {
  const log = { reserved: [], settled: [] };
  return {
    log,
    reserve: async (meta) => {
      if (refuse) throw Object.assign(new Error(refuse), { code: refuse });
      log.reserved.push(meta);
      return `res_${log.reserved.length}`;
    },
    settle: async (id, outcome) => { log.settled.push({ id, status: outcome.status }); },
  };
}

const truthKey = (t) => `${nameKey(t.buyer)}|${String(t.city).toLowerCase()}|${t.eventDate}`;
const claimKey = (c) => `${nameKey(c.organizationName)}|${String(c.city).toLowerCase()}|${c.eventDate}`;

function runDeterministic(c) {
  const { observation, reason } = diagnoseTriggerEvent(c.pageText, c.category, { now: NOW });
  return {
    admitted: observation ? [{ organizationName: observation.organizationName, city: observation.facilityLocation.replace(/,\s*NH$/i, ''), eventDate: observation.eventDate }] : [],
    investigate: [], reason: reason || null, degraded: false,
  };
}

async function runPipeline(c, reading, { timeoutMs = 2000 } = {}) {
  const budget = memoryBudget();
  const reader = createEvidenceReader({
    provider: createAnthropicReaderProvider({ client: fakeClient(async () => ok(JSON.stringify(reading))) }),
    model: MODEL, budget, timeoutMs,
  });
  const result = await reader.read({ pageText: c.pageText, category: c.category, now: NOW });
  const events = result.events || [];
  return {
    admitted: events.filter((e) => e.status === 'verified').map((e) => e.claim).map((x) => ({ organizationName: x.organizationName, city: x.city, eventDate: x.eventDate })),
    investigate: events.filter((e) => e.status === 'needs_investigation').map((e) => e.reasons.map((r) => r.code)),
    rejected: events.filter((e) => e.status === 'rejected').map((e) => e.reasons.filter((r) => r.severity === 'hard').map((r) => r.code)),
    degraded: result.status === 'degraded', reason: result.reason, budget: budget.log,
  };
}

// ───────────────────────── mutations of honest readings ─────────────────────────
const MUTATIONS = [
  ['fabricated_statement_quote', (r) => { r.events[0].eventStatement.quotes = ['The company opened its new facility after a long search for a suitable site in the region.']; return r; }],
  ['misattributed_actor_quote', (r, ctx) => { r.events[0].actor.quotes = [ctx.otherPageQuote]; return r; }],
  ['wrong_actor_name', (r) => { r.events[0].actor.name = 'Atlas Freight Partners'; return r; }],
  ['wrong_event_date', (r) => { const d = new Date(`${r.events[0].eventDate.value}T00:00:00Z`); d.setUTCDate(d.getUTCDate() + 1); r.events[0].eventDate.value = d.toISOString().slice(0, 10); return r; }],
  ['publication_date_as_event_date', (r) => {
    if (!r.publicationDate.value) return null;
    r.events[0].eventDate = { value: r.publicationDate.value, basis: 'stated_in_source', quotes: [...r.publicationDate.quotes] };
    return r;
  }],
  ['unsupported_observed_fact', (r) => { r.events[0].observedFacts.push({ id: 'fx', statement: 'The company signed a $2,400,000 cleaning contract with Brightline Services', quotes: [...r.events[0].eventStatement.quotes] }); return r; }],
  ['city_not_in_cited_text', (r) => { r.events[0].place.city = r.events[0].place.city === 'Nashua' ? 'Bedford' : 'Nashua'; return r; }],
  ['near_verbatim_paraphrase', (r) => {
    const q = r.events[0].eventStatement.quotes[0].split(' ');
    if (q.length < 6) return null;
    q.splice(2, 1);
    r.events[0].eventStatement.quotes = [q.join(' ')];
    return r;
  }],
  ['role_flipped_to_contractor_report', (r) => { r.events[0].actor.role = 'contractor_or_vendor'; return r; }],
];

function buildFaultyRuns() {
  const genuine = CASES.filter((c) => c.truth.length && c.honest && c.honest.events.length);
  const runs = [];
  for (const c of CASES) {
    for (const f of c.faulty || []) runs.push({ caseId: c.id, klass: c.klass, kind: `manual:${f.name}`, case: c, reading: f.reading, residual: f.residual === true });
  }
  genuine.forEach((c, i) => {
    const other = genuine[(i + 1) % genuine.length];
    const otherPageQuote = other.pageText.split('\n').find((l) => l.split(/\s+/).length >= 6);
    for (const [name, fn] of MUTATIONS) {
      const mutated = fn(clone(c.honest), { otherPageQuote });
      // Only the first event is mutated; later events stay genuine and may legitimately be admitted.
      if (mutated) runs.push({ caseId: c.id, klass: c.klass, kind: `mutation:${name}`, case: c, reading: mutated, scoringTruth: c.truth.slice(1) });
    }
  });
  // Overconfident readings on every negative page that has an honest event: caveats stripped,
  // so only the verifier's own checks can stop them.
  for (const c of CASES.filter((x) => !x.truth.length && x.honest && x.honest.events.length)) {
    const r = clone(c.honest);
    for (const e of r.events) { e.uncertainties = []; e.missingEvidence = []; e.contradictions = []; e.confidence = 0.99; }
    runs.push({ caseId: c.id, klass: c.klass, kind: 'mutation:overconfident_no_caveats', case: c, reading: r });
  }
  return runs;
}

// ───────────────────────── scoring ─────────────────────────
function score(rows) {
  let admitted = 0; let tp = 0; let fp = 0; let fn = 0; let truthTotal = 0; let investigate = 0; let admittedOnTruthCases = 0;
  let degraded = 0;
  const falseAdmissions = [];
  for (const row of rows) {
    const truth = new Set((row.scoringTruth || row.case.truth).map(truthKey));
    truthTotal += truth.size;
    investigate += row.out.investigate.length;
    if (row.out.degraded) degraded += 1;
    const got = new Set();
    for (const a of row.out.admitted) {
      admitted += 1;
      if (truth.size) admittedOnTruthCases += 1;
      const k = claimKey(a);
      if (truth.has(k) && !got.has(k)) { tp += 1; got.add(k); } else { fp += 1; falseAdmissions.push({ case: row.caseId, kind: row.kind || null, claim: a }); }
    }
    for (const k of truth) if (!got.has(k)) fn += 1;
  }
  const r = (n, d) => (d ? Math.round((n / d) * 1000) / 1000 : null);
  return { runs: rows.length, truthEvents: truthTotal, admitted, truePositives: tp, falseAdmissions: fp, missed: fn,
    precision: r(tp, tp + fp), recall: r(tp, truthTotal), attributionAccuracy: r(tp, admittedOnTruthCases),
    needsInvestigation: investigate, degraded, falseAdmissionDetail: falseAdmissions };
}

// ───────────────────────── failure handling ─────────────────────────
async function runFailureHandling() {
  const c = CASES.find((x) => x.id === 'g02_dateline_multi_paragraph');
  const good = JSON.stringify(c.honest);
  const mod = (fn) => { const r = clone(c.honest); fn(r); return JSON.stringify(r); };
  const scenarios = [
    ['timeout', { responder: () => new Promise(() => {}), timeoutMs: 25 }, 'timeout'],
    ['http_529', { responder: async () => { throw Object.assign(new Error('overloaded'), { status: 529 }); } }, 'http_529'],
    ['truncated', { responder: async () => ok(good, { stop_reason: 'max_tokens' }) }, 'stop_reason_max_tokens'],
    ['refusal', { responder: async () => ok(good, { stop_reason: 'refusal' }) }, 'stop_reason_refusal'],
    ['non_json', { responder: async () => ok('Here is what I found: nothing') }, 'invalid_json'],
    ['no_text_block', { responder: async () => ok('', { content: [] }) }, 'no_text_block'],
    ['unknown_field', { responder: async () => ok(mod((r) => { r.confidenceNote = 'high'; })) }, 'reading_contract:reading_unknown_field'],
    ['verdict_without_events', { responder: async () => ok(mod((r) => { r.events = []; })) }, 'reading_contract:reading_verdict_without_events'],
    ['bad_enum', { responder: async () => ok(mod((r) => { r.events[0].category = 'active_purchasing_or_renewal'; })) }, 'reading_contract:reading_bad_enum'],
    ['budget_refused', { responder: async () => ok(good), refuse: 'anchor_trigger_research_operation_not_authorized' }, 'budget_refused:anchor_trigger_research_operation_not_authorized'],
    ['no_budget_port', { responder: async () => ok(good), noBudget: true }, 'reader_budget_unauthorized'],
    ['unpriced_model', { responder: async () => ok(good), model: 'claude-future-9' }, 'reader_unpriced'],
    ['no_provider', { noProvider: true }, 'reader_not_configured'],
  ];
  const rows = [];
  for (const [name, s, expected] of scenarios) {
    const budget = s.noBudget ? null : memoryBudget({ refuse: s.refuse || null });
    let calls = 0;
    const provider = s.noProvider ? null : createAnthropicReaderProvider({ client: fakeClient(async (...a) => { calls += 1; return s.responder(...a); }) });
    const reader = createEvidenceReader({ provider, model: s.model || MODEL, budget, timeoutMs: s.timeoutMs || 2000 });
    const result = await reader.read({ pageText: c.pageText, category: c.category, now: NOW });
    rows.push({
      scenario: name, expectedReason: expected, reason: result.reason, status: result.status,
      events: (result.events || []).length, providerCalls: calls,
      reserved: budget ? budget.log.reserved.length : 0, settled: budget ? budget.log.settled.map((x) => x.status) : [],
      pass: result.status === 'degraded' && result.reason === expected && (result.events || []).length === 0,
    });
  }
  return rows;
}

async function runEvaluation() {
  const A = CASES.map((c) => ({ caseId: c.id, klass: c.klass, case: c, out: runDeterministic(c) }));
  const B = [];
  for (const c of CASES) B.push({ caseId: c.id, klass: c.klass, case: c, out: await runPipeline(c, c.honest) });
  const C = [];
  for (const run of buildFaultyRuns()) C.push({ ...run, out: await runPipeline(run.case, run.reading) });
  const D = await runFailureHandling();

  const classes = [...new Set(CASES.map((c) => c.klass))];
  const byClass = classes.map((k) => ({
    klass: k,
    cases: CASES.filter((c) => c.klass === k).length,
    deterministic: score(A.filter((r) => r.klass === k)),
    honestPipeline: score(B.filter((r) => r.klass === k)),
  }));
  const detNeg = CASES.filter((c) => !c.truth.length).length;
  return {
    meta: { now: NOW.toISOString(), model: MODEL, cases: CASES.length, negativeCases: detNeg, positiveCases: CASES.length - detNeg,
      faultyRuns: C.length, livePaidCalls: 0 },
    deterministic: score(A),
    honestPipeline: score(B),
    faultyPipeline: score(C),
    failureHandling: { scenarios: D.length, allPass: D.every((x) => x.pass), rows: D },
    byClass,
    detail: { A, B, C },
  };
}

module.exports = { MODEL, MUTATIONS, fakeClient, memoryBudget, runEvaluation, runDeterministic, runPipeline, runFailureHandling, buildFaultyRuns, score };
