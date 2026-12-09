#!/usr/bin/env node
'use strict';

// Isolated held-out evaluation. This has no database, production grant, Max
// dispatch, or outbound import. A crashed run is never resumed automatically.
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const { createAnthropicReaderProvider } = require('../packages/scout/research/providers');
const { createEvidenceReader } = require('../packages/scout/research/EvidenceReader');
const { createEvalSpendCap } = require('../packages/max/interpretation/eval/evalSpendCap');
const { diagnoseTriggerEvent } = require('../services/anchorTriggerEventObservation');
const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
const { THRESHOLDS } = require('../packages/scout/research/eval/acceptance');
const { sanitizedProviderError, diagnosticClient } = require('../packages/scout/research/eval/providerError');

const CORPUS = path.join(__dirname, '../packages/scout/research/fieldCorpus/sources');
const MAX_USD = 2.75;
const MAX_CALLS = 24;
const sha = value => crypto.createHash('sha256').update(value).digest('hex');
const refuse = (reason) => { throw Object.assign(new Error(reason), { code: reason }); };

function argsOf(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i++) {
    const flag = argv[i];
    if (!/^--[a-z-]+$/.test(flag)) refuse('unknown_argument');
    const next = argv[i + 1];
    if (next && !next.startsWith('--')) { out[flag.slice(2)] = next; i++; }
    else out[flag.slice(2)] = true;
  }
  return out;
}

function loadCorpus(dir = CORPUS) {
  const manifestBytes = fs.readFileSync(path.join(dir, 'manifest.json'));
  const manifest = JSON.parse(manifestBytes);
  if (manifest.spec !== 'SPEC-SCOUT-P0-FIELD-VALIDATION-001' || manifest.sources?.length !== MAX_CALLS)
    refuse('corpus_not_complete');
  const ids = new Set();
  const pages = manifest.sources.map(source => {
    if (ids.has(source.id) || !/^[pn]\d\d$/.test(source.id)
      || !/^https:\/\//.test(source.originalUrl) || !/^https:\/\//.test(source.finalUrl)
      || source.httpStatus !== 200 || source.extractionVersion !== 'field-lxml-paragraph-v2'
      || source.extractedText !== `${source.id}.txt` || source.rawSnapshot !== `${source.id}.html.gz`)
      refuse('corpus_manifest_invalid');
    ids.add(source.id);
    const bytes = fs.readFileSync(path.join(dir, source.extractedText));
    const raw = fs.readFileSync(path.join(dir, source.rawSnapshot));
    const text = bytes.toString('utf8').trimEnd();
    if (sha(bytes) !== source.textSha256 || sha(require('node:zlib').gunzipSync(raw)) !== source.rawSha256
      || text.length < 500 || text.length > 12000) refuse('corpus_snapshot_changed');
    return { id: source.id, source, text };
  });
  if (ids.size !== MAX_CALLS || [...Array(12)].some((_, i) => !ids.has(`p${String(i + 1).padStart(2, '0')}`)
    || !ids.has(`n${String(i + 1).padStart(2, '0')}`))) refuse('corpus_slots_missing');
  return { manifest, manifestSha256: sha(manifestBytes), pages };
}

function loadFrozenReference(file, manifestSha256, pages) {
  const bytes = fs.readFileSync(file);
  const ref = JSON.parse(bytes);
  const packetValid = reviewer => {
    if (!reviewer?.id || !reviewer.completedAt || !/^[a-f0-9]{64}$/.test(reviewer.packetSha256 || '')
      || !/^[a-zA-Z0-9_.-]+\.json$/.test(reviewer.packetFile || '')) return false;
    const packetBytes = fs.readFileSync(path.join(path.dirname(file), reviewer.packetFile));
    if (sha(packetBytes) !== reviewer.packetSha256) return false;
    const packet = JSON.parse(packetBytes);
    return packet.status === 'completed' && packet.reviewerId === reviewer.id
      && packet.completedAt === reviewer.completedAt && packet.manifestSha256 === manifestSha256
      && packet.cases?.length === MAX_CALLS
      && new Set(packet.cases.map(row => row.id)).size === MAX_CALLS
      && packet.cases.every(row => pages.some(page => page.id === row.id && page.source.textSha256 === row.sourceSha256)
        && ['qualified','reject','hold'].includes(row.expectedDisposition));
  };
  if (ref.status !== 'frozen' || ref.manifestSha256 !== manifestSha256
    || !ref.frozenAt || !ref.reconciledBy || ref.reviewers?.length !== 2
    || ref.reviewers[0]?.id === ref.reviewers[1]?.id
    || ref.reviewers.some(row => !packetValid(row)))
    refuse('independent_reference_not_frozen');
  if (ref.cases?.length !== MAX_CALLS || new Set(ref.cases.map(x => x.id)).size !== MAX_CALLS
    || ref.cases.some(row => !pages.some(page => page.id === row.id)
      || !['qualified', 'reject', 'hold'].includes(row.expectedDisposition)
      || !Array.isArray(row.events)
      || (row.expectedDisposition === 'qualified' && row.events.length === 0)
      || row.events.some(event => !event.organizationName || !event.city || !event.eventDate || !event.category)))
    refuse('reference_cases_invalid');
  const positives = ref.cases.filter(row => row.expectedDisposition === 'qualified');
  if (positives.length < 12 || ref.cases.length - positives.length < 12) refuse('reference_balance_not_met');
  return { ref, referenceSha256: sha(bytes) };
}

function candidateFrom(observation, source, quote, actorRole) {
  return { name: observation.organizationName, primaryTriggerCategory: observation.primaryTriggerCategory,
    triggerEvidence: { organizationName: observation.organizationName,
      facilityLocation: observation.facilityLocation, eventDate: observation.eventDate,
      actorRole: actorRole || null, primaryTriggerCategory: observation.primaryTriggerCategory,
      discoveryChannel: 'trigger_event_public_web', evidenceUrl: source.finalUrl,
      evidenceSummary: observation.excerpt, observedFacts: [quote],
      sourceInvestigation: { status: 'retrieved', httpStatus: source.httpStatus,
        evidenceAuthority: 'source_page_excerpt', finalUrl: source.finalUrl, freshness: 'fresh' } } };
}

function qualifyObserved(result, page) {
  const qualified = [];
  for (const event of result.events || []) {
    if (event.status !== 'verified' || !event.observation) continue;
    const readingEvent = result.reading?.events?.find(row => row.id === event.id);
    const quote = readingEvent?.eventStatement?.quotes?.[0];
    if (!quote) continue;
    const out = qualifyTriggerEventCandidate(candidateFrom(event.observation, page.source, quote, event.claim.role),
      { missionCities: ['Manchester','Bedford','Londonderry','Hooksett','Auburn','Goffstown','Nashua','Merrimack'] });
    if (out.qualified) qualified.push({ organizationName: event.claim.organizationName, city: event.claim.city,
      eventDate: event.claim.eventDate, category: event.category, role: event.claim.role });
  }
  return qualified;
}

function verifiedObservations(result) {
  return (result.events || []).filter(event => event.status === 'verified' && event.claim)
    .map(event => ({ organizationName: event.claim.organizationName, city: event.claim.city,
      eventDate: event.claim.eventDate, category: event.category, role: event.claim.role }));
}

function deterministic(page, now) {
  const categories = ['opening_or_expansion', 'regulatory_or_compliance', 'construction_turnover_or_occupancy',
    'hiring_shortage', 'active_purchasing_or_renewal'];
  return categories.flatMap(category => {
    const { observation } = diagnoseTriggerEvent(page.text, category, { now });
    if (!observation) return [];
    const qualification = qualifyTriggerEventCandidate(candidateFrom({ ...observation, primaryTriggerCategory: category },
      page.source, observation.excerpt, null), { missionCities: ['Manchester','Bedford','Londonderry','Hooksett','Auburn','Goffstown','Nashua','Merrimack'] });
    return qualification.qualified ? [{ organizationName: observation.organizationName,
      city: observation.facilityLocation.replace(/, NH$/, ''), eventDate: observation.eventDate, category }] : [];
  });
}

function score(rows, reference) {
  const labels = new Map(reference.cases.map(row => [row.id, row]));
  const key = row => `${String(row.organizationName).trim().toLowerCase()}|${String(row.city).trim().toLowerCase()}|${row.eventDate}|${row.category}`;
  let truth = 0, tp = 0, fp = 0, buyerTotal = 0, buyerCorrect = 0, degraded = 0, critical = 0;
  let detTp = 0;
  for (const row of rows) {
    const label = labels.get(row.id);
    const expected = new Set((label.expectedDisposition === 'qualified' ? label.events : []).map(key));
    truth += expected.size;
    degraded += row.status === 'degraded' ? 1 : 0;
    const seen = new Set();
    for (const claim of row.verified) {
      const k = key(claim);
      if (label.expectedDisposition === 'qualified' && expected.has(k) && !seen.has(k)) { tp++; seen.add(k); }
      else { fp++; if (label.purchasingDecisionMaker?.certainty === 'confirmed') critical++; }
    }
    const dSeen = new Set();
    for (const claim of row.deterministic) {
      const k = key(claim);
      if (expected.has(k) && !dSeen.has(k)) { detTp++; dSeen.add(k); }
    }
    if (label.purchasingDecisionMaker?.certainty === 'confirmed') {
      buyerTotal++;
      if (row.verified.some(claim => claim.organizationName === label.purchasingDecisionMaker.organizationName
        && claim.role === label.purchasingDecisionMaker.role)) buyerCorrect++;
      if (row.verified.some(claim => claim.organizationName !== label.purchasingDecisionMaker.organizationName
        || claim.role !== label.purchasingDecisionMaker.role)) critical++;
    }
  }
  const ratio = (n, d) => d ? n / d : null;
  const recall = ratio(tp, truth), baselineRecall = ratio(detTp, truth);
  const metrics = { pages: rows.length, truthEvents: truth, truePositives: tp, falseAdmissions: fp,
    recall, deterministicRecall: baselineRecall,
    recallImprovement: recall == null || baselineRecall == null ? null : recall - baselineRecall,
    attributionAccuracy: ratio(tp, tp + fp), correctBuyerRate: ratio(buyerCorrect, buyerTotal),
    buyerCases: buyerTotal, criticalOwnershipErrors: critical, degradedRate: ratio(degraded, rows.length) };
  const gates = { complete: rows.length === MAX_CALLS,
    recall: recall != null && recall >= THRESHOLDS.minRecall,
    improvement: metrics.recallImprovement != null && metrics.recallImprovement >= THRESHOLDS.minRecallMarginOverDeterministic,
    attribution: metrics.attributionAccuracy != null && metrics.attributionAccuracy >= THRESHOLDS.minAttributionAccuracy,
    buyer: metrics.correctBuyerRate != null && metrics.correctBuyerRate >= THRESHOLDS.minProbeCorrectBuyerRate,
    falseAdmissions: fp === THRESHOLDS.corpusFalseAdmissions,
    criticalOwnershipErrors: critical === THRESHOLDS.probeCritical,
    degraded: metrics.degradedRate != null && metrics.degradedRate <= THRESHOLDS.maxDegradedRate };
  return { metrics, gates, verdict: Object.values(gates).every(Boolean) ? 'PASS' : 'FAIL' };
}

function preflight(corpus, modelId) {
  const provider = createAnthropicReaderProvider({ client: { messages: { create: () => refuse('plan_has_no_transport') } } });
  const now = new Date();
  const rows = corpus.pages.map(page => {
    // Null asks for any listed category; no human label enters the prompt.
    const params = provider.buildRequest({ model: modelId, pageText: page.text,
      category: null,
      pageUrl: page.source.finalUrl, now });
    return { id: page.id, reserveUsd: provider.estimateUsd(params) };
  });
  const total = rows.reduce((n, row) => n + row.reserveUsd, 0);
  return { modelId, manifestSha256: corpus.manifestSha256, pages: rows.length, maxCalls: MAX_CALLS,
    ceilingUsd: MAX_USD, worstCaseReservationUsd: Number(total.toFixed(6)),
    fits: rows.length === MAX_CALLS && Number.isFinite(total) && total <= MAX_USD, rows };
}

async function runLive({ corpus, reference, modelId, outFile, client }) {
  const plan = preflight(corpus, modelId);
  if (!plan.fits) refuse('preflight_exceeds_ceiling');
  const cap = createEvalSpendCap({ maxUsd: MAX_USD });
  let providerError = null;
  const provider = createAnthropicReaderProvider({ client: diagnosticClient(client, error => { providerError = error; }) });
  const reader = createEvidenceReader({ provider, model: modelId, budget: cap });
  const artifact = { spec: 'SPEC-SCOUT-P0-FIELD-VALIDATION-001', status: 'incomplete',
    manifestSha256: corpus.manifestSha256, referenceSha256: reference.referenceSha256,
    plan, rows: [], startedAt: new Date().toISOString() };
  const fd = fs.openSync(outFile, 'wx', 0o600); fs.closeSync(fd);
  const save = () => { const temp = `${outFile}.tmp`; fs.writeFileSync(temp, JSON.stringify(artifact, null, 2), { mode: 0o600 }); fs.renameSync(temp, outFile); };
  save();
  for (const page of corpus.pages) {
    providerError = null;
    const result = await reader.read({ pageText: page.text, category: null, pageUrl: page.source.finalUrl, now: new Date() });
    artifact.rows.push({ id: page.id, status: result.status, reason: result.reason,
      providerError,
      telemetry: result.telemetry, reading: result.reading, events: result.events,
      verified: verifiedObservations(result),
      canonicalQualified: qualifyObserved(result, page), deterministic: deterministic(page, new Date()) });
    artifact.spend = cap.snapshot();
    save();
    const served = result.telemetry?.servedModel;
    if (result.telemetry?.stopReason && !(served === modelId || served?.startsWith(`${modelId}-`))) {
      artifact.abortReason = 'served_model_mismatch'; break;
    }
    if (result.status === 'degraded' && /^http_4\d\d$/.test(result.reason || '')) {
      artifact.abortReason = 'provider_request_rejected'; break;
    }
    if (artifact.rows.slice(-3).every(row => row.status === 'degraded') && artifact.rows.length >= 3) {
      artifact.abortReason = 'three_consecutive_degraded_readings'; break;
    }
  }
  artifact.status = artifact.rows.length === MAX_CALLS && !artifact.abortReason ? 'complete' : 'aborted';
  artifact.acceptance = score(artifact.rows, reference.ref);
  artifact.finishedAt = new Date().toISOString();
  save();
  return artifact;
}

async function main() {
  const a = argsOf(process.argv.slice(2));
  if (!a['model-id']) refuse('model_id_required');
  const corpus = loadCorpus(a.corpus || CORPUS);
  const plan = preflight(corpus, a['model-id']);
  if (a.plan && !a.live) { console.log(JSON.stringify(plan, null, 2)); return; }
  if (!a.live || a['confirm-paid'] !== true || Number(a['max-usd']) !== MAX_USD
    || Number(a['max-calls']) !== MAX_CALLS || !a.reference || !a.out
    || !process.env.SCOUT_EVAL_ANTHROPIC_API_KEY) refuse('paid_run_not_authorized');
  const reference = loadFrozenReference(a.reference, corpus.manifestSha256, corpus.pages);
  if (a['approved-reference-sha256'] !== reference.referenceSha256 || !plan.fits) refuse('reference_or_cost_not_approved');
  const SDK = require('@anthropic-ai/sdk');
  const Anthropic = SDK.Anthropic || SDK;
  const client = new Anthropic({ apiKey: process.env.SCOUT_EVAL_ANTHROPIC_API_KEY, maxRetries: 0 });
  if (a.preflight) {
    try { await client.models.retrieve(a['model-id']); }
    catch (e) { console.error(JSON.stringify(sanitizedProviderError(e))); refuse('model_preflight_failed'); }
  }
  const artifact = await runLive({ corpus, reference, modelId: a['model-id'], outFile: a.out, client });
  console.log(JSON.stringify({ status: artifact.status, acceptance: artifact.acceptance,
    spend: artifact.spend, artifact: a.out }, null, 2));
  if (artifact.acceptance.verdict !== 'PASS') process.exitCode = 3;
}

if (require.main === module) main().catch(e => { console.error(`field evaluation refused: ${e.code || e.message}`); process.exitCode = 2; });
module.exports = { loadCorpus, loadFrozenReference, preflight, score, runLive };
