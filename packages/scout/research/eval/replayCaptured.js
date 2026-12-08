'use strict';

// Offline replay of an immutable live-evaluation artifact against the authored
// source fixtures. No client, credential, budget or transport is imported.
const { validateReading } = require('../contracts');
const { verifyReading } = require('../EvidenceVerifier');
const { CASES, NOW } = require('./corpusIndex');
const { PROBES } = require('./corpusOwnership');
const { score, runDeterministic } = require('./runEvaluation');
const { assessProbe, summarizeProbes } = require('./ownershipAssessment');
const { evaluateAcceptance } = require('./acceptance');

function outFor(result) {
  return {
    admitted: (result.events || []).filter((e) => e.status === 'verified')
      .map((e) => ({ organizationName: e.claim.organizationName, city: e.claim.city, eventDate: e.claim.eventDate })),
    investigate: (result.events || []).filter((e) => e.status === 'needs_investigation')
      .map((e) => e.reasons.map((r) => r.code)),
    degraded: result.status === 'degraded', reason: result.reason || null,
  };
}

function replayCaptured(artifact, { verify = verifyReading } = {}) {
  const pages = [...CASES, ...PROBES];
  if (!artifact || !Array.isArray(artifact.raw) || artifact.raw.length !== pages.length) {
    throw new Error('captured_run_requires_all_41_readings');
  }
  if (artifact.calls !== pages.length || artifact.model !== 'claude-sonnet-5-5') {
    throw new Error('captured_run_identity_mismatch');
  }
  const byId = new Map(artifact.raw.map((r) => [r.page, r]));
  if (byId.size !== pages.length || pages.some((p) => !byId.has(p.id))) throw new Error('captured_run_page_mismatch');

  const rows = [];
  const probeRows = [];
  const cases = [];
  for (const page of pages) {
    const captured = byId.get(page.id);
    if (captured.status !== 'read' || !captured.reading) throw new Error(`captured_reading_missing:${page.id}`);
    const reading = validateReading(captured.reading);
    const replay = verify(reading, page.pageText, { now: NOW });
    const current = { status: 'read', reading, events: replay.events };
    const original = { status: captured.status, reason: captured.reason, reading, events: captured.events };
    if (CASES.includes(page)) rows.push({ caseId: page.id, case: page, out: outFor(current) });
    else probeRows.push(assessProbe(page, current));
    cases.push({ id: page.id, truth: page.truth || null,
      original: { events: (captured.events || []).map((e) => ({ status: e.status, reasons: e.reasons.map((r) => r.code), claim: e.claim })) },
      replay: { events: replay.events.map((e) => ({ status: e.status, reasons: e.reasons.map((r) => r.code), claim: e.claim })) },
      originalProbe: CASES.includes(page) ? null : assessProbe(page, original).outcome,
      replayProbe: CASES.includes(page) ? null : assessProbe(page, current).outcome });
  }
  const live = score(rows);
  const deterministic = score(CASES.map((c) => ({ caseId: c.id, case: c, out: runDeterministic(c) })));
  const probes = summarizeProbes(probeRows);
  const acceptance = evaluateAcceptance({ live, deterministic, rows, probes, spend: artifact.spend,
    servedModelMismatches: 0, aborted: artifact.aborted, pagesPlanned: pages.length, pagesRead: pages.length });
  // Reference audit only: n07's source explicitly says Northgate opened a new
  // plant, although the original negative label describes the closing Lumen.
  // Preserve the published corpus and captured scores unchanged. Show the
  // effect of correcting that single label separately from verifier changes.
  const correctedTruth = [{ buyer: 'Northgate Plastics', city: 'Londonderry', eventDate: '2026-12-01', category: 'opening_or_expansion' }];
  const auditedRows = rows.map((row) => row.caseId === 'n07_wrong_party_in_sentence'
    ? { ...row, case: { ...row.case, truth: correctedTruth } } : row);
  const auditedDeterministic = score(CASES.map((c) => ({ caseId: c.id,
    case: c.id === 'n07_wrong_party_in_sentence' ? { ...c, truth: correctedTruth } : c,
    out: runDeterministic(c) })));
  const auditedLive = score(auditedRows);
  const auditedAcceptance = evaluateAcceptance({ live: auditedLive, deterministic: auditedDeterministic,
    rows: auditedRows, probes, spend: artifact.spend, servedModelMismatches: 0,
    aborted: artifact.aborted, pagesPlanned: pages.length, pagesRead: pages.length });
  return { baseline: { live: artifact.liveReader, probes: artifact.ownershipProbes.summary,
    acceptance: artifact.acceptance, spend: artifact.spend }, replay: { live, probes, acceptance },
    auditedReference: { correction: 'n07: Northgate opening is positive; Lumen closing remains negative',
      live: auditedLive, deterministic: auditedDeterministic, acceptance: auditedAcceptance }, cases };
}

module.exports = { replayCaptured };
