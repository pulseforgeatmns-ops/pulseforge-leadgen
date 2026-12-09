'use strict';

const { THRESHOLDS } = require('./acceptance');
const norm = value => String(value || '').normalize('NFKC').trim().toLowerCase().replace(/\s+/g, ' ');
const ratio = (n, d) => d ? n / d : null;
const eventKey = event => [event.category, event.organizationName, event.city, event.eventDate].map(norm).join('|');
const admissionKey = event => eventKey(event);
const readerRole = role => ({ operator: 'facility_owner_or_operator', tenant: 'tenant_or_occupant',
  contractor: 'contractor_or_vendor' })[role] || role;

function score(rows, reference) {
  const labels = new Map(reference.cases.map(row => [row.id, row]));
  const event = { truth: 0, detected: 0, extra: 0, baselineDetected: 0,
    attributionCorrect: 0, dateCorrect: 0, geographyCorrect: 0 };
  const commercial = { roleCases: 0, roleCorrect: 0, buyerCases: 0, buyerCorrect: 0,
    buyerClaimsEvaluated: 0, unsupportedBuyerClaims: 0, criticalOwnershipErrors: 0 };
  const canonical = { qualified: 0, held: 0, rejected: 0, duplicate: 0,
    sourceInsufficient: 0, falseAdmissions: 0, dispositionCorrect: 0, dispositionCases: 0 };
  let degraded = 0;
  for (const row of rows) {
    const label = labels.get(row.id);
    if (!label) throw new Error(`unknown_reference_case:${row.id}`);
    const truth = label.events || []; // Supported events remain positives even when held.
    const predictions = row.verified || [];
    const used = new Set();
    event.truth += truth.length;
    if (row.status === 'degraded') degraded++;
    for (const claim of predictions) {
      const i = truth.findIndex((expected, index) => !used.has(index) && expected.category === claim.category);
      if (i < 0) { event.extra++; continue; }
      used.add(i);
      event.detected++;
      const expected = truth[i];
      if (norm(claim.organizationName) === norm(expected.organizationName)) event.attributionCorrect++;
      if (claim.eventDate === expected.eventDate) event.dateCorrect++;
      if (norm(claim.city) === norm(expected.city)) event.geographyCorrect++;
      if (expected.actorRole) {
        commercial.roleCases++;
        if (claim.role === readerRole(expected.actorRole)) commercial.roleCorrect++;
      }
    }
    for (const buyerClaim of row.buyerClaims || []) {
      commercial.buyerClaimsEvaluated++;
      if (label.purchasingDecisionMaker?.certainty !== 'confirmed'
        || norm(buyerClaim.organizationName) !== norm(label.purchasingDecisionMaker.organizationName))
        commercial.unsupportedBuyerClaims++;
    }
    const baselineUsed = new Set();
    for (const claim of row.deterministic || []) {
      const i = truth.findIndex((expected, index) => !baselineUsed.has(index)
        && eventKey(expected) === eventKey(claim));
      if (i >= 0) { baselineUsed.add(i); event.baselineDetected++; }
    }
    if (label.purchasingDecisionMaker?.certainty === 'confirmed') {
      commercial.buyerCases++;
      if (predictions.some(claim => norm(claim.organizationName) === norm(label.purchasingDecisionMaker.organizationName)
        && claim.role === readerRole(label.purchasingDecisionMaker.role))) commercial.buyerCorrect++;
    }
    const admitted = row.admitted || []; // Only a real canonical allocation receipt can populate this.
    for (const claim of admitted) {
      const matches = label.expectedDisposition === 'qualified'
        && truth.some(expected => admissionKey(expected) === admissionKey(claim));
      if (!matches) canonical.falseAdmissions++;
      if (label.purchasingDecisionMaker?.certainty !== 'confirmed'
        || norm(claim.organizationName) !== norm(label.purchasingDecisionMaker.organizationName)
        || claim.role !== readerRole(label.purchasingDecisionMaker.role)) commercial.criticalOwnershipErrors++;
    }
    const disposition = row.canonicalDisposition || (predictions.length ? 'hold' : 'reject');
    if (!['qualified', 'hold', 'reject', 'duplicate', 'source_insufficient'].includes(disposition))
      throw new Error(`bad_canonical_disposition:${disposition}`);
    canonical[({ hold: 'held', reject: 'rejected', source_insufficient: 'sourceInsufficient' })[disposition]
      || disposition]++;
    canonical.dispositionCases++;
    if (disposition === label.expectedDisposition) canonical.dispositionCorrect++;
  }
  const recall = ratio(event.detected, event.truth);
  const deterministicRecall = ratio(event.baselineDetected, event.truth);
  const metrics = {
    pages: rows.length, eventIntelligence: { ...event, recall, precision: ratio(event.detected, event.detected + event.extra),
      detectionAccuracy: ratio(event.detected + rows.filter(row => !(row.verified || []).length
        && !(labels.get(row.id).events || []).length).length, event.truth + rows.filter(row => !(labels.get(row.id).events || []).length).length),
      deterministicRecall, recallImprovement: recall == null || deterministicRecall == null ? null : recall - deterministicRecall,
      attributionAccuracy: ratio(event.attributionCorrect, event.detected), dateAccuracy: ratio(event.dateCorrect, event.detected),
      geographyAccuracy: ratio(event.geographyCorrect, event.detected) },
    commercialResponsibility: { ...commercial, roleAccuracy: ratio(commercial.roleCorrect, commercial.roleCases),
      correctBuyerRate: ratio(commercial.buyerCorrect, commercial.buyerCases) },
    canonicalQualification: canonical, degradedRate: ratio(degraded, rows.length),
  };
  const gates = { complete: rows.length === 24,
    recall: recall != null && recall >= THRESHOLDS.minRecall,
    improvement: metrics.eventIntelligence.recallImprovement != null
      && metrics.eventIntelligence.recallImprovement >= THRESHOLDS.minRecallMarginOverDeterministic,
    attribution: metrics.eventIntelligence.attributionAccuracy != null
      && metrics.eventIntelligence.attributionAccuracy >= THRESHOLDS.minAttributionAccuracy,
    buyer: metrics.commercialResponsibility.correctBuyerRate != null
      && metrics.commercialResponsibility.correctBuyerRate >= THRESHOLDS.minProbeCorrectBuyerRate,
    falseAdmissions: canonical.falseAdmissions === THRESHOLDS.corpusFalseAdmissions,
    criticalOwnershipErrors: commercial.criticalOwnershipErrors === THRESHOLDS.probeCritical,
    degraded: metrics.degradedRate != null && metrics.degradedRate <= THRESHOLDS.maxDegradedRate };
  return { metrics, gates, verdict: Object.values(gates).every(Boolean) ? 'PASS' : 'FAIL',
    scope: 'diagnostic_field_intelligence_only', productionAcceptance: false,
    metricDefinitions: 'field-scoring-v2-three-layer' };
}

module.exports = { score };
