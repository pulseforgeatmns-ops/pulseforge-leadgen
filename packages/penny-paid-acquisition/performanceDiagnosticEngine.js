'use strict';

/**
 * SPEC-PENNY-GADS-007 — Deterministic performance diagnostic engine.
 * Separates OBSERVED / DERIVED / INFERRED. Sample-size disciplined.
 */

const SPEC = 'SPEC-PENNY-GADS-007';

const EVIDENCE_KIND = Object.freeze({
  OBSERVED: 'OBSERVED',
  DERIVED: 'DERIVED',
  INFERRED: 'INFERRED',
});

const SEVERITY = Object.freeze({
  INFO: 'INFO',
  WATCH: 'WATCH',
  ATTENTION: 'ATTENTION',
  CRITICAL: 'CRITICAL',
});

const DIAGNOSIS_CODE = Object.freeze({
  HEALTHY_TRAFFIC_VOLUME: 'HEALTHY_TRAFFIC_VOLUME',
  LOW_TRAFFIC_VOLUME: 'LOW_TRAFFIC_VOLUME',
  STRONG_CTR: 'STRONG_CTR',
  WEAK_CTR: 'WEAK_CTR',
  EXPENSIVE_CLICKS: 'EXPENSIVE_CLICKS',
  ADS_TRAFFIC_WITHOUT_LEADS: 'ADS_TRAFFIC_WITHOUT_LEADS',
  ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS: 'ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS',
  HIGH_CPL: 'HIGH_CPL',
  LEAD_VOLUME_PRESENT: 'LEAD_VOLUME_PRESENT',
  SEARCH_TERM_INTENT_MISMATCH: 'SEARCH_TERM_INTENT_MISMATCH',
  SEARCH_TERM_WASTE_OBSERVED: 'SEARCH_TERM_WASTE_OBSERVED',
  LEAD_QUALITY_MISMATCH: 'LEAD_QUALITY_MISMATCH',
  LEAD_QUALITY_UNKNOWN: 'LEAD_QUALITY_UNKNOWN',
  QUALIFICATION_DROPOFF: 'QUALIFICATION_DROPOFF',
  QUALIFICATION_PIPELINE_STALLED: 'QUALIFICATION_PIPELINE_STALLED',
  OPPORTUNITY_CONVERSION_WEAK: 'OPPORTUNITY_CONVERSION_WEAK',
  NO_ATTRIBUTED_WON_CUSTOMERS_YET: 'NO_ATTRIBUTED_WON_CUSTOMERS_YET',
  ATTRIBUTED_REVENUE_KNOWN_ZERO: 'ATTRIBUTED_REVENUE_KNOWN_ZERO',
  DOWNSTREAM_REVENUE_LINKAGE_CAPABLE: 'DOWNSTREAM_REVENUE_LINKAGE_CAPABLE',
  INSUFFICIENT_SAMPLE_SIZE: 'INSUFFICIENT_SAMPLE_SIZE',
});

function diagnosis({
  code,
  severity,
  confidence,
  evidenceKind,
  evidence,
  metrics = {},
  sampleSize = {},
  explanation,
  recommendedAction = null,
  affectedObjects = [],
}) {
  return {
    type: 'penny_diagnosis',
    code,
    severity,
    confidence,
    evidenceKind,
    evidence: Array.isArray(evidence) ? evidence : [evidence].filter(Boolean),
    metrics,
    sampleSize,
    explanation,
    recommendedAction,
    affectedObjects,
  };
}

function buildSampleSizeMetadata(input = {}) {
  const platform = input.platform || {};
  const aggregates = input.attributionAggregates || {};
  const searchTerms = input.searchTermDiagnosis?.terms || [];
  const window = platform.observationWindow || input.observationWindow || {};
  return {
    leads: aggregates.attributedLeads ?? null,
    clicks: platform.aggregates?.clicks ?? null,
    searchTerms: searchTerms.length,
    days: window.days ?? null,
    windowStart: window.start || null,
    windowEnd: window.end || null,
  };
}

function confidenceFromSample(sampleSize, base) {
  const leads = sampleSize.leads || 0;
  if (leads < 10) return Math.min(base, 0.45);
  if (leads < 30) return Math.min(base, 0.65);
  return base;
}

/**
 * Produce diagnoses from funnel / campaign / keyword / search-term / lead-quality inputs.
 */
function buildPerformanceDiagnoses(input = {}) {
  const funnel = input.funnel || {};
  const platform = input.platform || {};
  const attributionAggregates = input.attributionAggregates || {};
  const searchTermDiagnosis = input.searchTermDiagnosis || {};
  const leadQuality = input.leadQualityDiagnosis || {};
  const sampleSize = buildSampleSizeMetadata(input);
  const diagnoses = [];

  const spend = platform.aggregates?.spend;
  const clicks = platform.aggregates?.clicks;
  const impressions = platform.aggregates?.impressions;
  const attributedLeads = attributionAggregates.attributedLeads;
  const qualified = attributionAggregates.attributedQualifiedOpportunities;
  const won = attributionAggregates.attributedWonBooked;
  const ctr = funnel.rates?.impressionToClick?.value;
  const cpc = funnel.costs?.costPerClick?.value;
  const cpl = funnel.costs?.costPerAttributedLead?.value;

  if ((sampleSize.leads != null && sampleSize.leads < 20)
    || (sampleSize.clicks != null && sampleSize.clicks < 50)) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.INSUFFICIENT_SAMPLE_SIZE,
      severity: SEVERITY.INFO,
      confidence: 0.9,
      evidenceKind: EVIDENCE_KIND.OBSERVED,
      evidence: [`leads=${sampleSize.leads}`, `clicks=${sampleSize.clicks}`, `days=${sampleSize.days}`],
      metrics: { leads: sampleSize.leads, clicks: sampleSize.clicks },
      sampleSize,
      explanation: 'Sample size is small; conversion conclusions must remain low-confidence observations, not certainty.',
      recommendedAction: 'Collect more attributed lead volume before major budget/targeting changes',
    }));
  }

  if (clicks != null && clicks >= 100) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.HEALTHY_TRAFFIC_VOLUME,
      severity: SEVERITY.INFO,
      confidence: 0.8,
      evidenceKind: EVIDENCE_KIND.OBSERVED,
      evidence: [`clicks=${clicks}`, `impressions=${impressions}`],
      metrics: { clicks, impressions },
      sampleSize,
      explanation: 'Observation window contains meaningful click volume.',
    }));
  } else if (clicks != null && clicks < 30 && (spend || 0) > 0) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.LOW_TRAFFIC_VOLUME,
      severity: SEVERITY.WATCH,
      confidence: 0.75,
      evidenceKind: EVIDENCE_KIND.OBSERVED,
      evidence: [`clicks=${clicks}`, `spend=${spend}`],
      metrics: { clicks, spend },
      sampleSize,
      explanation: 'Click volume is low relative to an active spend window.',
      recommendedAction: 'Inspect bid/budget/impression share before concluding creative failure',
    }));
  }

  if (ctr != null && impressions >= 200) {
    if (ctr >= 0.05) {
      diagnoses.push(diagnosis({
        code: DIAGNOSIS_CODE.STRONG_CTR,
        severity: SEVERITY.INFO,
        confidence: 0.7,
        evidenceKind: EVIDENCE_KIND.DERIVED,
        evidence: [`ctr=${ctr}`],
        metrics: { ctr, impressions, clicks },
        sampleSize,
        explanation: 'CTR is relatively strong for Search traffic in this window.',
      }));
    } else if (ctr < 0.02) {
      diagnoses.push(diagnosis({
        code: DIAGNOSIS_CODE.WEAK_CTR,
        severity: SEVERITY.ATTENTION,
        confidence: 0.7,
        evidenceKind: EVIDENCE_KIND.DERIVED,
        evidence: [`ctr=${ctr}`],
        metrics: { ctr, impressions, clicks },
        sampleSize,
        explanation: 'CTR is weak; ad relevance or query match may be underperforming.',
        recommendedAction: 'Inspect search terms, ad copy, and keyword match types',
      }));
    }
  }

  if (cpc != null && cpc >= 8 && (clicks || 0) >= 20) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.EXPENSIVE_CLICKS,
      severity: SEVERITY.WATCH,
      confidence: 0.7,
      evidenceKind: EVIDENCE_KIND.DERIVED,
      evidence: [`cpc=${cpc}`],
      metrics: { cpc, clicks, spend },
      sampleSize,
      explanation: 'Average CPC is elevated for this observation window.',
      recommendedAction: 'Review bid strategy and expensive keywords',
    }));
  }

  if ((clicks || 0) > 0 && attributedLeads === 0) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.ADS_TRAFFIC_WITHOUT_LEADS,
      severity: SEVERITY.CRITICAL,
      confidence: 0.85,
      evidenceKind: EVIDENCE_KIND.OBSERVED,
      evidence: [`clicks=${clicks}`, 'attributedLeads=0'],
      metrics: { clicks, attributedLeads },
      sampleSize,
      explanation: 'Paid clicks exist but no Google-attributed first-party leads were observed.',
      recommendedAction: 'Inspect landing page conversion path and attribution capture',
    }));
  } else if ((attributedLeads || 0) > 0) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS,
      severity: SEVERITY.INFO,
      confidence: 0.85,
      evidenceKind: EVIDENCE_KIND.OBSERVED,
      evidence: [`attributedLeads=${attributedLeads}`],
      metrics: { attributedLeads, clicks },
      sampleSize,
      explanation: 'Google Ads traffic is producing first-party attributed leads.',
    }));
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.LEAD_VOLUME_PRESENT,
      severity: SEVERITY.INFO,
      confidence: 0.85,
      evidenceKind: EVIDENCE_KIND.OBSERVED,
      evidence: [`attributedLeads=${attributedLeads}`],
      metrics: { attributedLeads },
      sampleSize,
      explanation: 'Attributed lead volume is present in the window.',
    }));
  }

  if (cpl != null && cpl >= 100 && (attributedLeads || 0) >= 3) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.HIGH_CPL,
      severity: SEVERITY.ATTENTION,
      confidence: confidenceFromSample(sampleSize, 0.75),
      evidenceKind: EVIDENCE_KIND.DERIVED,
      evidence: [`cpl=${cpl}`, `attributedLeads=${attributedLeads}`],
      metrics: { cpl, spend, attributedLeads },
      sampleSize,
      explanation: 'Cost per attributed lead is high for the observed sample.',
      recommendedAction: 'Inspect wasteful search terms and keyword spend before scaling budget',
    }));
  }

  const negativeCandidates = searchTermDiagnosis.negativeKeywordCandidates || [];
  const misalignedTerms = (searchTermDiagnosis.terms || []).filter((row) => (
    row.relevance === 'MISALIGNED' || row.relevance === 'IRRELEVANT'
  ));
  const misalignedSpend = misalignedTerms.reduce((sum, row) => sum + (row.spend || 0), 0);
  if (negativeCandidates.length > 0) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.SEARCH_TERM_WASTE_OBSERVED,
      severity: SEVERITY.ATTENTION,
      confidence: 0.8,
      evidenceKind: EVIDENCE_KIND.OBSERVED,
      evidence: negativeCandidates.slice(0, 5).map((row) => `${row.term} (${row.intent})`),
      metrics: { negativeCandidateCount: negativeCandidates.length },
      sampleSize,
      explanation: 'Search terms with irrelevant intent and spend/click evidence were observed.',
      recommendedAction: 'Review negative-keyword recommendations (operator approval required; no auto-mutate)',
      affectedObjects: negativeCandidates.slice(0, 10).map((row) => ({
        type: 'search_term',
        term: row.term,
        campaignId: row.campaignId,
      })),
    }));
  }
  if (misalignedSpend > 0 && (spend || 0) > 0 && misalignedSpend / spend >= 0.15) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.SEARCH_TERM_INTENT_MISMATCH,
      severity: SEVERITY.ATTENTION,
      confidence: confidenceFromSample(sampleSize, 0.7),
      evidenceKind: EVIDENCE_KIND.DERIVED,
      evidence: [`misalignedSpend=${misalignedSpend}`, `totalSpend=${spend}`],
      metrics: { misalignedSpend, spend },
      sampleSize,
      explanation: 'A material share of search-term spend appears misaligned to commercial cleaning intent.',
      recommendedAction: 'Inspect residential/employment/DIY query leakage',
    }));
  }

  const aggregates = leadQuality.aggregates || {};
  const googleLeadCount = aggregates.googleAttributedLeads || 0;
  if (googleLeadCount > 0) {
    if ((aggregates.residentialCount || 0) / googleLeadCount >= 0.5) {
      diagnoses.push(diagnosis({
        code: DIAGNOSIS_CODE.LEAD_QUALITY_MISMATCH,
        severity: SEVERITY.ATTENTION,
        confidence: confidenceFromSample(sampleSize, 0.75),
        evidenceKind: EVIDENCE_KIND.OBSERVED,
        evidence: [
          `residential=${aggregates.residentialCount}`,
          `commercial=${aggregates.commercialCount}`,
          `leads=${googleLeadCount}`,
        ],
        metrics: {
          residentialCount: aggregates.residentialCount,
          commercialCount: aggregates.commercialCount,
        },
        sampleSize,
        explanation: 'Majority of Google-attributed leads are residential space types while Anchor ICP is commercial facility cleaning.',
        recommendedAction: 'Inspect campaign messaging/keywords for residential leakage; do not conclude Ads cannot produce customers from this sample alone',
      }));
    }
    const unknownQuality = (aggregates.qualityCounts?.UNKNOWN || 0);
    if (unknownQuality / googleLeadCount >= 0.5) {
      diagnoses.push(diagnosis({
        code: DIAGNOSIS_CODE.LEAD_QUALITY_UNKNOWN,
        severity: SEVERITY.WATCH,
        confidence: 0.7,
        evidenceKind: EVIDENCE_KIND.OBSERVED,
        evidence: [`unknownQuality=${unknownQuality}`],
        metrics: { unknownQuality, googleLeadCount },
        sampleSize,
        explanation: 'Lead quality fields are frequently absent; avoid inventing disqualification.',
        recommendedAction: 'Improve walkthrough space_type/city completeness on intake',
      }));
    }

    const dropOff = aggregates.dropOffCounts || {};
    const pending = dropOff.QUALIFICATION_PENDING || 0;
    const neverEntered = dropOff.NEVER_ENTERED_QUALIFICATION || 0;
    const rejected = dropOff.AFFIRMATIVELY_REJECTED || 0;
    if (neverEntered + pending >= Math.ceil(googleLeadCount * 0.5) && (qualified || 0) === 0) {
      diagnoses.push(diagnosis({
        code: DIAGNOSIS_CODE.QUALIFICATION_DROPOFF,
        severity: SEVERITY.CRITICAL,
        confidence: confidenceFromSample(sampleSize, 0.85),
        evidenceKind: EVIDENCE_KIND.OBSERVED,
        evidence: [
          `attributedLeads=${googleLeadCount}`,
          `qualified=${qualified || 0}`,
          `neverEntered=${neverEntered}`,
          `pending=${pending}`,
          `rejected=${rejected}`,
        ],
        metrics: { googleLeadCount, qualified, neverEntered, pending, rejected },
        sampleSize,
        explanation: `${googleLeadCount} attributed lead(s) produced ${qualified || 0} qualified opportunities; drop-off concentrates in pending/never-entered qualification states.`,
        recommendedAction: 'Investigate qualification workflow progression before changing Google Ads',
      }));
    }
    if (pending >= Math.ceil(googleLeadCount * 0.4) && googleLeadCount >= 3) {
      diagnoses.push(diagnosis({
        code: DIAGNOSIS_CODE.QUALIFICATION_PIPELINE_STALLED,
        severity: SEVERITY.ATTENTION,
        confidence: confidenceFromSample(sampleSize, 0.8),
        evidenceKind: EVIDENCE_KIND.OBSERVED,
        evidence: [`pending=${pending}`, `leads=${googleLeadCount}`],
        metrics: { pending, googleLeadCount },
        sampleSize,
        explanation: 'A large share of attributed leads remain in pending qualification review.',
        recommendedAction: 'Inspect operator qualification queue and SLA',
      }));
    }
  }

  if ((attributedLeads || 0) >= 3 && (qualified || 0) === 0) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.OPPORTUNITY_CONVERSION_WEAK,
      severity: SEVERITY.ATTENTION,
      confidence: confidenceFromSample(sampleSize, 0.7),
      evidenceKind: EVIDENCE_KIND.DERIVED,
      evidence: [`attributedLeads=${attributedLeads}`, `qualified=${qualified || 0}`],
      metrics: { attributedLeads, qualified },
      sampleSize,
      explanation: 'Attributed leads exist but none converted to qualified opportunities in this window.',
      recommendedAction: 'Separate traffic waste from qualification stall using lead-quality and drop-off evidence',
    }));
  }

  if ((attributedLeads || 0) > 0 && (won || 0) === 0) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.NO_ATTRIBUTED_WON_CUSTOMERS_YET,
      severity: SEVERITY.INFO,
      confidence: 0.9,
      evidenceKind: EVIDENCE_KIND.OBSERVED,
      evidence: [`wonBooked=${won || 0}`, `attributedLeads=${attributedLeads}`],
      metrics: { won, attributedLeads },
      sampleSize,
      explanation: 'Observed fact: no Google-attributed won/booked customers yet. This does not prove Ads cannot produce customers.',
    }));
  }

  if (
    attributionAggregates.attributedRevenueCoverage === 'COMPLETE'
    && (attributionAggregates.attributedRevenueCents || 0) === 0
    && (attributedLeads || 0) > 0
  ) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.ATTRIBUTED_REVENUE_KNOWN_ZERO,
      severity: SEVERITY.INFO,
      confidence: 0.9,
      evidenceKind: EVIDENCE_KIND.OBSERVED,
      evidence: ['attributedRevenueCents=0', 'coverage=COMPLETE'],
      metrics: {
        attributedRevenueCents: attributionAggregates.attributedRevenueCents,
        roas: attributionAggregates.roas,
      },
      sampleSize,
      explanation: 'Attributed revenue is known-zero (not unknown) for Google leads with complete coverage.',
    }));
  }

  if (input.linkageCapable !== false) {
    diagnoses.push(diagnosis({
      code: DIAGNOSIS_CODE.DOWNSTREAM_REVENUE_LINKAGE_CAPABLE,
      severity: SEVERITY.INFO,
      confidence: 0.95,
      evidenceKind: EVIDENCE_KIND.OBSERVED,
      evidence: ['Gate 006 deterministic lifecycle traversal available'],
      metrics: {},
      sampleSize,
      explanation: 'Downstream attribution architecture is capable; performance diagnosis can rely on known-zero vs unknown semantics.',
    }));
  }

  return {
    spec: SPEC,
    diagnoses,
    sampleSize,
    evidenceKinds: EVIDENCE_KIND,
  };
}

module.exports = {
  SPEC,
  EVIDENCE_KIND,
  SEVERITY,
  DIAGNOSIS_CODE,
  diagnosis,
  buildSampleSizeMetadata,
  buildPerformanceDiagnoses,
};
