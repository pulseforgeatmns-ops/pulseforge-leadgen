'use strict';

/**
 * SPEC-PENNY-GADS-007 — Search-term intent classification for Anchor.
 * Recommendations only — never mutates Google Ads negatives.
 */

const SPEC = 'SPEC-PENNY-GADS-007';

const INTENT = Object.freeze({
  COMMERCIAL_CLEANING: 'COMMERCIAL_CLEANING',
  OFFICE_CLEANING: 'OFFICE_CLEANING',
  JANITORIAL: 'JANITORIAL',
  MOVE_OUT: 'MOVE_OUT',
  MOVE_IN: 'MOVE_IN',
  DEEP_CLEAN: 'DEEP_CLEAN',
  RESIDENTIAL_GENERAL: 'RESIDENTIAL_GENERAL',
  MAID: 'MAID',
  CARPET_ONLY: 'CARPET_ONLY',
  UPHOLSTERY: 'UPHOLSTERY',
  APPLIANCE_ONLY: 'APPLIANCE_ONLY',
  DIY_INFORMATIONAL: 'DIY_INFORMATIONAL',
  EMPLOYMENT: 'EMPLOYMENT',
  IRRELEVANT: 'IRRELEVANT',
  UNKNOWN: 'UNKNOWN',
});

const RELEVANCE = Object.freeze({
  HIGH: 'HIGH',
  PARTIAL: 'PARTIAL',
  MISALIGNED: 'MISALIGNED',
  IRRELEVANT: 'IRRELEVANT',
  UNKNOWN: 'UNKNOWN',
});

/** Ordered rules — first match wins. Patterns are deterministic word-boundary checks. */
const INTENT_RULES = Object.freeze([
  {
    intent: INTENT.EMPLOYMENT,
    relevance: RELEVANCE.IRRELEVANT,
    patterns: [/\b(job|jobs|hiring|career|careers|salary|indeed|glassdoor|apply now|employment)\b/i],
    reason: 'Employment/job-seeking language',
    negativeCandidate: true,
  },
  {
    intent: INTENT.DIY_INFORMATIONAL,
    relevance: RELEVANCE.IRRELEVANT,
    patterns: [/\b(how to|diy|do it yourself|clean yourself|tutorial)\b/i],
    reason: 'DIY / informational intent',
    negativeCandidate: true,
  },
  {
    intent: INTENT.APPLIANCE_ONLY,
    relevance: RELEVANCE.IRRELEVANT,
    patterns: [/\b(oven cleaning|fridge cleaning|appliance cleaning|refrigerator cleaning)\b/i],
    reason: 'Appliance-only service request',
    negativeCandidate: true,
  },
  {
    intent: INTENT.CARPET_ONLY,
    relevance: RELEVANCE.PARTIAL,
    patterns: [/\bcarpet cleaning\b/i, /\bcarpet cleaner\b/i],
    reason: 'Carpet-only service language',
    negativeCandidate: false,
  },
  {
    intent: INTENT.UPHOLSTERY,
    relevance: RELEVANCE.PARTIAL,
    patterns: [/\bupholstery\b/i],
    reason: 'Upholstery cleaning language',
    negativeCandidate: false,
  },
  {
    intent: INTENT.JANITORIAL,
    relevance: RELEVANCE.HIGH,
    patterns: [/\bjanitorial\b/i, /\bjanitor\b/i],
    reason: 'Janitorial commercial language',
    negativeCandidate: false,
  },
  {
    intent: INTENT.OFFICE_CLEANING,
    relevance: RELEVANCE.HIGH,
    patterns: [/\boffice cleaning\b/i, /\boffice cleaner\b/i],
    reason: 'Office cleaning commercial language',
    negativeCandidate: false,
  },
  {
    intent: INTENT.COMMERCIAL_CLEANING,
    relevance: RELEVANCE.HIGH,
    patterns: [/\bcommercial cleaning\b/i, /\bfacility cleaning\b/i, /\bbuilding cleaning\b/i, /\bbusiness cleaning\b/i],
    reason: 'Commercial facility cleaning language',
    negativeCandidate: false,
  },
  {
    intent: INTENT.MOVE_OUT,
    relevance: RELEVANCE.MISALIGNED,
    patterns: [/\bmove[\s-]?out\b/i, /\bmoving out cleaning\b/i],
    reason: 'Move-out residential language',
    negativeCandidate: false,
  },
  {
    intent: INTENT.MOVE_IN,
    relevance: RELEVANCE.MISALIGNED,
    patterns: [/\bmove[\s-]?in\b/i, /\bmoving in cleaning\b/i],
    reason: 'Move-in residential language',
    negativeCandidate: false,
  },
  {
    intent: INTENT.DEEP_CLEAN,
    relevance: RELEVANCE.PARTIAL,
    patterns: [/\bdeep clean(?:ing)?\b/i],
    reason: 'Deep clean language (ambiguous commercial/residential)',
    negativeCandidate: false,
  },
  {
    intent: INTENT.MAID,
    relevance: RELEVANCE.MISALIGNED,
    patterns: [/\bmaid\b/i, /\bhousekeeper\b/i, /\bhousekeeping\b/i],
    reason: 'Maid/housekeeping residential language',
    negativeCandidate: false,
  },
  {
    intent: INTENT.RESIDENTIAL_GENERAL,
    relevance: RELEVANCE.MISALIGNED,
    patterns: [/\bhouse cleaning\b/i, /\bhome cleaning\b/i, /\bresidential cleaning\b/i, /\bapartment cleaning\b/i],
    reason: 'Residential house-cleaning language',
    negativeCandidate: false,
  },
  {
    intent: INTENT.IRRELEVANT,
    relevance: RELEVANCE.IRRELEVANT,
    patterns: [/\b(car wash|dry clean|pressure wash|window tint)\b/i],
    reason: 'Clearly unrelated service category',
    negativeCandidate: true,
  },
]);

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function asNumber(value) {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function classifySearchTermIntent(term) {
  const text = asText(term);
  if (!text) {
    return {
      intent: INTENT.UNKNOWN,
      relevance: RELEVANCE.UNKNOWN,
      reason: 'Empty search term',
      matchedPattern: null,
      negativeKeywordCandidate: false,
    };
  }
  for (const rule of INTENT_RULES) {
    for (const pattern of rule.patterns) {
      if (pattern.test(text)) {
        return {
          intent: rule.intent,
          relevance: rule.relevance,
          reason: rule.reason,
          matchedPattern: String(pattern),
          negativeKeywordCandidate: rule.negativeCandidate === true
            && (rule.relevance === RELEVANCE.IRRELEVANT || rule.relevance === RELEVANCE.MISALIGNED),
        };
      }
    }
  }
  return {
    intent: INTENT.UNKNOWN,
    relevance: RELEVANCE.UNKNOWN,
    reason: 'No deterministic intent rule matched',
    matchedPattern: null,
    negativeKeywordCandidate: false,
  };
}

function buildSearchTermIntentDiagnosis(input = {}) {
  const searchTerms = Array.isArray(input.searchTerms) ? input.searchTerms : [];
  const rows = searchTerms.map((row) => {
    const classification = classifySearchTermIntent(row.searchTerm);
    const spend = asNumber(row.spend) || 0;
    const clicks = asNumber(row.clicks) || 0;
    // Negative candidate requires some spend or click evidence — not a single-impression curiosity.
    const negativeKeywordCandidate = classification.negativeKeywordCandidate
      && (clicks >= 2 || spend >= 10);

    return {
      term: row.searchTerm || null,
      campaignId: row.campaignId || null,
      campaign: row.campaignName || null,
      keyword: row.keywordText || null,
      impressions: asNumber(row.impressions),
      clicks,
      spend: asNumber(row.spend),
      conversions: row.platformConversions ?? null,
      intent: classification.intent,
      relevance: classification.relevance,
      reason: classification.reason,
      evidence: {
        matchedPattern: classification.matchedPattern,
        kind: classification.matchedPattern ? 'DETERMINISTIC_RULE' : 'NO_MATCH',
      },
      negativeKeywordCandidate,
      recommendationOnly: true,
    };
  });

  const byIntent = {};
  for (const row of rows) {
    if (!byIntent[row.intent]) {
      byIntent[row.intent] = { intent: row.intent, terms: 0, clicks: 0, spend: 0 };
    }
    byIntent[row.intent].terms += 1;
    byIntent[row.intent].clicks += row.clicks || 0;
    byIntent[row.intent].spend += row.spend || 0;
  }

  const negativeCandidates = rows.filter((row) => row.negativeKeywordCandidate);

  return {
    spec: SPEC,
    kind: 'search_term_intent_diagnosis',
    terms: rows,
    byIntent: Object.values(byIntent),
    negativeKeywordCandidates: negativeCandidates.map((row) => ({
      term: row.term,
      campaign: row.campaign,
      campaignId: row.campaignId,
      intent: row.intent,
      relevance: row.relevance,
      spend: row.spend,
      clicks: row.clicks,
      reason: row.reason,
      mutationAllowed: false,
      requiresOperatorApproval: true,
    })),
    rules: {
      negativeKeywordsAreRecommendationsOnly: true,
      noGoogleAdsMutation: true,
    },
  };
}

module.exports = {
  SPEC,
  INTENT,
  RELEVANCE,
  INTENT_RULES,
  classifySearchTermIntent,
  buildSearchTermIntentDiagnosis,
};
