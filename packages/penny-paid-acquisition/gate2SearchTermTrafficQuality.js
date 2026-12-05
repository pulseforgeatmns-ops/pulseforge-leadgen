'use strict';

/**
 * SPEC-PENNY-GADS-005 Gate 2 — Read-only search-term spend classification (operator summary).
 */

const SPEC = 'SPEC-PENNY-GADS-005';

const CATEGORY = Object.freeze({
  HIGH_INTENT_SERVICE: 'high_intent_service',
  INFORMATIONAL_RESEARCH: 'informational_research',
  UNSUPPORTED_SERVICE: 'unsupported_service',
  COMPETITOR_BUSINESS_NAME: 'competitor_business_name',
  QUESTIONABLE_AMBIGUOUS: 'questionable_ambiguous',
  UNKNOWN_UNCLASSIFIED: 'unknown_unclassified',
});

/** Phrase/exact negatives known added during the observation window (operator supplied). */
const KNOWN_HISTORICAL_NEGATIVES = Object.freeze({
  phrase: [
    'basement cleaning services',
    'furniture cleaning service',
    'professional couch cleaners',
    'rug repair',
    'floor strip and wax',
    'washing machine deep clean',
    'attic cleaning services',
  ],
  exact: [
    'house cleaning plymouth ma',
    'move out cleaning checklist',
    'questions to ask house cleaning service',
    'professional house cleaning checklist',
    'how clean does apartment need to be when moving out',
  ],
});

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function normalizeTerm(text) {
  return asText(text).toLowerCase().replace(/\s+/g, ' ');
}

function matchesKnownNegative(searchTerm) {
  const norm = normalizeTerm(searchTerm);
  for (const phrase of KNOWN_HISTORICAL_NEGATIVES.phrase) {
    if (norm.includes(phrase)) {
      return { matched: true, matchType: 'phrase', negative: phrase };
    }
  }
  for (const exact of KNOWN_HISTORICAL_NEGATIVES.exact) {
    if (norm === exact) {
      return { matched: true, matchType: 'exact', negative: exact };
    }
  }
  return { matched: false, matchType: null, negative: null };
}

function looksLikeCompetitor(term) {
  const t = normalizeTerm(term);
  if (/\b(inc|llc|ltd|company|co\.|services llc)\b/.test(t)) return true;
  if (/\b\w+'s (cleaning|maids|janitorial)\b/.test(t)) return true;
  if (/\b(molly maids|merry maids|servpro|stanley steemer)\b/.test(t)) return true;
  return false;
}

function classifySearchTerm(searchTerm) {
  const t = normalizeTerm(searchTerm);
  if (!t) return CATEGORY.UNKNOWN_UNCLASSIFIED;

  const negativeMeta = matchesKnownNegative(t);
  if (negativeMeta.matched) {
    const informational = /checklist|questions to ask|how clean|how to|moving out|move out/.test(t);
    if (informational) return CATEGORY.INFORMATIONAL_RESEARCH;
    return CATEGORY.UNSUPPORTED_SERVICE;
  }

  if (looksLikeCompetitor(t)) return CATEGORY.COMPETITOR_BUSINESS_NAME;

  if (/\b(checklist|how to|how clean|questions to ask|moving out tips|diy|cost of|prices for|near me reviews)\b/.test(t)) {
    return CATEGORY.INFORMATIONAL_RESEARCH;
  }

  if (/\b(basement|attic|couch|rug repair|furniture cleaning|strip and wax|washing machine|residential house cleaning|home maid|apartment move out)\b/.test(t)) {
    return CATEGORY.UNSUPPORTED_SERVICE;
  }

  if (/\b(commercial cleaning|office cleaning|janitorial|facility|law firm|accounting office|professional office|building cleaning|business cleaning)\b/.test(t)) {
    return CATEGORY.HIGH_INTENT_SERVICE;
  }

  if (/\b(cleaning|janitor|custodial|sanitation)\b/.test(t)) {
    return CATEGORY.QUESTIONABLE_AMBIGUOUS;
  }

  return CATEGORY.UNKNOWN_UNCLASSIFIED;
}

function roundMoney(value) {
  return Math.round((Number(value) || 0) * 100) / 100;
}

function classifySearchTermTrafficQuality(searchTerms = [], options = {}) {
  const rows = (searchTerms || []).map((row) => {
    const spend = row.spend != null ? Number(row.spend) : 0;
    const clicks = Number(row.clicks || 0);
    const category = classifySearchTerm(row.searchTerm);
    const knownNegative = matchesKnownNegative(row.searchTerm);
    return {
      searchTerm: row.searchTerm,
      campaignName: row.campaignName || null,
      campaignStatus: row.campaignStatus || null,
      impressions: Number(row.impressions || 0),
      clicks,
      spend: roundMoney(spend),
      category,
      knownNegativeMatch: knownNegative.matched ? knownNegative : null,
      temporalClass: options.temporalResolution === 'DAY_LEVEL'
        ? (row.date ? 'observed_in_window' : 'unknown')
        : 'window_only_cannot_split_before_after_negative',
    };
  });

  const totalSpend = roundMoney(rows.reduce((sum, row) => sum + row.spend, 0));
  const byCategory = {};
  for (const key of Object.values(CATEGORY)) {
    byCategory[key] = {
      category: key,
      queries: 0,
      clicks: 0,
      spend: 0,
      shareOfSpend: null,
      sampleTerms: [],
    };
  }

  for (const row of rows) {
    const bucket = byCategory[row.category];
    bucket.queries += 1;
    bucket.clicks += row.clicks;
    bucket.spend = roundMoney(bucket.spend + row.spend);
    if (bucket.sampleTerms.length < 8) bucket.sampleTerms.push(row.searchTerm);
  }

  for (const bucket of Object.values(byCategory)) {
    bucket.shareOfSpend = totalSpend > 0 ? roundMoney(bucket.spend / totalSpend) : (totalSpend === 0 ? 0 : null);
  }

  const wastedCategories = new Set([
    CATEGORY.INFORMATIONAL_RESEARCH,
    CATEGORY.UNSUPPORTED_SERVICE,
    CATEGORY.COMPETITOR_BUSINESS_NAME,
    CATEGORY.QUESTIONABLE_AMBIGUOUS,
    CATEGORY.UNKNOWN_UNCLASSIFIED,
  ]);

  const topWastedSpendTerms = rows
    .filter((row) => wastedCategories.has(row.category) && row.spend > 0)
    .sort((a, b) => b.spend - a.spend)
    .slice(0, 15)
    .map((row) => ({
      searchTerm: row.searchTerm,
      spend: row.spend,
      clicks: row.clicks,
      category: row.category,
      knownNegativeMatch: row.knownNegativeMatch,
      proposedNegative: row.category !== CATEGORY.HIGH_INTENT_SERVICE
        ? { matchType: 'phrase', text: row.searchTerm, readOnly: true }
        : null,
    }));

  const negativePhraseOverlapSpend = roundMoney(
    rows.filter((row) => row.knownNegativeMatch?.matched).reduce((sum, row) => sum + row.spend, 0)
  );

  return {
    spec: SPEC,
    readOnly: true,
    temporalResolution: options.temporalResolution || 'WINDOW_ONLY',
    note: 'Search-term rows are window-aggregated; cannot prove negatives failed post-install without per-day term series.',
    knownHistoricalNegatives: KNOWN_HISTORICAL_NEGATIVES,
    totals: {
      searchTermRowCount: rows.length,
      totalSearchTermSpend: totalSpend,
      negativePhraseOverlapSpend,
    },
    categories: Object.values(byCategory),
    topWastedSpendTerms,
    proposedNegativeCandidatesReadOnly: topWastedSpendTerms
      .filter((row) => row.proposedNegative)
      .slice(0, 20),
    rowsOmittedFromSummary: rows.length,
  };
}

module.exports = {
  SPEC,
  CATEGORY,
  KNOWN_HISTORICAL_NEGATIVES,
  classifySearchTerm,
  classifySearchTermTrafficQuality,
};