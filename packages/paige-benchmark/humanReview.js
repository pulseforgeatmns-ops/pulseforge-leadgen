'use strict';

/**
 * Winner determination from HUMAN ratings only. Refuses any input that carries
 * a model-generated score, refuses incomplete coverage, and never reads the
 * advisory scores recorded by the runner.
 */
const DIMS = ['voice', 'audience_fit', 'specificity', 'clarity'];

class ReviewError extends Error { constructor(code, detail) { super(code); this.code = code; this.detail = detail || null; } }

function aggregate({ ratings, key, minReviewers = 1 }) {
  if (!Array.isArray(ratings) || !ratings.length) throw new ReviewError('no_human_ratings');
  if (ratings.some((r) => r.source !== 'human' || !r.reviewer)) throw new ReviewError('ratings_must_be_human_and_attributed');
  if (ratings.some((r) => Object.keys(r).some((k) => /model|advisory|llm|auto/i.test(k)))) throw new ReviewError('model_scores_not_permitted');
  const byLabel = Object.fromEntries(key.entries.map((e) => [e.label, e]));
  const reviewersByLabel = new Map();
  for (const r of ratings) {
    if (!byLabel[r.label]) throw new ReviewError('unknown_label', r.label);
    if (!DIMS.every((d) => Number.isInteger(r[d]) && r[d] >= 1 && r[d] <= 5)) throw new ReviewError('rating_out_of_range', r.label);
    if (!reviewersByLabel.has(r.label)) reviewersByLabel.set(r.label, new Set());
    reviewersByLabel.get(r.label).add(r.reviewer);
  }
  const uncovered = key.entries.filter((e) => (reviewersByLabel.get(e.label)?.size || 0) < minReviewers).map((e) => e.label);
  if (uncovered.length) throw new ReviewError('incomplete_review_coverage', `${uncovered.length} sample(s) below ${minReviewers} reviewer(s)`);

  const agg = {};
  for (const r of ratings) {
    const e = byLabel[r.label]; const k = `${e.track}|${e.cohortId}`;
    const a = (agg[k] ||= { track: e.track, cohortId: e.cohortId, n: 0, sum: 0, wouldSend: 0, perDim: Object.fromEntries(DIMS.map((d) => [d, 0])) });
    a.n += 1; a.sum += DIMS.reduce((s, d) => s + r[d], 0) / DIMS.length; if (r.would_send === 'y') a.wouldSend += 1;
    for (const d of DIMS) a.perDim[d] += r[d];
  }
  const rows = Object.values(agg).map((a) => ({ track: a.track, cohortId: a.cohortId, ratings: a.n, meanHumanScore: +(a.sum / a.n).toFixed(3),
    wouldSendRate: +(a.wouldSend / a.n).toFixed(3), perDimension: Object.fromEntries(DIMS.map((d) => [d, +(a.perDim[d] / a.n).toFixed(3)])) }));
  const tracks = {};
  for (const t of [...new Set(rows.map((r) => r.track))]) tracks[t] = rows.filter((r) => r.track === t).sort((x, y) => y.meanHumanScore - x.meanHumanScore);
  return { basis: 'human_ratings_only', tracks };
}

module.exports = { aggregate, ReviewError, DIMS };
