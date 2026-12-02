'use strict';

const MAX_ATTEMPTS = 3;

function eligibleForGeminiRetry(row = {}) {
  const attempts = Number(row.attempts || 0);
  return attempts > 0 && attempts < MAX_ATTEMPTS && String(row.last_error || '') === 'classification_failed';
}

async function reprocessClassificationFailedReplies(pool, tenantId, opts = {}) {
  const classify = opts.classify || (async (email) => require('../rileyAgent').classifyReply(email, { anchor: true, governed: true }));
  const { rows } = await pool.query(
    `SELECT * FROM acquisition_outbound_replies
     WHERE tenant_id = $1 AND classified_at IS NULL AND last_error = 'classification_failed'
     ORDER BY created_at ASC LIMIT $2`,
    [String(tenantId), opts.limit || 6],
  );
  const outcomes = [];
  for (const row of rows) {
    if (!eligibleForGeminiRetry(row)) {
      outcomes.push({ id: row.id, skipped: true, reason: 'not_eligible' });
      continue;
    }
    try {
      const email = row.raw_payload || row.payload || {};
      const result = await classify(email);
      await pool.query(
        `UPDATE acquisition_outbound_replies
         SET classification = $2, classified_at = now(), last_error = NULL, attempts = attempts + 1
         WHERE id = $1 AND classified_at IS NULL`,
        [row.id, result.classification || result.category || 'unknown'],
      );
      outcomes.push({ id: row.id, ok: true, classification: result.classification || result.category });
    } catch (error) {
      await pool.query(
        `UPDATE acquisition_outbound_replies SET attempts = attempts + 1, last_error = $2 WHERE id = $1`,
        [row.id, error.code || 'classification_failed'],
      );
      outcomes.push({ id: row.id, ok: false, error: error.code || 'classification_failed' });
    }
  }
  return outcomes;
}

module.exports = {
  MAX_ATTEMPTS,
  eligibleForGeminiRetry,
  reprocessClassificationFailedReplies,
};