'use strict';

const MAX_ATTEMPTS = 3;
const HISTORICAL_RECOVERY_BUDGET = 2;

function eligibleForGeminiRetry(row = {}) {
  const attempts = Number(row.attempts || 0);
  return attempts > 0 && attempts < MAX_ATTEMPTS && String(row.last_error || '') === 'classification_failed';
}

async function hasHistoricalRecoveryAudit(pool, replyId) {
  const event = await pool.query(
    `SELECT 1 FROM acquisition_outbound_events
     WHERE event_type = 'classification_historical_recovery' AND payload->>'replyId' = $1 LIMIT 1`,
    [String(replyId)],
  );
  return event.rows.length > 0;
}

async function classifyOneReply(db, row, { classify, tenantId, clientId, ctx }) {
  const result = await classify(row.payload || row.raw_payload || {});
  const { commitGovernedReplyClassification } = require('./governedOutboundReplies');
  await commitGovernedReplyClassification(db, row, result, { tenantId, clientId, ctx, recovery: true });
  return { id: row.id, ok: true, classification: result.classification };
}

async function reprocessExhaustedHistoricalReplies(pool, tenantId, opts = {}) {
  const { createGovernedOutboundTenantContext } = require('./governedOutboundTenant');
  const classify = opts.classify || (email => require('../rileyAgent').classifyReply(email, { anchor: true, governed: true }));
  const ctx = createGovernedOutboundTenantContext(tenantId);
  const clientId = Number(tenantId);
  const budget = opts.historicalBudget || HISTORICAL_RECOVERY_BUDGET;
  const { rows } = await pool.query(
    `SELECT * FROM acquisition_outbound_replies
     WHERE tenant_id = $1 AND classified_at IS NULL
       AND last_error = 'classification_failed' AND attempts >= $2
     ORDER BY created_at ASC LIMIT $3`,
    [String(tenantId), MAX_ATTEMPTS, budget * 3],
  );
  const outcomes = [];
  for (const row of rows) {
    if (outcomes.filter((o) => o.ok).length >= budget) break;
    if (await hasHistoricalRecoveryAudit(pool, row.id)) {
      outcomes.push({ id: row.id, skipped: true, reason: 'historical_recovery_already_applied' });
      continue;
    }
    const db = await pool.connect();
    try {
      const locked = (await db.query(
        `SELECT * FROM acquisition_outbound_replies WHERE id = $1 AND classified_at IS NULL FOR UPDATE SKIP LOCKED`,
        [row.id],
      )).rows[0];
      if (!locked) {
        outcomes.push({ id: row.id, skipped: true, reason: 'concurrent_classification' });
        continue;
      }
      await db.query(
        `INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
         VALUES ($1,$2,'classification_historical_recovery',$3::jsonb) ON CONFLICT DO NOTHING`,
        [
          `classification-recovery:${row.id}`,
          String(tenantId),
          JSON.stringify({ replyId: row.id, prospectId: row.prospect_id, attempts: row.attempts, allowance: budget }),
        ],
      );
      outcomes.push(await classifyOneReply(db, locked, { classify, tenantId, clientId, ctx }));
    } catch (error) {
      await db.query('ROLLBACK').catch(() => {});
      await pool.query(
        'UPDATE acquisition_outbound_replies SET last_error = $2 WHERE id = $1',
        [row.id, error.code || 'classification_failed'],
      );
      outcomes.push({ id: row.id, ok: false, error: error.code || 'classification_failed' });
    } finally {
      db.release();
    }
  }
  return outcomes;
}

async function reprocessClassificationFailedReplies(pool, tenantId, opts = {}) {
  if (opts.historicalRecovery !== false) {
    await reprocessExhaustedHistoricalReplies(pool, tenantId, opts);
  }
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
    const db = await pool.connect();
    let locked = null;
    try {
      locked = (await db.query(
        `SELECT * FROM acquisition_outbound_replies WHERE id = $1 AND classified_at IS NULL FOR UPDATE SKIP LOCKED`,
        [row.id],
      )).rows[0];
      if (!locked) {
        outcomes.push({ id: row.id, skipped: true, reason: 'concurrent_classification' });
        continue;
      }
      await db.query('UPDATE acquisition_outbound_replies SET attempts = attempts + 1 WHERE id = $1', [row.id]);
      outcomes.push(await classifyOneReply(db, locked, {
        classify,
        tenantId: String(tenantId),
        clientId: Number(tenantId),
        ctx: require('./governedOutboundTenant').createGovernedOutboundTenantContext(tenantId),
      }));
    } catch (error) {
      await db.query('ROLLBACK').catch(() => {});
      const reason = error.code || 'classification_failed';
      await pool.query(
        'UPDATE acquisition_outbound_replies SET last_error = $2 WHERE id = $1',
        [row.id, reason],
      );
      const attemptCount = Number((locked || row).attempts || 0) + 1;
      if (locked && attemptCount >= MAX_ATTEMPTS) {
        const { emitReplyClassificationAttention } = require('./governedOutboundReplies');
        const clientDb = await pool.connect();
        try {
          await emitReplyClassificationAttention(clientDb, locked, {
            tenantId: String(tenantId),
            clientId: Number(tenantId),
            reason,
          });
        } finally {
          clientDb.release();
        }
      }
      outcomes.push({ id: row.id, ok: false, error: reason });
    } finally {
      db.release();
    }
  }
  return outcomes;
}

module.exports = {
  MAX_ATTEMPTS,
  HISTORICAL_RECOVERY_BUDGET,
  eligibleForGeminiRetry,
  reprocessClassificationFailedReplies,
  reprocessExhaustedHistoricalReplies,
};