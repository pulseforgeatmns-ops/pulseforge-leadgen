'use strict';

/**
 * SPEC-OUTCOME-001 service adapter — durable preview/receipt store + revenue port.
 */

const pool = require('../db');
const revenue = require('./revenueService');
const {
  previewOperatorOutcome,
  confirmOperatorOutcome,
  loadEntityCatalogFromDb,
  SOURCE_SYSTEM,
  ERROR,
} = require('../packages/outcome-ingestion');

function createRevenuePort(overrides = {}) {
  return {
    createCustomer: overrides.createCustomer || revenue.createCustomer,
    createOpportunity: overrides.createOpportunity || revenue.createOpportunity,
    updateOpportunity: overrides.updateOpportunity || revenue.updateOpportunity,
    createJob: overrides.createJob || revenue.createJob,
    completeJob: overrides.completeJob || revenue.completeJob,
    recordPayment: overrides.recordPayment || revenue.recordPayment,
    markNurture: overrides.markNurture || (async (clientId, input) => ({
      clientId,
      prospectId: input.prospectId,
      nurture: true,
      notes: input.notes || null,
      source: SOURCE_SYSTEM,
    })),
  };
}

function createReceiptStore(db = pool) {
  return {
    async findByIdempotencyKey(clientId, idempotencyKey) {
      const { rows } = await db.query(
        `SELECT receipt_json, intent_fingerprint, status
           FROM operator_outcome_receipts
          WHERE client_id = $1
            AND idempotency_key = $2
            AND status = 'confirmed'
          LIMIT 1`,
        [clientId, idempotencyKey]
      );
      if (!rows[0]?.receipt_json) return null;
      return {
        ...rows[0].receipt_json,
        intentFingerprint: rows[0].intent_fingerprint,
      };
    },

    async save(receipt) {
      await db.query(
        `INSERT INTO operator_outcome_receipts (
           client_id, preview_id, confirmation_token, status,
           intent_fingerprint, idempotency_key, actor_user_id, requested_outcome,
           intent_json, resolution_json, preview_json, receipt_json, confirmed_at
         ) VALUES (
           $1,$2,$3,'confirmed',$4,$5,$6,$7,
           $8::jsonb,$9::jsonb,$10::jsonb,$11::jsonb,$12
         )
         ON CONFLICT (client_id, idempotency_key) DO UPDATE
           SET status = 'confirmed',
               receipt_json = EXCLUDED.receipt_json,
               confirmed_at = EXCLUDED.confirmed_at,
               updated_at = NOW()
         RETURNING id`,
        [
          receipt.tenantId,
          receipt.previewId,
          receipt.receiptId,
          receipt.intentFingerprint || '',
          receipt.idempotencyKey,
          receipt.actorUserId,
          receipt.requestedOutcome,
          JSON.stringify({ tenantId: receipt.tenantId, requestedOutcome: receipt.requestedOutcome }),
          JSON.stringify(receipt.resolution || {}),
          JSON.stringify({ previewId: receipt.previewId }),
          JSON.stringify(receipt),
          receipt.confirmedAt || new Date().toISOString(),
        ]
      );
      return receipt;
    },

    async savePreview({ tenantId, preview, intent, resolution }) {
      await db.query(
        `INSERT INTO operator_outcome_receipts (
           client_id, preview_id, confirmation_token, status,
           intent_fingerprint, idempotency_key, actor_user_id, requested_outcome,
           intent_json, resolution_json, preview_json
         ) VALUES (
           $1,$2,$3,'pending_confirmation',$4,$5,$6,$7,
           $8::jsonb,$9::jsonb,$10::jsonb
         )
         ON CONFLICT (client_id, preview_id) DO NOTHING`,
        [
          tenantId,
          preview.previewId,
          preview.confirmationToken,
          preview.intentFingerprint,
          preview.idempotencyKey,
          intent.actorUserId,
          intent.requestedOutcome,
          JSON.stringify(intent),
          JSON.stringify(resolution),
          JSON.stringify(preview),
        ]
      );
    },
  };
}

async function previewOutcome(rawIntent, actor, { catalog = null, snapshot = null } = {}) {
  const intentTenant = Number(rawIntent.tenantId || rawIntent.clientId);
  const entityCatalog = catalog || await loadEntityCatalogFromDb(pool, intentTenant);
  const session = previewOperatorOutcome({
    rawIntent,
    catalog: entityCatalog,
    snapshot,
    actor,
  });
  if (session.preview) {
    const store = createReceiptStore();
    await store.savePreview({
      tenantId: session.intent.tenantId,
      preview: {
        ...session.preview,
        _plan: session.plan,
      },
      intent: session.intent,
      resolution: session.resolution,
    }).catch((err) => {
      // Preview durability is best-effort when migration is not yet applied;
      // confirmation still requires an in-process preview session.
      if (!/operator_outcome_receipts|does not exist/i.test(String(err.message || ''))) {
        throw err;
      }
    });
  }
  return session;
}

async function loadPreviewSession(clientId, previewId) {
  const { rows } = await pool.query(
    `SELECT intent_json, resolution_json, preview_json, status, receipt_json
       FROM operator_outcome_receipts
      WHERE client_id = $1 AND preview_id = $2
      LIMIT 1`,
    [clientId, previewId]
  );
  const row = rows[0];
  if (!row) return null;
  if (row.status === 'confirmed' && row.receipt_json) {
    return { alreadyConfirmed: true, receipt: row.receipt_json };
  }
  // Plan is rebuilt from intent + resolution + current catalog snapshot at confirm time
  // by the caller when needed; stored preview carries the confirmation token.
  const storedPreview = row.preview_json || {};
  const { _plan, ...preview } = storedPreview;
  return {
    intent: row.intent_json,
    resolution: row.resolution_json,
    preview,
    plan: _plan || null,
  };
}

async function confirmOutcome(previewSession, confirmation, actor, { revenuePort = null } = {}) {
  const store = createReceiptStore();
  return confirmOperatorOutcome({
    previewSession,
    confirmation,
    actor,
    revenuePort: revenuePort || createRevenuePort(),
    receiptStore: {
      findByIdempotencyKey: async (tenantId, key) => {
        try {
          return await store.findByIdempotencyKey(tenantId, key);
        } catch (err) {
          if (/operator_outcome_receipts|does not exist/i.test(String(err.message || ''))) {
            return null;
          }
          throw err;
        }
      },
      save: async (receipt) => {
        try {
          return await store.save(receipt);
        } catch (err) {
          if (/operator_outcome_receipts|does not exist/i.test(String(err.message || ''))) {
            return receipt;
          }
          throw err;
        }
      },
    },
  });
}

module.exports = {
  previewOutcome,
  confirmOutcome,
  loadPreviewSession,
  createRevenuePort,
  createReceiptStore,
  ERROR,
};
