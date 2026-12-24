'use strict';

const pool = require('../db');
const {
  evaluateOperationalDecision,
  scanExpectationTriggers,
  reevaluateOnIngestion,
  PostgresDecisionStore,
  MemoryDecisionStore,
} = require('../packages/max/decisionExecution');
const { PostgresStateStore } = require('../packages/max/stateIngestion');
const { PostgresAttentionStore } = require('../packages/max/attention/store/postgresStore');

const { withAttentionTransaction } = require('../packages/max/attention/transaction');

function stores(clientId, db, withAttention) {
  return {
    stateStore: new PostgresStateStore(db, {clientId}),
    decisionStore: new PostgresDecisionStore(db, {clientId, checkCompleteness:true}),
    attentionStore: withAttention ? new PostgresAttentionStore(db, {clientId}) : null,
  };
}

// Schema helpers can contain transaction boundaries. Finish initialization
// before checkout. The decision adapters here only perform local store work.
async function localDecision(clientId, db, withAttention, work) {
  for (const store of Object.values(stores(clientId, db, withAttention))) await store?.init();
  return withAttentionTransaction(db, async tx => {
    await tx.query('SELECT pg_advisory_xact_lock(20261218,$1::int)', [clientId]);
    const result = await work(stores(clientId, tx, withAttention));
    // A caught SQL error leaves a failed transaction. COMMIT alone could
    // silently return ROLLBACK to the caller.
    await tx.query('SELECT 1');
    return result;
  });
}

async function evaluateDecision(clientId, body = {}, { db = pool } = {}) {
  const trigger = body.trigger || {
    type: body.trigger_type || body.triggerType,
    payload: body.payload || body.trigger_payload || {},
  };
  return localDecision(clientId, db, true, adapters => evaluateOperationalDecision({
    clientId, trigger, ...adapters,
    now: body.now ? new Date(body.now) : new Date(),
    policy: body.policy || {},
  }));
}

async function runExpectationDecisionScan(clientId, { db = pool, now = new Date() } = {}) {
  return localDecision(clientId, db, false, adapters =>
    scanExpectationTriggers({clientId, ...adapters, now}));
}

async function afterIngestionDecisions(clientId, ingestionResult, { db = pool, now = new Date() } = {}) {
  return localDecision(clientId, db, true, adapters =>
    reevaluateOnIngestion({clientId, ...adapters, ingestionResult, now}));
}

module.exports = {
  evaluateDecision,
  runExpectationDecisionScan,
  afterIngestionDecisions,
  MemoryDecisionStore,
};
