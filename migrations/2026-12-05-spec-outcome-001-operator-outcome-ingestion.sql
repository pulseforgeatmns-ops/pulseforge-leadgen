-- SPEC-OUTCOME-001 — Governed operator outcome ingestion confirmation ledger.
-- Does NOT create a parallel CRM/revenue universe.
-- Canonical commercial records remain opportunities / revenue_jobs /
-- revenue_payments / revenue_outcomes (Gate 006 chain).
-- This table only stores preview → confirm receipts for the governed workflow.

BEGIN;

CREATE TABLE IF NOT EXISTS operator_outcome_receipts (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  client_id INTEGER NOT NULL REFERENCES clients(id) ON DELETE RESTRICT,
  preview_id UUID NOT NULL,
  confirmation_token TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN (
    'pending_confirmation',
    'confirmed',
    'cancelled',
    'conflict',
    'rejected'
  )),
  intent_fingerprint TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  actor_user_id TEXT NOT NULL,
  requested_outcome TEXT NOT NULL,
  intent_json JSONB NOT NULL,
  resolution_json JSONB NOT NULL,
  preview_json JSONB NOT NULL,
  receipt_json JSONB,
  confirmed_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (client_id, idempotency_key),
  UNIQUE (client_id, preview_id)
);

CREATE INDEX IF NOT EXISTS operator_outcome_receipts_client_status_idx
  ON operator_outcome_receipts (client_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS operator_outcome_receipts_actor_idx
  ON operator_outcome_receipts (client_id, actor_user_id, created_at DESC);

COMMENT ON TABLE operator_outcome_receipts IS
  'SPEC-OUTCOME-001 governed preview/confirm receipts. Canonical revenue lives in opportunities/revenue_* tables.';

COMMIT;
