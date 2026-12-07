-- ANCHOR-ACQ-TARGET-002 — durable mission-level trigger-event allocation ledger.
-- Operator-approved migration only; never startup DDL.

CREATE TABLE IF NOT EXISTS anchor_trigger_event_records (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  mission_id TEXT NOT NULL,
  targeting_hash TEXT NOT NULL,
  record_kind TEXT NOT NULL CHECK (record_kind IN ('delivered','inventory_pending','rejected','duplicate')),
  organization_key TEXT,
  solicitation_id TEXT,
  primary_trigger_category TEXT,
  evidence JSONB NOT NULL DEFAULT '{}',
  provenance JSONB NOT NULL DEFAULT '{}',
  cycle_id TEXT,
  reason TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  invalidated_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS anchor_trigger_event_delivered_org
  ON anchor_trigger_event_records (tenant_id, mission_id, organization_key)
  WHERE record_kind = 'delivered' AND invalidated_at IS NULL AND organization_key IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS anchor_trigger_event_active_solicitation
  ON anchor_trigger_event_records (tenant_id, mission_id, lower(solicitation_id))
  WHERE solicitation_id IS NOT NULL AND invalidated_at IS NULL
    AND record_kind IN ('delivered','inventory_pending');

CREATE INDEX IF NOT EXISTS anchor_trigger_event_mission_lookup
  ON anchor_trigger_event_records (tenant_id, mission_id, targeting_hash, created_at);