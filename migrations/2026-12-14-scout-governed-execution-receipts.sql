-- SCOUT-P0-038. Operator migration only; never run by application startup.
-- One durable claim per explicit reconciliation, enrichment or import authority.
BEGIN;
CREATE TABLE IF NOT EXISTS scout_candidate_execution_receipts (
  authority_id text PRIMARY KEY,
  kind text NOT NULL CHECK (kind IN ('reconciliation','enrichment','import')),
  tenant_id text NOT NULL CHECK (tenant_id='10'),
  research_mission_id text NOT NULL,
  candidate_ids bigint[] NOT NULL CHECK (cardinality(candidate_ids)>0),
  authority_hash text NOT NULL CHECK (authority_hash ~ '^[a-f0-9]{64}$'),
  status text NOT NULL CHECK (status IN ('claimed','completed','failed')),
  request_count integer NOT NULL DEFAULT 0 CHECK (request_count>=0),
  reserved_spend_usd numeric(12,6) NOT NULL DEFAULT 0 CHECK (reserved_spend_usd>=0),
  result jsonb NOT NULL DEFAULT '{}'::jsonb,
  claimed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  completed_at timestamptz,
  FOREIGN KEY (research_mission_id) REFERENCES scout_research_missions (id)
);
CREATE INDEX IF NOT EXISTS scout_candidate_execution_receipts_scope
  ON scout_candidate_execution_receipts (tenant_id, research_mission_id, claimed_at);
COMMIT;
