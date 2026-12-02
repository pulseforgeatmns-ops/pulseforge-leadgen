BEGIN;

-- Allow a superseded cancelled envelope to coexist historically while only one
-- active envelope may exist per tenant/local day.
ALTER TABLE acquisition_outbound_envelopes
  DROP CONSTRAINT IF EXISTS acquisition_outbound_envelopes_tenant_id_local_day_key;

CREATE UNIQUE INDEX IF NOT EXISTS acquisition_outbound_one_active_envelope_day
  ON acquisition_outbound_envelopes(tenant_id, local_day)
  WHERE status NOT IN ('cancelled', 'expired');

CREATE TABLE IF NOT EXISTS acquisition_candidate_decisions (
  id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  candidate_id TEXT,
  prospect_id TEXT,
  company_id TEXT,
  mission_id TEXT,
  program_id TEXT,
  disposition TEXT NOT NULL CHECK (disposition IN ('pursue','investigate','defer','reject')),
  record JSONB NOT NULL,
  record_hash TEXT NOT NULL,
  evaluator_version TEXT NOT NULL DEFAULT 'acquisition-candidate-v1',
  decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS acquisition_candidate_decisions_tenant_candidate
  ON acquisition_candidate_decisions(tenant_id, candidate_id, decided_at DESC);

CREATE INDEX IF NOT EXISTS acquisition_candidate_decisions_tenant_company
  ON acquisition_candidate_decisions(tenant_id, company_id, decided_at DESC);

COMMIT;