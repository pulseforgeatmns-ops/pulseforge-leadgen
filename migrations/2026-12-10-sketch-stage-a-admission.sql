-- SKETCH-INTEGRATION-IMPLEMENT-001. Operator-applied only; not startup DDL.
-- Stage A contains no task, delegation, executable request or provider authority.
BEGIN;
CREATE TABLE IF NOT EXISTS sketch_admission_context_snapshots (
  tenant_id TEXT NOT NULL,
  snapshot_hash TEXT NOT NULL CHECK (snapshot_hash ~ '^[a-f0-9]{64}$'),
  objective_id TEXT NOT NULL,
  snapshot JSONB NOT NULL,
  synthetic BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, snapshot_hash),
  UNIQUE (tenant_id, snapshot_hash, objective_id, synthetic),
  CHECK (snapshot->>'schemaVersion' = 'sketch.admission-context.v1'),
  CHECK (snapshot->>'tenantId' = tenant_id),
  CHECK (snapshot->'objective'->>'id' = objective_id),
  CHECK (snapshot->>'canonicalHash' = snapshot_hash),
  CHECK ((snapshot->>'synthetic')::boolean = synthetic)
);
CREATE TABLE IF NOT EXISTS sketch_cer_admission_identities (
  tenant_id TEXT NOT NULL,
  logical_request_key TEXT NOT NULL,
  admission_fingerprint TEXT NOT NULL CHECK (admission_fingerprint ~ '^[a-f0-9]{64}$'),
  cer_id TEXT NOT NULL CHECK (cer_id LIKE 'cer_%'),
  objective_id TEXT NOT NULL,
  snapshot_hash TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('proposal_recorded','blocked','rejected')),
  -- V2 execution bindings are reserved and must remain empty in Stage A.
  child_task_id TEXT,
  delegation_id TEXT,
  execution_fingerprint TEXT,
  finalized_request_hash TEXT,
  synthetic BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, logical_request_key),
  UNIQUE (cer_id),
  FOREIGN KEY (tenant_id, snapshot_hash, objective_id, synthetic)
    REFERENCES sketch_admission_context_snapshots(tenant_id, snapshot_hash, objective_id, synthetic),
  CHECK (child_task_id IS NULL AND delegation_id IS NULL AND execution_fingerprint IS NULL AND finalized_request_hash IS NULL),
  CHECK (state <> 'proposal_recorded' OR snapshot_hash IS NOT NULL)
);
CREATE TABLE IF NOT EXISTS sketch_cer_admission_events (
  event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  logical_request_key TEXT NOT NULL,
  event_key TEXT NOT NULL,
  event_type TEXT NOT NULL CHECK (event_type IN ('proposal_recorded','blocked','rejected')),
  detail JSONB NOT NULL,
  detail_hash TEXT NOT NULL CHECK (detail_hash ~ '^[a-f0-9]{64}$'),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, logical_request_key, event_key),
  FOREIGN KEY (tenant_id, logical_request_key) REFERENCES sketch_cer_admission_identities(tenant_id, logical_request_key)
);
CREATE OR REPLACE FUNCTION sketch_stage_a_forbid_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Sketch Stage A history is immutable'; END $$;
DROP TRIGGER IF EXISTS sketch_admission_context_snapshots_immutable ON sketch_admission_context_snapshots;
CREATE TRIGGER sketch_admission_context_snapshots_immutable BEFORE UPDATE OR DELETE ON sketch_admission_context_snapshots
  FOR EACH ROW EXECUTE FUNCTION sketch_stage_a_forbid_mutation();
DROP TRIGGER IF EXISTS sketch_cer_admission_identities_immutable ON sketch_cer_admission_identities;
CREATE TRIGGER sketch_cer_admission_identities_immutable BEFORE UPDATE OR DELETE ON sketch_cer_admission_identities
  FOR EACH ROW EXECUTE FUNCTION sketch_stage_a_forbid_mutation();
DROP TRIGGER IF EXISTS sketch_cer_admission_events_immutable ON sketch_cer_admission_events;
CREATE TRIGGER sketch_cer_admission_events_immutable BEFORE UPDATE OR DELETE ON sketch_cer_admission_events
  FOR EACH ROW EXECUTE FUNCTION sketch_stage_a_forbid_mutation();
COMMIT;
