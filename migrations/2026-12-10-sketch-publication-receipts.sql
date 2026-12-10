-- SKETCH-INTEGRATION-IMPLEMENT-006. Additive definition for operator review.
-- Apply only to disposable PostgreSQL for Package 6 tests. No startup DDL.
BEGIN;
CREATE TABLE IF NOT EXISTS sketch_publication_receipts (
  tenant_id TEXT NOT NULL, receipt_id TEXT NOT NULL, objective_id TEXT NOT NULL,
  site_id TEXT NOT NULL, source_revision_id TEXT NOT NULL, source_artifact_id TEXT NOT NULL,
  publication_task_id UUID NOT NULL, publication_delegation_id UUID NOT NULL,
  source_creator_task_id UUID NOT NULL, source_creator_delegation_id UUID NOT NULL,
  candidate_hash TEXT NOT NULL CHECK(candidate_hash ~ '^[0-9a-f]{64}$'),
  candidate_manifest_hash TEXT NOT NULL CHECK(candidate_manifest_hash ~ '^[0-9a-f]{64}$'),
  logical_effect_key TEXT NOT NULL, effect_fingerprint TEXT NOT NULL CHECK(effect_fingerprint ~ '^[0-9a-f]{64}$'),
  claim_key TEXT NOT NULL, claim_fingerprint TEXT NOT NULL CHECK(claim_fingerprint ~ '^[0-9a-f]{64}$'),
  operation TEXT NOT NULL CHECK(operation IN ('publish','rollback')),
  destination_id TEXT NOT NULL, environment_id TEXT NOT NULL,
  provider_correlation_id TEXT,
  payload_blob_id TEXT NOT NULL, payload_storage_ref TEXT NOT NULL,
  payload_sha256 TEXT NOT NULL CHECK(payload_sha256 ~ '^[0-9a-f]{64}$'),
  payload_bytes BIGINT NOT NULL CHECK(payload_bytes BETWEEN 1 AND 50000000),
  receipt JSONB NOT NULL, receipt_hash TEXT NOT NULL CHECK(receipt_hash ~ '^[0-9a-f]{64}$'),
  created_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (tenant_id, receipt_id),
  UNIQUE (tenant_id, logical_effect_key), UNIQUE (tenant_id, claim_key),
  UNIQUE (tenant_id, payload_storage_ref),
  FOREIGN KEY (tenant_id, site_id, source_revision_id) REFERENCES sketch_revisions(tenant_id,site_id,revision_id),
  FOREIGN KEY (tenant_id, source_artifact_id) REFERENCES sketch_artifacts(tenant_id,artifact_id),
  FOREIGN KEY (tenant_id, publication_task_id) REFERENCES max_durable_execution_tasks(tenant_id,id),
  FOREIGN KEY (tenant_id, source_creator_task_id) REFERENCES max_durable_execution_tasks(tenant_id,id),
  FOREIGN KEY (tenant_id, claim_key) REFERENCES max_external_action_claims(tenant_id,idempotency_key),
  CHECK (publication_task_id <> source_creator_task_id),
  CHECK (publication_delegation_id <> source_creator_delegation_id)
);
CREATE TABLE IF NOT EXISTS sketch_publication_verification_events (
  tenant_id TEXT NOT NULL, event_id TEXT NOT NULL, receipt_id TEXT NOT NULL,
  site_id TEXT NOT NULL, publication_task_id UUID NOT NULL,
  verification_task_id UUID NOT NULL, verification_delegation_id UUID NOT NULL,
  verifier_id TEXT NOT NULL, logical_verification_key TEXT NOT NULL,
  verdict TEXT NOT NULL CHECK(verdict IN ('verified','contradicted','unverifiable')),
  evidence_blob_id TEXT NOT NULL, evidence_storage_ref TEXT NOT NULL,
  evidence_sha256 TEXT NOT NULL CHECK(evidence_sha256 ~ '^[0-9a-f]{64}$'),
  evidence_bytes BIGINT NOT NULL CHECK(evidence_bytes BETWEEN 1 AND 50000000),
  observed_at TIMESTAMPTZ NOT NULL,
  verification_event JSONB NOT NULL, event_hash TEXT NOT NULL CHECK(event_hash ~ '^[0-9a-f]{64}$'),
  PRIMARY KEY (tenant_id,event_id), UNIQUE (tenant_id,receipt_id,logical_verification_key),
  UNIQUE (tenant_id,evidence_storage_ref),
  FOREIGN KEY (tenant_id,receipt_id) REFERENCES sketch_publication_receipts(tenant_id,receipt_id),
  FOREIGN KEY (tenant_id,verification_task_id) REFERENCES max_durable_execution_tasks(tenant_id,id),
  FOREIGN KEY (tenant_id,publication_task_id) REFERENCES max_durable_execution_tasks(tenant_id,id),
  CHECK (verification_task_id <> publication_task_id)
);
CREATE INDEX IF NOT EXISTS sketch_publication_verification_by_receipt
  ON sketch_publication_verification_events(tenant_id,receipt_id,observed_at DESC);
CREATE OR REPLACE FUNCTION sketch_publication_receipt_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Sketch publication receipt history is append-only'; END $$;
DROP TRIGGER IF EXISTS sketch_publication_receipts_immutable ON sketch_publication_receipts;
CREATE TRIGGER sketch_publication_receipts_immutable BEFORE UPDATE OR DELETE ON sketch_publication_receipts
  FOR EACH ROW EXECUTE FUNCTION sketch_publication_receipt_immutable();
DROP TRIGGER IF EXISTS sketch_publication_verifications_immutable ON sketch_publication_verification_events;
CREATE TRIGGER sketch_publication_verifications_immutable BEFORE UPDATE OR DELETE ON sketch_publication_verification_events
  FOR EACH ROW EXECUTE FUNCTION sketch_publication_receipt_immutable();
COMMIT;
