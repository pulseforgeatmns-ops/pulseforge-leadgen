-- SKETCH-IMPLEMENT-002. Operator-applied only; never run at startup.
-- Production prerequisites and retention/provider policy require separate approval.
BEGIN;
CREATE TABLE IF NOT EXISTS sketch_sites (
  tenant_id TEXT NOT NULL, site_id TEXT NOT NULL, objective_id TEXT NOT NULL,
  current_revision_id TEXT, approved_revision_id TEXT,
  pointer_version BIGINT NOT NULL DEFAULT 0 CHECK (pointer_version >= 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, site_id)
);
CREATE TABLE IF NOT EXISTS sketch_revisions (
  tenant_id TEXT NOT NULL, site_id TEXT NOT NULL, revision_id TEXT NOT NULL,
  parent_revision_id TEXT, objective_id TEXT NOT NULL, task_id TEXT NOT NULL,
  delegation_id TEXT NOT NULL, fence_epoch BIGINT NOT NULL CHECK (fence_epoch >= 0),
  logical_key TEXT NOT NULL, input_fingerprint TEXT NOT NULL CHECK (input_fingerprint ~ '^[0-9a-f]{64}$'),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, site_id, revision_id),
  UNIQUE (tenant_id, site_id, logical_key),
  FOREIGN KEY (tenant_id, site_id) REFERENCES sketch_sites(tenant_id, site_id),
  FOREIGN KEY (tenant_id, site_id, parent_revision_id) REFERENCES sketch_revisions(tenant_id, site_id, revision_id),
  CHECK (parent_revision_id IS NULL OR parent_revision_id <> revision_id)
);
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'sketch_sites_current_revision_fk') THEN
    ALTER TABLE sketch_sites ADD CONSTRAINT sketch_sites_current_revision_fk
      FOREIGN KEY (tenant_id, site_id, current_revision_id) REFERENCES sketch_revisions(tenant_id, site_id, revision_id);
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'sketch_sites_approved_revision_fk') THEN
    ALTER TABLE sketch_sites ADD CONSTRAINT sketch_sites_approved_revision_fk
      FOREIGN KEY (tenant_id, site_id, approved_revision_id) REFERENCES sketch_revisions(tenant_id, site_id, revision_id);
  END IF;
END $$;
CREATE TABLE IF NOT EXISTS sketch_blob_refs (
  tenant_id TEXT NOT NULL, blob_id TEXT NOT NULL, sha256 TEXT NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
  byte_length BIGINT NOT NULL CHECK (byte_length BETWEEN 0 AND 50000000),
  mime_type TEXT NOT NULL, storage_ref TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('staged','committed')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, blob_id), UNIQUE (storage_ref)
);
CREATE TABLE IF NOT EXISTS sketch_artifacts (
  tenant_id TEXT NOT NULL, site_id TEXT NOT NULL, revision_id TEXT NOT NULL,
  artifact_id TEXT NOT NULL, blob_id TEXT NOT NULL, kind TEXT NOT NULL CHECK (kind IN (
    'creative_brief','design_concept','source_bundle','rendered_preview','evaluation','approval_record','publication_receipt')),
  logical_key TEXT NOT NULL, manifest JSONB NOT NULL,
  manifest_hash TEXT NOT NULL CHECK (manifest_hash ~ '^[0-9a-f]{64}$'),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, artifact_id), UNIQUE (tenant_id, site_id, revision_id, logical_key),
  FOREIGN KEY (tenant_id, site_id, revision_id) REFERENCES sketch_revisions(tenant_id, site_id, revision_id),
  FOREIGN KEY (tenant_id, blob_id) REFERENCES sketch_blob_refs(tenant_id, blob_id)
);
CREATE INDEX IF NOT EXISTS sketch_artifacts_revision_idx ON sketch_artifacts(tenant_id, site_id, revision_id, created_at);
CREATE TABLE IF NOT EXISTS sketch_artifact_events (
  event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id TEXT NOT NULL, site_id TEXT NOT NULL, revision_id TEXT,
  event_type TEXT NOT NULL, event_key TEXT NOT NULL, detail JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, site_id, event_key),
  FOREIGN KEY (tenant_id, site_id) REFERENCES sketch_sites(tenant_id, site_id),
  FOREIGN KEY (tenant_id, site_id, revision_id) REFERENCES sketch_revisions(tenant_id, site_id, revision_id)
);
CREATE TABLE IF NOT EXISTS sketch_studio_views (
  tenant_id TEXT NOT NULL, actor_id TEXT NOT NULL, site_id TEXT NOT NULL,
  objective_id TEXT NOT NULL, snapshot JSONB NOT NULL, version BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, actor_id, site_id),
  FOREIGN KEY (tenant_id, site_id) REFERENCES sketch_sites(tenant_id, site_id)
);
-- Content and history never change in place. Site pointers and presentation views
-- are the only mutable rows; all updates to those use compare-and-set in the store.
CREATE OR REPLACE FUNCTION sketch_immutable_row_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Sketch immutable row: %', TG_TABLE_NAME; END $$;
CREATE OR REPLACE FUNCTION sketch_blob_identity_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN RAISE EXCEPTION 'Sketch blob refs are retained'; END IF;
  IF OLD.tenant_id IS DISTINCT FROM NEW.tenant_id OR OLD.blob_id IS DISTINCT FROM NEW.blob_id
    OR OLD.sha256 IS DISTINCT FROM NEW.sha256 OR OLD.byte_length IS DISTINCT FROM NEW.byte_length
    OR OLD.mime_type IS DISTINCT FROM NEW.mime_type OR OLD.storage_ref IS DISTINCT FROM NEW.storage_ref
    OR OLD.state = 'committed' OR NEW.state <> 'committed' THEN
    RAISE EXCEPTION 'Sketch blob identity is immutable';
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS sketch_blob_identity ON sketch_blob_refs;
CREATE TRIGGER sketch_blob_identity BEFORE UPDATE OR DELETE ON sketch_blob_refs
  FOR EACH ROW EXECUTE FUNCTION sketch_blob_identity_guard();
DROP TRIGGER IF EXISTS sketch_revisions_immutable ON sketch_revisions;
CREATE TRIGGER sketch_revisions_immutable BEFORE UPDATE OR DELETE ON sketch_revisions
  FOR EACH ROW EXECUTE FUNCTION sketch_immutable_row_guard();
DROP TRIGGER IF EXISTS sketch_artifacts_immutable ON sketch_artifacts;
CREATE TRIGGER sketch_artifacts_immutable BEFORE UPDATE OR DELETE ON sketch_artifacts
  FOR EACH ROW EXECUTE FUNCTION sketch_immutable_row_guard();
DROP TRIGGER IF EXISTS sketch_events_immutable ON sketch_artifact_events;
CREATE TRIGGER sketch_events_immutable BEFORE UPDATE OR DELETE ON sketch_artifact_events
  FOR EACH ROW EXECUTE FUNCTION sketch_immutable_row_guard();
COMMIT;
