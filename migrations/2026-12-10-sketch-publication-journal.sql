-- SKETCH-IMPLEMENT-008: additive isolated-test schema definition. Operator-applied only.
-- Do not apply to production while the Max objective dispatch guard and Phase 2
-- publication-receipt artifact binding remain unresolved.
BEGIN;
CREATE TABLE IF NOT EXISTS sketch_publication_events (
  event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  objective_id TEXT NOT NULL,
  site_id TEXT NOT NULL,
  source_revision_id TEXT NOT NULL,
  candidate_hash TEXT NOT NULL CHECK (candidate_hash ~ '^[0-9a-f]{64}$'),
  approval_hash TEXT NOT NULL CHECK (approval_hash ~ '^[0-9a-f]{64}$'),
  state TEXT NOT NULL CHECK (state IN ('prepared','awaiting_approval','approved','submitted','provider_acknowledged','live_unverified','verified','failed','uncertain','rollback_under_review')),
  detail JSONB NOT NULL,
  detail_hash TEXT NOT NULL CHECK (detail_hash ~ '^[0-9a-f]{64}$'),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (tenant_id, site_id, source_revision_id)
    REFERENCES sketch_revisions(tenant_id, site_id, revision_id)
);
CREATE INDEX IF NOT EXISTS sketch_publication_events_lookup
  ON sketch_publication_events(tenant_id, candidate_hash, event_id DESC);
CREATE OR REPLACE FUNCTION sketch_publication_forbid_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Sketch publication evidence is append-only'; END $$;
DROP TRIGGER IF EXISTS sketch_publication_events_immutable ON sketch_publication_events;
CREATE TRIGGER sketch_publication_events_immutable BEFORE UPDATE OR DELETE ON sketch_publication_events
  FOR EACH ROW EXECUTE FUNCTION sketch_publication_forbid_mutation();
COMMIT;
