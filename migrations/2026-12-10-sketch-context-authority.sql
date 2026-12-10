-- SKETCH-INTEGRATION-IMPLEMENT-003. Additive, operator-applied only.
-- Grants are immutable; revocation is a separate append-only fact. No grant
-- writer, production source mapping, feature flag or provider is installed.
BEGIN;
CREATE TABLE IF NOT EXISTS sketch_context_grants (
  tenant_id TEXT NOT NULL,
  site_id TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('site_target','brand','paige_website','evidence','direction','constraints','budget','objective')),
  grant_ref TEXT NOT NULL,
  version TEXT NOT NULL,
  objective_id TEXT NOT NULL,
  environment_id TEXT NOT NULL,
  issuer TEXT NOT NULL,
  content JSONB NOT NULL,
  content_hash TEXT NOT NULL CHECK (content_hash ~ '^[a-f0-9]{64}$'),
  approved_at TIMESTAMPTZ NOT NULL,
  expires_at TIMESTAMPTZ,
  synthetic BOOLEAN NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id,site_id,kind,grant_ref),
  UNIQUE (tenant_id,site_id,kind,content_hash),
  FOREIGN KEY (tenant_id,site_id) REFERENCES sketch_sites(tenant_id,site_id),
  CHECK (kind <> 'paige_website' OR issuer='paige'),
  CHECK (expires_at IS NULL OR expires_at > approved_at)
);
CREATE TABLE IF NOT EXISTS sketch_context_grant_revocations (
  tenant_id TEXT NOT NULL, site_id TEXT NOT NULL, kind TEXT NOT NULL,
  grant_ref TEXT NOT NULL, revoked_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  reason TEXT NOT NULL,
  PRIMARY KEY (tenant_id,site_id,kind,grant_ref),
  FOREIGN KEY (tenant_id,site_id,kind,grant_ref)
    REFERENCES sketch_context_grants(tenant_id,site_id,kind,grant_ref)
);
CREATE TABLE IF NOT EXISTS sketch_role_grants (
  tenant_id TEXT NOT NULL, site_id TEXT NOT NULL, actor_id TEXT NOT NULL,
  role TEXT NOT NULL, operation TEXT NOT NULL CHECK (operation IN (
    'design_objective_admission','site_design','site_revision','visual_evaluation',
    'artifact_review','creative_window_closure')),
  capability TEXT,
  objective_id TEXT NOT NULL,
  approved_at TIMESTAMPTZ NOT NULL,
  expires_at TIMESTAMPTZ,
  synthetic BOOLEAN NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id,site_id,actor_id,operation,objective_id),
  FOREIGN KEY (tenant_id,site_id) REFERENCES sketch_sites(tenant_id,site_id),
  CHECK ((operation='design_objective_admission' OR operation IN ('artifact_review','creative_window_closure')) = (capability IS NULL)),
  CHECK (capability IS NULL OR capability=operation),
  CHECK (expires_at IS NULL OR expires_at > approved_at)
);
CREATE TABLE IF NOT EXISTS sketch_role_grant_revocations (
  tenant_id TEXT NOT NULL, site_id TEXT NOT NULL, actor_id TEXT NOT NULL,
  operation TEXT NOT NULL, objective_id TEXT NOT NULL,
  revoked_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), reason TEXT NOT NULL,
  PRIMARY KEY (tenant_id,site_id,actor_id,operation,objective_id),
  FOREIGN KEY (tenant_id,site_id,actor_id,operation,objective_id)
    REFERENCES sketch_role_grants(tenant_id,site_id,actor_id,operation,objective_id)
);
-- A revocation takes the same grant row lock held by admission readers.
-- Readers check revocation in a subsequent READ COMMITTED statement, so an
-- admission and revocation have one definite order.
CREATE OR REPLACE FUNCTION sketch_context_revocation_lock() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM 1 FROM sketch_context_grants WHERE tenant_id=NEW.tenant_id AND site_id=NEW.site_id
    AND kind=NEW.kind AND grant_ref=NEW.grant_ref FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'Sketch context grant missing for revocation'; END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS sketch_context_revocation_lock ON sketch_context_grant_revocations;
CREATE TRIGGER sketch_context_revocation_lock BEFORE INSERT ON sketch_context_grant_revocations
  FOR EACH ROW EXECUTE FUNCTION sketch_context_revocation_lock();
CREATE OR REPLACE FUNCTION sketch_role_revocation_lock() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM 1 FROM sketch_role_grants WHERE tenant_id=NEW.tenant_id AND site_id=NEW.site_id
    AND actor_id=NEW.actor_id AND operation=NEW.operation AND objective_id=NEW.objective_id FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'Sketch role grant missing for revocation'; END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS sketch_role_revocation_lock ON sketch_role_grant_revocations;
CREATE TRIGGER sketch_role_revocation_lock BEFORE INSERT ON sketch_role_grant_revocations
  FOR EACH ROW EXECUTE FUNCTION sketch_role_revocation_lock();
CREATE OR REPLACE FUNCTION sketch_context_grant_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Sketch authority history is immutable'; END $$;
DROP TRIGGER IF EXISTS sketch_context_grants_immutable ON sketch_context_grants;
CREATE TRIGGER sketch_context_grants_immutable BEFORE UPDATE OR DELETE ON sketch_context_grants
  FOR EACH ROW EXECUTE FUNCTION sketch_context_grant_immutable();
DROP TRIGGER IF EXISTS sketch_context_grant_revocations_immutable ON sketch_context_grant_revocations;
CREATE TRIGGER sketch_context_grant_revocations_immutable BEFORE UPDATE OR DELETE ON sketch_context_grant_revocations
  FOR EACH ROW EXECUTE FUNCTION sketch_context_grant_immutable();
DROP TRIGGER IF EXISTS sketch_role_grants_immutable ON sketch_role_grants;
CREATE TRIGGER sketch_role_grants_immutable BEFORE UPDATE OR DELETE ON sketch_role_grants
  FOR EACH ROW EXECUTE FUNCTION sketch_context_grant_immutable();
DROP TRIGGER IF EXISTS sketch_role_grant_revocations_immutable ON sketch_role_grant_revocations;
CREATE TRIGGER sketch_role_grant_revocations_immutable BEFORE UPDATE OR DELETE ON sketch_role_grant_revocations
  FOR EACH ROW EXECUTE FUNCTION sketch_context_grant_immutable();
COMMIT;
