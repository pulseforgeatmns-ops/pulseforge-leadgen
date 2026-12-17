-- 004T additive, one-time, deliberately unapplied. Provision the distinct
-- lw_challenge_runtime role before applying as lw_migration_owner. No cleanup
-- scheduler, expiry deletion, review approval or outbound grant is created.
BEGIN;
SELECT pg_advisory_xact_lock(20261217, 20);
DO $$ BEGIN
  IF current_user <> 'lw_migration_owner'
    OR NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='lw_challenge_runtime') THEN
    RAISE EXCEPTION 'living_workspace_challenge_roles_required';
  END IF;
  IF to_regclass('public.living_workspace_email_drafts') IS NULL
    OR (SELECT relowner FROM pg_class WHERE oid='public.living_workspace_email_drafts'::regclass)
      <> 'lw_migration_owner'::regrole THEN
    RAISE EXCEPTION 'living_workspace_challenge_draft_owner_required';
  END IF;
END $$;

CREATE TABLE living_workspace_review_challenges (
  tenant_id INTEGER NOT NULL,
  challenge_id CHAR(48) NOT NULL CHECK (challenge_id ~ '^[0-9a-f]{48}$'),
  actor_id INTEGER NOT NULL,
  session_binding_digest CHAR(64) NOT NULL CHECK (session_binding_digest ~ '^[0-9a-f]{64}$'),
  actor_role TEXT NOT NULL CHECK (actor_role IN ('admin','manager')),
  artifact_id TEXT NOT NULL,
  revision_id CHAR(64) NOT NULL CHECK (revision_id ~ '^[0-9a-f]{64}$'),
  content_digest CHAR(64) NOT NULL CHECK (content_digest ~ '^[0-9a-f]{64}$'),
  recipient_ref UUID NOT NULL,
  recipient_evidence_version TEXT NOT NULL CHECK (length(recipient_evidence_version) BETWEEN 1 AND 160),
  recipient_evidence_digest CHAR(64) NOT NULL CHECK (recipient_evidence_digest ~ '^[0-9a-f]{64}$'),
  csrf_digest CHAR(64) NOT NULL CHECK (csrf_digest ~ '^[0-9a-f]{64}$'),
  review_request_key TEXT NOT NULL CHECK (length(review_request_key) BETWEEN 1 AND 160),
  created_at TIMESTAMPTZ NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  consumed_at TIMESTAMPTZ,
  outcome TEXT CHECK (outcome IN ('consumed_pending','control_confirmed',
    'control_refused','expired','issuer_refused','gateway_refused',
    'gateway_uncertain','gateway_committed','invalidated_session',
    'invalidated_tenant','invalidated_authority')),
  audit_correlation_id CHAR(48) NOT NULL,
  PRIMARY KEY (tenant_id,challenge_id),
  UNIQUE (challenge_id),
  FOREIGN KEY (tenant_id,artifact_id)
    REFERENCES living_workspace_email_drafts(tenant_id,id) ON DELETE RESTRICT,
  CHECK (expires_at > created_at AND expires_at <= created_at + interval '5 minutes'),
  CHECK ((consumed_at IS NULL) = (outcome IS NULL)),
  CHECK (audit_correlation_id=challenge_id)
);
CREATE INDEX living_workspace_review_challenges_session_open_idx
  ON living_workspace_review_challenges(tenant_id,session_binding_digest)
  WHERE consumed_at IS NULL;
CREATE INDEX living_workspace_review_challenges_actor_created_idx
  ON living_workspace_review_challenges(tenant_id,actor_id,created_at DESC);

CREATE FUNCTION living_workspace_review_challenge_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
  IF TG_OP='DELETE' THEN
    RAISE EXCEPTION 'living_workspace_challenge_history_immutable';
  END IF;
  IF (NEW.tenant_id,NEW.challenge_id,NEW.actor_id,NEW.session_binding_digest,
      NEW.actor_role,NEW.artifact_id,NEW.revision_id,NEW.content_digest,
      NEW.recipient_ref,NEW.recipient_evidence_version,
      NEW.recipient_evidence_digest,NEW.csrf_digest,NEW.review_request_key,
      NEW.created_at,NEW.expires_at,NEW.audit_correlation_id)
    IS DISTINCT FROM
    (OLD.tenant_id,OLD.challenge_id,OLD.actor_id,OLD.session_binding_digest,
      OLD.actor_role,OLD.artifact_id,OLD.revision_id,OLD.content_digest,
      OLD.recipient_ref,OLD.recipient_evidence_version,
      OLD.recipient_evidence_digest,OLD.csrf_digest,OLD.review_request_key,
      OLD.created_at,OLD.expires_at,OLD.audit_correlation_id) THEN
    RAISE EXCEPTION 'living_workspace_challenge_binding_immutable';
  END IF;
  IF OLD.consumed_at IS NULL THEN
    IF NEW.consumed_at IS NULL OR NEW.outcome NOT IN
      ('consumed_pending','invalidated_session','invalidated_tenant','invalidated_authority') THEN
      RAISE EXCEPTION 'living_workspace_challenge_transition_refused';
    END IF;
  ELSIF OLD.outcome IN ('consumed_pending','control_confirmed') THEN
    IF NEW.consumed_at IS DISTINCT FROM OLD.consumed_at
      OR NEW.outcome NOT IN ('control_confirmed','control_refused','expired',
        'issuer_refused','gateway_refused','gateway_uncertain','gateway_committed')
      OR (OLD.outcome='control_confirmed' AND NEW.outcome IN
        ('control_refused','expired')) THEN
      RAISE EXCEPTION 'living_workspace_challenge_transition_refused';
    END IF;
  ELSE
    RAISE EXCEPTION 'living_workspace_challenge_terminal';
  END IF;
  RETURN NEW;
END;
$$;
CREATE TRIGGER living_workspace_review_challenge_immutable
  BEFORE UPDATE OR DELETE ON living_workspace_review_challenges
  FOR EACH ROW EXECUTE FUNCTION living_workspace_review_challenge_guard();
REVOKE ALL ON FUNCTION living_workspace_review_challenge_guard() FROM PUBLIC;
REVOKE ALL ON living_workspace_review_challenges FROM PUBLIC,lw_app_runtime,lw_gateway_runtime;
GRANT USAGE ON SCHEMA public TO lw_challenge_runtime;
GRANT SELECT,INSERT ON living_workspace_review_challenges TO lw_challenge_runtime;
GRANT UPDATE (consumed_at,outcome) ON living_workspace_review_challenges TO lw_challenge_runtime;
COMMIT;
