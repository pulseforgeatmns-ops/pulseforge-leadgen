-- LIVING-WORKSPACE-INTEGRATION-004C. Additive and deliberately unapplied.
-- Content review never authorizes AMO execution or outbound sending.
BEGIN;
SELECT pg_advisory_xact_lock(20261214, 4);

CREATE TABLE living_workspace_email_drafts (
  tenant_id INTEGER NOT NULL REFERENCES clients(id) ON DELETE RESTRICT,
  id TEXT NOT NULL CHECK (length(id) BETWEEN 1 AND 160),
  origin_actor_id INTEGER NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
  mission_ref TEXT,
  recipient_ref UUID,
  current_revision_id CHAR(64),
  created_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL,
  provenance JSONB NOT NULL CHECK (jsonb_typeof(provenance) = 'object'),
  create_request_key TEXT NOT NULL CHECK (length(create_request_key) BETWEEN 1 AND 160),
  create_request_digest CHAR(64) NOT NULL CHECK (create_request_digest ~ '^[0-9a-f]{64}$'),
  PRIMARY KEY (tenant_id, id),
  UNIQUE (tenant_id, origin_actor_id, create_request_key),
  CHECK (updated_at >= created_at),
  CHECK (current_revision_id IS NULL OR current_revision_id ~ '^[0-9a-f]{64}$')
);
CREATE INDEX living_workspace_email_drafts_tenant_updated_idx
  ON living_workspace_email_drafts (tenant_id, updated_at DESC, id);
CREATE INDEX living_workspace_email_drafts_actor_updated_idx
  ON living_workspace_email_drafts (tenant_id, origin_actor_id, updated_at DESC);

CREATE TABLE living_workspace_email_revisions (
  tenant_id INTEGER NOT NULL,
  artifact_id TEXT NOT NULL,
  id CHAR(64) NOT NULL CHECK (id ~ '^[0-9a-f]{64}$'),
  revision_number INTEGER NOT NULL CHECK (revision_number >= 1),
  previous_revision_id CHAR(64),
  content JSONB NOT NULL CHECK (jsonb_typeof(content) = 'object'),
  content_digest CHAR(64) NOT NULL CHECK (content_digest ~ '^[0-9a-f]{64}$'),
  recipient_evidence JSONB NOT NULL CHECK (jsonb_typeof(recipient_evidence) = 'object'),
  author_actor_id INTEGER NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
  created_at TIMESTAMPTZ NOT NULL,
  provenance JSONB NOT NULL CHECK (jsonb_typeof(provenance) = 'object'),
  mutation_key TEXT NOT NULL CHECK (length(mutation_key) BETWEEN 1 AND 160),
  mutation_digest CHAR(64) NOT NULL CHECK (mutation_digest ~ '^[0-9a-f]{64}$'),
  PRIMARY KEY (tenant_id, artifact_id, id),
  UNIQUE (tenant_id, artifact_id, revision_number),
  UNIQUE (tenant_id, artifact_id, mutation_key),
  FOREIGN KEY (tenant_id, artifact_id)
    REFERENCES living_workspace_email_drafts (tenant_id, id) ON DELETE RESTRICT,
  FOREIGN KEY (tenant_id, artifact_id, previous_revision_id)
    REFERENCES living_workspace_email_revisions (tenant_id, artifact_id, id) ON DELETE RESTRICT,
  CHECK ((revision_number = 1) = (previous_revision_id IS NULL)),
  CHECK (previous_revision_id IS NULL OR previous_revision_id ~ '^[0-9a-f]{64}$')
);
CREATE INDEX living_workspace_email_revisions_history_idx
  ON living_workspace_email_revisions (tenant_id, artifact_id, revision_number DESC);

ALTER TABLE living_workspace_email_drafts
  ADD CONSTRAINT living_workspace_email_drafts_current_revision_fk
  FOREIGN KEY (tenant_id, id, current_revision_id)
  REFERENCES living_workspace_email_revisions (tenant_id, artifact_id, id)
  DEFERRABLE INITIALLY IMMEDIATE;

CREATE TABLE living_workspace_email_content_reviews (
  tenant_id INTEGER NOT NULL,
  artifact_id TEXT NOT NULL,
  id CHAR(64) NOT NULL CHECK (id ~ '^[0-9a-f]{64}$'),
  revision_id CHAR(64) NOT NULL,
  content_digest CHAR(64) NOT NULL CHECK (content_digest ~ '^[0-9a-f]{64}$'),
  recipient_ref UUID NOT NULL,
  recipient_evidence_version TEXT NOT NULL CHECK (length(recipient_evidence_version) BETWEEN 1 AND 160),
  recipient_evidence_digest CHAR(64) NOT NULL CHECK (recipient_evidence_digest ~ '^[0-9a-f]{64}$'),
  reviewer_actor_id INTEGER NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
  reviewer_role TEXT NOT NULL CHECK (reviewer_role IN ('admin', 'manager')),
  decision TEXT NOT NULL DEFAULT 'approved' CHECK (decision = 'approved'),
  reviewed_at TIMESTAMPTZ NOT NULL,
  authority_scope TEXT NOT NULL DEFAULT 'content_review_only' CHECK (authority_scope = 'content_review_only'),
  send_authority BOOLEAN NOT NULL DEFAULT false CHECK (send_authority = false),
  review_request_key TEXT NOT NULL CHECK (length(review_request_key) BETWEEN 1 AND 160),
  PRIMARY KEY (tenant_id, artifact_id, id),
  UNIQUE (tenant_id, artifact_id, revision_id),
  UNIQUE (tenant_id, artifact_id, review_request_key),
  FOREIGN KEY (tenant_id, artifact_id, revision_id)
    REFERENCES living_workspace_email_revisions (tenant_id, artifact_id, id) ON DELETE RESTRICT
);
CREATE INDEX living_workspace_email_reviews_history_idx
  ON living_workspace_email_content_reviews (tenant_id, artifact_id, reviewed_at DESC);

CREATE TABLE living_workspace_email_audit (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id INTEGER NOT NULL,
  artifact_id TEXT NOT NULL,
  revision_id CHAR(64),
  content_digest CHAR(64),
  recipient_ref UUID,
  recipient_evidence_version TEXT,
  recipient_evidence_digest CHAR(64),
  actor_id INTEGER NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
  event TEXT NOT NULL CHECK (event IN
    ('created', 'revision_created', 'evidence_refreshed', 'review_approved', 'review_refused')),
  decision TEXT,
  receipt_id CHAR(64),
  request_key TEXT,
  reason_code TEXT,
  at TIMESTAMPTZ NOT NULL DEFAULT now(),
  FOREIGN KEY (tenant_id, artifact_id)
    REFERENCES living_workspace_email_drafts (tenant_id, id) ON DELETE RESTRICT
);
CREATE INDEX living_workspace_email_audit_artifact_idx
  ON living_workspace_email_audit (tenant_id, artifact_id, at DESC, id);
CREATE INDEX living_workspace_email_audit_event_idx
  ON living_workspace_email_audit (tenant_id, event, at DESC);

-- Table owners and application roles cannot bypass the history contract with
-- ordinary UPDATE/DELETE. Controlled privacy erasure requires separate review.
CREATE FUNCTION living_workspace_email_reject_history_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'living_workspace_history_immutable' USING ERRCODE = 'P0001';
END;
$$;
CREATE TRIGGER living_workspace_email_revision_immutable
  BEFORE UPDATE OR DELETE ON living_workspace_email_revisions
  FOR EACH ROW EXECUTE FUNCTION living_workspace_email_reject_history_change();
CREATE TRIGGER living_workspace_email_review_immutable
  BEFORE UPDATE OR DELETE ON living_workspace_email_content_reviews
  FOR EACH ROW EXECUTE FUNCTION living_workspace_email_reject_history_change();
CREATE TRIGGER living_workspace_email_audit_immutable
  BEFORE UPDATE OR DELETE ON living_workspace_email_audit
  FOR EACH ROW EXECUTE FUNCTION living_workspace_email_reject_history_change();
REVOKE UPDATE, DELETE ON living_workspace_email_revisions,
  living_workspace_email_content_reviews, living_workspace_email_audit FROM PUBLIC;
REVOKE DELETE ON living_workspace_email_drafts FROM PUBLIC;

COMMIT;
