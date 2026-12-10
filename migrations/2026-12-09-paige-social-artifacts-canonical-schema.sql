-- PAIGE-P0-004: canonical owner of the Paige social-content artifact table.
-- Until now this table was created only by SocialContentStore.ensureSocialContentArtifactsTable()
-- at runtime; the 2026-09-18 and 2026-09-24 migrations only ALTER it, so a database built from
-- migrations alone had no table to alter. This file closes that gap and is the owner from now on.
--
-- Additive and idempotent: CREATE ... IF NOT EXISTS only. No data change, no backfill, no
-- UPDATE. (The legacy-state backfill stays in 2026-09-18 and is run once, not on every call.)
-- Apply order: 2026-12-09 BEFORE 2026-09-18 / 2026-09-24 on a fresh database; on production
-- (table already present) the order is immaterial and every statement is a no-op or an index add.
-- Rollback: none by design. Dropping this table would destroy approval and publication evidence.

CREATE TABLE IF NOT EXISTS paige_social_content_artifacts (
  id UUID PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  client_id INTEGER NOT NULL,
  platform TEXT NOT NULL,
  content_objective TEXT,
  mission_id TEXT,
  company_name TEXT,
  content_type TEXT,
  label TEXT NOT NULL,
  body TEXT NOT NULL,
  meta JSONB NOT NULL DEFAULT '{}'::jsonb,
  provenance JSONB NOT NULL DEFAULT '{}'::jsonb,
  approval_state TEXT NOT NULL DEFAULT 'PENDING_APPROVAL',
  pending_comment_id UUID,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT paige_social_content_artifacts_approval_state_check
    CHECK (approval_state IN ('DRAFT', 'PENDING_APPROVAL', 'APPROVED', 'REJECTED', 'PUBLISHED'))
);

ALTER TABLE paige_social_content_artifacts
  ADD COLUMN IF NOT EXISTS approval_binding JSONB,
  ADD COLUMN IF NOT EXISTS publication JSONB NOT NULL DEFAULT '{}'::jsonb,
  ADD COLUMN IF NOT EXISTS source_type TEXT NOT NULL DEFAULT 'unknown',
  ADD COLUMN IF NOT EXISTS business_id TEXT,
  ADD COLUMN IF NOT EXISTS media_refs JSONB,
  ADD COLUMN IF NOT EXISTS publish_state TEXT NOT NULL DEFAULT 'NOT_PUBLISHED',
  ADD COLUMN IF NOT EXISTS rejection_reason TEXT,
  ADD COLUMN IF NOT EXISTS publish_error TEXT,
  ADD COLUMN IF NOT EXISTS published_url TEXT,
  ADD COLUMN IF NOT EXISTS approved_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS rejected_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS published_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS paige_social_content_artifacts_tenant_client_idx
  ON paige_social_content_artifacts (tenant_id, client_id, created_at DESC);
