-- Safe only for an unused, empty installation. Do not erase governed history.
BEGIN;
SELECT pg_advisory_xact_lock(20261214, 4);
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM living_workspace_email_drafts LIMIT 1)
    OR EXISTS (SELECT 1 FROM living_workspace_email_revisions LIMIT 1)
    OR EXISTS (SELECT 1 FROM living_workspace_email_content_reviews LIMIT 1)
    OR EXISTS (SELECT 1 FROM living_workspace_email_audit LIMIT 1) THEN
    RAISE EXCEPTION 'living_workspace_history_exists';
  END IF;
END;
$$;
DROP TABLE living_workspace_email_audit;
DROP TABLE living_workspace_email_content_reviews;
ALTER TABLE living_workspace_email_drafts DROP CONSTRAINT living_workspace_email_drafts_current_revision_fk;
DROP TABLE living_workspace_email_revisions;
DROP TABLE living_workspace_email_drafts;
DROP FUNCTION living_workspace_email_reject_history_change();
COMMIT;
