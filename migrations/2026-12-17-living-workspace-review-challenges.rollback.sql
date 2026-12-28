-- Guarded empty-installation rollback only. Historical challenges and
-- invalidation evidence are never deleted by an automated rollback.
BEGIN;
SELECT pg_advisory_xact_lock(20261217, 20);
DO $$ BEGIN
  IF current_user <> 'lw_migration_owner' THEN
    RAISE EXCEPTION 'living_workspace_challenge_owner_required';
  END IF;
  IF EXISTS (SELECT 1 FROM living_workspace_review_challenges LIMIT 1) THEN
    RAISE EXCEPTION 'living_workspace_challenge_history_exists';
  END IF;
END $$;
DROP TABLE living_workspace_review_challenges;
DROP FUNCTION living_workspace_review_challenge_guard();
COMMIT;
