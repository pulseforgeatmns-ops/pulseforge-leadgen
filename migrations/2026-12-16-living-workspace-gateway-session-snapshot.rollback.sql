-- Guarded rollback removes only this function. It does not restore any
-- ordinary-runtime governed draft privileges.
BEGIN;
SELECT pg_advisory_xact_lock(20261216, 19);
DO $$ BEGIN
  IF current_user <> 'lw_migration_owner' THEN
    RAISE EXCEPTION 'living_workspace_gateway_migration_owner_required';
  END IF;
  IF EXISTS (SELECT 1 FROM living_workspace_gateway_claims LIMIT 1) THEN
    RAISE EXCEPTION 'living_workspace_gateway_history_exists';
  END IF;
END $$;
DROP FUNCTION living_workspace_gateway_session_snapshot(text);
COMMIT;
