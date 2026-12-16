-- Only an unused installation may be removed. Never delete claim/audit history.
BEGIN;
SELECT pg_advisory_xact_lock(20261215, 18);
DO $$ BEGIN
  IF current_user <> 'lw_migration_owner' THEN
    RAISE EXCEPTION 'living_workspace_gateway_migration_owner_required';
  END IF;
  IF EXISTS (SELECT 1 FROM living_workspace_gateway_public_keys LIMIT 1)
    OR EXISTS (SELECT 1 FROM living_workspace_gateway_key_events LIMIT 1)
    OR EXISTS (SELECT 1 FROM living_workspace_gateway_claims LIMIT 1)
    OR EXISTS (SELECT 1 FROM living_workspace_gateway_human_events LIMIT 1)
    OR EXISTS (SELECT 1 FROM living_workspace_gateway_audit LIMIT 1) THEN
    RAISE EXCEPTION 'living_workspace_gateway_history_exists';
  END IF;
END $$;
DROP TABLE living_workspace_gateway_audit;
DROP TABLE living_workspace_gateway_human_events;
DROP TABLE living_workspace_gateway_claims;
DROP TABLE living_workspace_gateway_key_events;
DROP TABLE living_workspace_gateway_public_keys;
DROP FUNCTION living_workspace_gateway_record_key_change();
DROP FUNCTION living_workspace_gateway_reject_history_change();
DROP FUNCTION living_workspace_gateway_crm_snapshot(integer,uuid);
COMMIT;
