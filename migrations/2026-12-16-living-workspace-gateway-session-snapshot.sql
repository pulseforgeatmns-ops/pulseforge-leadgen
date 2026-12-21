-- 004S additive, one-time, unapplied. Apply only after 004R under the
-- migration owner. The owner needs SELECT and UPDATE on the existing session
-- table solely to lock the row; the gateway receives EXECUTE, never table DML.
BEGIN;
SELECT pg_advisory_xact_lock(20261216, 19);
DO $$ BEGIN
  IF current_user <> 'lw_migration_owner' THEN
    RAISE EXCEPTION 'living_workspace_gateway_migration_owner_required';
  END IF;
  IF NOT has_table_privilege(current_user,'public.session','SELECT')
    OR NOT has_table_privilege(current_user,'public.session','UPDATE') THEN
    RAISE EXCEPTION 'living_workspace_gateway_session_lock_privilege_missing';
  END IF;
  IF to_regclass('public.living_workspace_gateway_claims') IS NULL THEN
    RAISE EXCEPTION 'living_workspace_gateway_004r_required';
  END IF;
END $$;
CREATE FUNCTION living_workspace_gateway_session_snapshot(p_sid text)
RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE s jsonb;
BEGIN
  IF p_sid IS NULL OR length(p_sid) NOT BETWEEN 1 AND 512 THEN RETURN NULL; END IF;
  SELECT sess::jsonb INTO s FROM public."session"
    WHERE sid=p_sid AND expire>clock_timestamp() FOR SHARE;
  IF s IS NULL THEN RETURN NULL; END IF;
  RETURN jsonb_build_object('authenticated',s->'authenticated',
    'user',jsonb_build_object('id',s#>'{user,id}',
      'role',s#>'{user,role}','client_id',s#>'{user,client_id}',
      'password_change_required',s#>'{user,password_change_required}',
      'email_verified',s#>'{user,email_verified}'),
    'active_client_id',s->'active_client_id',
    'impersonation',s->'impersonation','credentialTag',s->'credentialTag',
    'cookie',s->'cookie','remembered',s->'remembered');
END;
$$;
REVOKE ALL ON FUNCTION living_workspace_gateway_session_snapshot(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION living_workspace_gateway_session_snapshot(text)
  TO lw_gateway_runtime;
COMMIT;
