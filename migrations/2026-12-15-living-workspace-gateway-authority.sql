-- 004R additive, one-time, deliberately unapplied. Provision distinct roles
-- and transfer the 004C tables to lw_migration_owner before applying.
-- This migration grants no authority to the ordinary application role.
BEGIN;
SELECT pg_advisory_xact_lock(20261215, 18);

DO $$
DECLARE name text;
BEGIN
  FOREACH name IN ARRAY ARRAY['lw_migration_owner','lw_gateway_runtime',
    'lw_app_runtime','lw_gateway_key_admin'] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname=name) THEN
      RAISE EXCEPTION 'living_workspace_gateway_role_missing: %', name;
    END IF;
  END LOOP;
  IF current_user <> 'lw_migration_owner' THEN
    RAISE EXCEPTION 'living_workspace_gateway_migration_owner_required';
  END IF;
  IF EXISTS (SELECT 1 FROM pg_class WHERE relname IN
    ('living_workspace_email_drafts','living_workspace_email_revisions',
      'living_workspace_email_content_reviews','living_workspace_email_audit')
    AND relnamespace='public'::regnamespace
    AND relowner <> 'lw_migration_owner'::regrole) THEN
    RAISE EXCEPTION 'living_workspace_gateway_draft_owner_mismatch';
  END IF;
  IF (SELECT count(*) FROM pg_class WHERE relname IN
    ('living_workspace_email_drafts','living_workspace_email_revisions',
      'living_workspace_email_content_reviews','living_workspace_email_audit')
    AND relnamespace='public'::regnamespace) <> 4 THEN
    RAISE EXCEPTION 'living_workspace_gateway_draft_schema_missing';
  END IF;
  IF NOT has_table_privilege(current_user,'public.prospects','UPDATE')
    OR NOT has_table_privilege(current_user,'public.companies','UPDATE') THEN
    RAISE EXCEPTION 'living_workspace_gateway_crm_lock_owner_privilege_missing';
  END IF;
END $$;

-- A narrow, tenant-filtered locked snapshot. PostgreSQL FOR SHARE requires
-- UPDATE privilege on the underlying CRM tables; the gateway runtime must
-- never receive that privilege. The migration owner receives it out of band.
CREATE FUNCTION living_workspace_gateway_crm_snapshot(p_tenant integer,p_recipient uuid)
RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
DECLARE p jsonb; c jsonb; company_id uuid;
BEGIN
  SELECT to_jsonb(prospect),prospect.company_id INTO p,company_id
  FROM public.prospects prospect
  WHERE prospect.client_id=p_tenant AND prospect.id=p_recipient FOR SHARE;
  IF p IS NULL THEN RETURN NULL; END IF;
  IF company_id IS NOT NULL THEN
    SELECT to_jsonb(company) INTO c FROM public.companies company
    WHERE company.client_id=p_tenant AND company.id=company_id FOR SHARE;
    IF c IS NULL THEN RETURN NULL; END IF;
  END IF;
  RETURN jsonb_build_object('row',p,'company',c);
END;
$$;
REVOKE ALL ON FUNCTION living_workspace_gateway_crm_snapshot(integer,uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION living_workspace_gateway_crm_snapshot(integer,uuid)
  TO lw_gateway_runtime;

CREATE TABLE living_workspace_gateway_public_keys (
  kid TEXT PRIMARY KEY CHECK (length(kid) BETWEEN 1 AND 160),
  public_key_pem TEXT NOT NULL CHECK (length(public_key_pem) BETWEEN 80 AND 2000),
  state TEXT NOT NULL CHECK (state IN ('active','verify_only','revoked')),
  not_before BIGINT NOT NULL,
  signing_not_after BIGINT NOT NULL,
  not_after BIGINT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  CHECK (not_before < signing_not_after AND signing_not_after <= not_after)
);
CREATE TABLE living_workspace_gateway_key_events (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  kid TEXT NOT NULL,
  event TEXT NOT NULL CHECK (event IN ('registered','state_changed')),
  old_state TEXT,
  new_state TEXT NOT NULL,
  changed_by TEXT NOT NULL,
  at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE living_workspace_gateway_claims (
  issuer TEXT NOT NULL,
  kid TEXT NOT NULL,
  nonce TEXT NOT NULL,
  tenant_id INTEGER NOT NULL,
  actor_id INTEGER NOT NULL,
  operation TEXT NOT NULL,
  artifact_id TEXT,
  request_id TEXT NOT NULL,
  human_event_id TEXT,
  used_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (issuer,kid,nonce)
);
CREATE INDEX living_workspace_gateway_claims_tenant_at_idx
  ON living_workspace_gateway_claims (tenant_id,used_at DESC);
CREATE TABLE living_workspace_gateway_human_events (
  event_id TEXT PRIMARY KEY,
  issuer TEXT NOT NULL,
  kid TEXT NOT NULL,
  nonce TEXT NOT NULL,
  tenant_id INTEGER NOT NULL,
  actor_id INTEGER NOT NULL,
  artifact_id TEXT NOT NULL,
  used_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE living_workspace_gateway_audit (
  issuer TEXT NOT NULL,
  kid TEXT NOT NULL,
  nonce TEXT NOT NULL,
  tenant_id INTEGER NOT NULL,
  actor_id INTEGER NOT NULL,
  operation TEXT NOT NULL,
  artifact_id TEXT,
  request_id TEXT NOT NULL,
  outcome TEXT NOT NULL CHECK (outcome IN ('committed','refused')),
  at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (issuer,kid,nonce,outcome),
  FOREIGN KEY (issuer,kid,nonce)
    REFERENCES living_workspace_gateway_claims(issuer,kid,nonce) ON DELETE RESTRICT
);

CREATE FUNCTION living_workspace_gateway_reject_history_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'living_workspace_gateway_history_immutable' USING ERRCODE='P0001'; END;
$$;
CREATE TRIGGER living_workspace_gateway_claim_immutable
  BEFORE UPDATE OR DELETE ON living_workspace_gateway_claims
  FOR EACH ROW EXECUTE FUNCTION living_workspace_gateway_reject_history_change();
CREATE TRIGGER living_workspace_gateway_event_immutable
  BEFORE UPDATE OR DELETE ON living_workspace_gateway_human_events
  FOR EACH ROW EXECUTE FUNCTION living_workspace_gateway_reject_history_change();
CREATE TRIGGER living_workspace_gateway_audit_immutable
  BEFORE UPDATE OR DELETE ON living_workspace_gateway_audit
  FOR EACH ROW EXECUTE FUNCTION living_workspace_gateway_reject_history_change();
CREATE TRIGGER living_workspace_gateway_key_audit_immutable
  BEFORE UPDATE OR DELETE ON living_workspace_gateway_key_events
  FOR EACH ROW EXECUTE FUNCTION living_workspace_gateway_reject_history_change();

CREATE FUNCTION living_workspace_gateway_record_key_change() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $$
BEGIN
  IF TG_OP='UPDATE' AND (NEW.kid<>OLD.kid
    OR NEW.public_key_pem<>OLD.public_key_pem
    OR NEW.not_before<>OLD.not_before) THEN
    RAISE EXCEPTION 'living_workspace_gateway_key_identity_immutable';
  END IF;
  IF TG_OP='UPDATE' AND (NEW.signing_not_after>OLD.signing_not_after
    OR NEW.not_after>OLD.not_after
    OR (OLD.state='verify_only' AND NEW.state='active')
    OR (OLD.state='revoked' AND NEW.state<>'revoked')) THEN
    RAISE EXCEPTION 'living_workspace_gateway_key_reactivation_refused';
  END IF;
  INSERT INTO public.living_workspace_gateway_key_events
    (kid,event,old_state,new_state,changed_by)
  VALUES (NEW.kid,CASE WHEN TG_OP='INSERT' THEN 'registered' ELSE 'state_changed' END,
    CASE WHEN TG_OP='INSERT' THEN NULL ELSE OLD.state END,NEW.state,session_user);
  RETURN NEW;
END;
$$;
CREATE TRIGGER living_workspace_gateway_key_change
  BEFORE INSERT OR UPDATE ON living_workspace_gateway_public_keys
  FOR EACH ROW EXECUTE FUNCTION living_workspace_gateway_record_key_change();
REVOKE ALL ON FUNCTION living_workspace_gateway_reject_history_change() FROM PUBLIC;
REVOKE ALL ON FUNCTION living_workspace_gateway_record_key_change() FROM PUBLIC;

REVOKE ALL ON living_workspace_email_drafts,
  living_workspace_email_revisions,living_workspace_email_content_reviews,
  living_workspace_email_audit,
  living_workspace_gateway_public_keys,living_workspace_gateway_key_events,
  living_workspace_gateway_claims,living_workspace_gateway_human_events,
  living_workspace_gateway_audit FROM PUBLIC,lw_app_runtime;
GRANT USAGE ON SCHEMA public TO lw_gateway_runtime,lw_gateway_key_admin;
GRANT SELECT ON clients,users,acquisition_missions
  TO lw_gateway_runtime;
GRANT SELECT,INSERT ON living_workspace_email_drafts TO lw_gateway_runtime;
GRANT UPDATE (current_revision_id,recipient_ref,updated_at)
  ON living_workspace_email_drafts TO lw_gateway_runtime;
GRANT SELECT,INSERT ON living_workspace_email_revisions,
  living_workspace_email_content_reviews
  TO lw_gateway_runtime;
GRANT INSERT ON living_workspace_email_audit TO lw_gateway_runtime;
GRANT SELECT ON living_workspace_gateway_public_keys TO lw_gateway_runtime;
GRANT INSERT ON living_workspace_gateway_claims,
  living_workspace_gateway_human_events,living_workspace_gateway_audit
  TO lw_gateway_runtime;
GRANT SELECT (nonce) ON living_workspace_gateway_claims TO lw_gateway_runtime;
GRANT SELECT (event_id) ON living_workspace_gateway_human_events TO lw_gateway_runtime;
GRANT SELECT,INSERT ON living_workspace_gateway_public_keys
  TO lw_gateway_key_admin;
GRANT UPDATE (state,signing_not_after,not_after)
  ON living_workspace_gateway_public_keys TO lw_gateway_key_admin;
GRANT SELECT ON living_workspace_gateway_key_events TO lw_gateway_key_admin;
COMMIT;
