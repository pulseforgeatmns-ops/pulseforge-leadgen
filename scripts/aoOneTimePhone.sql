-- SPEC-AO-PHONE-001. Draft only. Owner preparation, never application startup.
-- No seed or automatic grants. A separate operator decision is required.
-- Only the owner may record evidence, approve or revoke. Bind approval to the
-- reviewed prospect/company xmin::text values and the independently verified
-- maintenance number (SHA-256 of the ten ASCII digits, lowercase hex).
BEGIN;
CREATE TABLE public.ao_one_time_phone (
  prospect_id uuid PRIMARY KEY REFERENCES public.prospects(id)
    CHECK (prospect_id = '414fe554-a651-42aa-a211-32b52e8989d0'),
  client_id integer NOT NULL CHECK (client_id = 10),
  ao_id integer NOT NULL REFERENCES public.users(id) CHECK (ao_id = 24),
  company_id uuid NOT NULL REFERENCES public.companies(id),
  prospect_version text NOT NULL,
  company_version text NOT NULL,
  phone_digest text NOT NULL CHECK (phone_digest ~ '^[0-9a-f]{64}$'),
  business_evidence text NOT NULL CHECK (business_evidence ~ '[^[:space:]]'),
  maintenance_evidence text NOT NULL CHECK (maintenance_evidence ~ '[^[:space:]]'),
  verified_at timestamptz NOT NULL,
  approved_by integer NOT NULL REFERENCES public.users(id) CHECK (approved_by <> ao_id),
  approval_ref text NOT NULL CHECK (approval_ref ~ '[^[:space:]]'),
  approval_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
  approved_at timestamptz NOT NULL,
  expires_at timestamptz NOT NULL,
  revoked_at timestamptz,
  consumed_at timestamptz,
  CHECK (isfinite(verified_at) AND isfinite(approved_at) AND isfinite(expires_at)),
  CHECK (verified_at <= approved_at AND approved_at < expires_at
         AND expires_at <= verified_at + interval '24 hours')
);
REVOKE ALL ON public.ao_one_time_phone FROM PUBLIC, pulseforge_runtime;
GRANT SELECT (prospect_id,client_id,ao_id,company_id,prospect_version,company_version,
  phone_digest,approved_by,approval_id,verified_at,approved_at,expires_at,revoked_at,consumed_at),
  UPDATE (consumed_at) ON public.ao_one_time_phone TO pulseforge_runtime;

-- Column privileges alone would let the runtime reset its own receipt.
CREATE FUNCTION public.ao_record_phone_handoff() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
BEGIN
  IF OLD.consumed_at IS NOT NULL OR NEW.consumed_at IS NULL OR
     NEW.revoked_at IS NOT NULL OR NEW.approved_at > clock_timestamp() OR
     NEW.expires_at <= clock_timestamp() THEN
    RAISE EXCEPTION 'Phone handoff unavailable';
  END IF;
  NEW.consumed_at := clock_timestamp();
  RETURN NEW;
END;
$fn$;
REVOKE ALL ON FUNCTION public.ao_record_phone_handoff() FROM PUBLIC;
CREATE TRIGGER ao_record_phone_handoff BEFORE UPDATE OF consumed_at
  ON public.ao_one_time_phone FOR EACH ROW EXECUTE FUNCTION public.ao_record_phone_handoff();
COMMIT;
