-- SPEC-AO-MAILBOX-004. One-time owner preparation only. No startup DDL.
-- Never register a personal Google grant as a campaign mailbox or sender.
BEGIN;
CREATE TABLE public.ao_personal_mailboxes (
  tenant_id integer NOT NULL CHECK (tenant_id = 10),
  ao_id integer NOT NULL CHECK (ao_id = 24) REFERENCES public.users(id) ON DELETE CASCADE,
  address text NOT NULL CHECK (address = 'tony@goanchorcleaning.com'),
  challenge_hash text,
  challenge_expires timestamptz,
  generation uuid NOT NULL,
  encrypted_grant text,
  connected_at timestamptz,
  connection_id uuid,
  PRIMARY KEY (tenant_id, ao_id),
  CHECK ((challenge_hash IS NULL) = (challenge_expires IS NULL)),
  CHECK ((encrypted_grant IS NULL) = (connected_at IS NULL)
    AND (connected_at IS NULL) = (connection_id IS NULL))
);
REVOKE ALL ON public.ao_personal_mailboxes FROM PUBLIC;
REVOKE ALL ON public.ao_personal_mailboxes FROM pulseforge_runtime;
GRANT SELECT, INSERT (tenant_id,ao_id,address,challenge_hash,challenge_expires,generation),
  UPDATE (challenge_hash,challenge_expires,generation,encrypted_grant,connected_at,connection_id)
  ON public.ao_personal_mailboxes TO pulseforge_runtime;

-- FOR SHARE requires an UPDATE privilege. Keep that authority with the
-- migration owner. No arguments, dynamic SQL, credential access or mutations.
CREATE FUNCTION public.ao_lock_identity_10_24() RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $lock$
BEGIN
  PERFORM 1 FROM public.ao_communication_identities AS a
    WHERE a.tenant_id=10 AND a.ao_id=24 FOR SHARE OF a;
  RETURN FOUND;
END;
$lock$;
REVOKE ALL ON FUNCTION public.ao_lock_identity_10_24() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.ao_lock_identity_10_24() TO pulseforge_runtime;
COMMIT;
