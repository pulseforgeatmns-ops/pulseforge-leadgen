-- SPEC-AO-MAILBOX-002. Optional owner preparation only. No startup DDL.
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
-- An owner must separately authorize runtime SELECT, INSERT and UPDATE on this table.
COMMIT;
