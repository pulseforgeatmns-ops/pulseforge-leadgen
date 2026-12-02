BEGIN;

-- Align unique active-envelope constraint with program-scoped freeze locking.
DROP INDEX IF EXISTS acquisition_outbound_one_active_envelope_day;

CREATE UNIQUE INDEX IF NOT EXISTS acquisition_outbound_one_active_envelope_program_day
  ON acquisition_outbound_envelopes(tenant_id, program_id, local_day)
  WHERE status NOT IN ('cancelled', 'expired');

COMMIT;