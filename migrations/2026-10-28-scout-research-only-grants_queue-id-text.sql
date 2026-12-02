-- Operator migration (never startup DDL). scout_research_candidates.reconciled_queue_id was created bigint, but production
-- scout_unenriched.id is uuid, so one-time reconciliation failed with 22P02 before it could record provenance. The column
-- records the queue row's identity verbatim; text holds uuid and integer identities alike. Additive and lossless: existing
-- values (none in production, reconciliation never succeeded) convert via ::text. The reconcile-once trigger and every other
-- guard on the table are untouched.
DO $$
BEGIN
  IF (SELECT data_type FROM information_schema.columns
      WHERE table_schema = current_schema() AND table_name = 'scout_research_candidates' AND column_name = 'reconciled_queue_id') = 'bigint' THEN
    SET LOCAL lock_timeout = '5s';
    ALTER TABLE scout_research_candidates ALTER COLUMN reconciled_queue_id TYPE text USING reconciled_queue_id::text;
  END IF;
END $$;
