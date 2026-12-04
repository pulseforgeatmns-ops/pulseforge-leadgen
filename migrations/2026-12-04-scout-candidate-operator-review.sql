BEGIN;
-- Operator review is terminal for Scout scheduling: not claimed by claimDue.
ALTER TABLE scout_candidate_work DROP CONSTRAINT IF EXISTS scout_candidate_work_state_check;
ALTER TABLE scout_candidate_work ADD CONSTRAINT scout_candidate_work_state_check
  CHECK (state IN ('pending','deferred','blocked','handled','operator_review'));

CREATE INDEX IF NOT EXISTS scout_candidate_work_operator_review_idx
  ON scout_candidate_work (tenant_id,search_fingerprint,plan_version,ticket_version)
  WHERE state = 'operator_review';

COMMIT;