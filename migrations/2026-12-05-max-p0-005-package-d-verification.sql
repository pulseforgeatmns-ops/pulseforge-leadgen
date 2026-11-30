-- MAX-P0-005 Package D (D-A): independent outcome verification lifecycle. ADDITIVE ONLY.
-- Operator-applied after Package C (C1 then C2). Never startup DDL. No table, column or existing trigger is altered.
BEGIN;

-- C2 r3 readiness gate: refuse to apply on top of an older (or missing) child guard.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'max_p005_objective_child_guard' AND prosrc LIKE '%guard-version: r3%') THEN
    RAISE EXCEPTION 'MAX-P0-005 D: the Package C2 child guard (guard-version r3) must be applied first';
  END IF;
END $$;

-- One attempt identity per task across every non-final verification observation (error, pending, verifier refresh):
-- a replayed or concurrent call with the same attempt key can never consume a second attempt.
CREATE UNIQUE INDEX IF NOT EXISTS max_p005_d_one_attempt_key
  ON max_durable_execution_task_events (tenant_id, task_id, ((detail->>'attemptKey')))
  WHERE event IN ('objective_verification_error', 'objective_verification_pending', 'objective_verifier_refresh')
    AND (detail->>'attemptKey') IS NOT NULL;

-- At most one durable deadline decision and one exhaustion decision per task (both are terminal for the task).
CREATE UNIQUE INDEX IF NOT EXISTS max_p005_d_one_deadline_decision
  ON max_durable_execution_task_events (tenant_id, task_id)
  WHERE event = 'objective_verification_deadline_exceeded';
CREATE UNIQUE INDEX IF NOT EXISTS max_p005_d_one_exhaustion_decision
  ON max_durable_execution_task_events (tenant_id, task_id)
  WHERE event = 'objective_verification_exhausted';

-- Deadline precedence at the database (D-2, N-1): an objective task past its deadline can only be escalated from
-- awaiting_verification; it can never be completed or failed by a late verdict, whatever the application did.
CREATE OR REPLACE FUNCTION max_p005_objective_verification_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
-- guard-version: d1
BEGIN
  IF NEW.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration' THEN RETURN NEW; END IF;
  IF NEW.execution_scope->>'role' NOT IN ('step', 'verifier') THEN RETURN NEW; END IF;
  IF OLD.state = 'awaiting_verification' AND NEW.state IN ('completed', 'failed')
     AND OLD.deadline_at IS NOT NULL AND OLD.deadline_at <= clock_timestamp() THEN
    RAISE EXCEPTION 'MAX-P0-005 D: a verdict cannot complete or fail an objective task after its deadline';
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS max_p005_objective_verification_guard ON max_durable_execution_tasks;
CREATE TRIGGER max_p005_objective_verification_guard BEFORE UPDATE ON max_durable_execution_tasks
  FOR EACH ROW EXECUTE FUNCTION max_p005_objective_verification_guard();

COMMIT;
