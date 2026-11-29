-- MAX-P0-005 Package B2. Additive, operator-applied only; never startup DDL.
-- The admitted revision-one plan is an append-only root event. This migration
-- deliberately does not create a worker, queue, provider route, or policy.
-- Safe to re-run: every object is IF NOT EXISTS / CREATE OR REPLACE.
BEGIN;

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM max_durable_execution_task_events
    WHERE event = 'objective_plan_admitted' AND detail ? 'planIdentity'
    GROUP BY tenant_id, task_id, detail->>'planIdentity' HAVING count(*) > 1
  ) THEN RAISE EXCEPTION 'MAX-P0-005 B2 preflight failed: duplicate plan identities'; END IF;
  IF EXISTS (
    SELECT 1 FROM max_durable_execution_task_events
    WHERE event = 'objective_plan_admitted'
    GROUP BY tenant_id, task_id HAVING count(*) > 1
  ) THEN RAISE EXCEPTION 'MAX-P0-005 B2 preflight failed: more than one admitted plan per root'; END IF;
  IF EXISTS (
    SELECT 1 FROM max_durable_execution_task_events
    WHERE event = 'objective_intervention' AND detail ? 'interventionIdentity'
    GROUP BY tenant_id, task_id, detail->>'interventionIdentity' HAVING count(*) > 1
  ) THEN RAISE EXCEPTION 'MAX-P0-005 B2 preflight failed: duplicate interventions'; END IF;
  IF EXISTS (
    SELECT 1 FROM max_durable_execution_tasks
    WHERE parent_task_id IS NOT NULL AND immutable_input ? 'delegationId'
    GROUP BY tenant_id, (immutable_input->>'delegationId') HAVING count(*) > 1
  ) THEN RAISE EXCEPTION 'MAX-P0-005 B2 preflight failed: one delegation bound to more than one task'; END IF;
END $$;

CREATE UNIQUE INDEX IF NOT EXISTS max_durable_execution_task_events_one_objective_plan
  ON max_durable_execution_task_events (tenant_id, task_id)
  WHERE event='objective_plan_admitted';
CREATE UNIQUE INDEX IF NOT EXISTS max_durable_execution_task_events_plan_identity
  ON max_durable_execution_task_events (tenant_id, task_id, (detail->>'planIdentity'))
  WHERE event='objective_plan_admitted' AND detail ? 'planIdentity';
CREATE UNIQUE INDEX IF NOT EXISTS max_durable_execution_task_events_intervention_identity
  ON max_durable_execution_task_events (tenant_id, task_id, (detail->>'interventionIdentity'))
  WHERE event='objective_intervention' AND detail ? 'interventionIdentity';
CREATE INDEX IF NOT EXISTS max_durable_execution_tasks_objective_children
  ON max_durable_execution_tasks (tenant_id, parent_task_id) WHERE parent_task_id IS NOT NULL;
-- Indexed task-by-delegation lookup for the execution guard, and a hard
-- guarantee that one authorized delegation is bound to at most one task.
CREATE UNIQUE INDEX IF NOT EXISTS max_durable_execution_tasks_objective_step_delegation
  ON max_durable_execution_tasks (tenant_id, (immutable_input->>'delegationId'))
  WHERE parent_task_id IS NOT NULL AND immutable_input ? 'delegationId';

-- Objective children are P0-004 rows whose scope is kind='objective_orchestration'
-- (role 'step' or 'verifier', exactly as ObjectivePlan.childrenOf derives them).
-- They must hang off a canonical same-tenant root, mirror its objective, be
-- mission-less, and never exceed the root contract's maxChildren.
CREATE OR REPLACE FUNCTION max_p005_objective_child_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE parent_row max_durable_execution_tasks%ROWTYPE; max_children integer; child_count integer;
BEGIN
  IF NEW.parent_task_id IS NULL OR NEW.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration' THEN
    RETURN NEW;
  END IF;
  IF NEW.execution_scope->>'role' IS NULL OR NEW.execution_scope->>'role' NOT IN ('step','verifier')
     OR NEW.specialist = 'max_objective' THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: objective child must have role step or verifier';
  END IF;
  SELECT * INTO parent_row FROM max_durable_execution_tasks
    WHERE id=NEW.parent_task_id AND tenant_id=NEW.tenant_id FOR UPDATE;
  IF NOT FOUND OR parent_row.objective_id IS NULL OR parent_row.mission_id IS NOT NULL
    OR parent_row.specialist <> 'max_objective' OR parent_row.execution_scope->>'role' IS DISTINCT FROM 'root'
    OR parent_row.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration' THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: objective child requires canonical same-tenant root';
  END IF;
  IF NEW.objective_id IS DISTINCT FROM parent_row.objective_id OR NEW.mission_id IS NOT NULL THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: objective child binding does not match root';
  END IF;
  max_children := (parent_row.immutable_input->'contract'->'plan'->>'maxChildren')::integer;
  IF max_children IS NULL OR max_children < 1 THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: root contract has invalid maxChildren';
  END IF;
  SELECT count(*) INTO child_count FROM max_durable_execution_tasks
    WHERE tenant_id=NEW.tenant_id AND parent_task_id=NEW.parent_task_id;
  IF child_count >= max_children THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: objective child limit exceeded';
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS max_p005_objective_child_guard ON max_durable_execution_tasks;
CREATE TRIGGER max_p005_objective_child_guard BEFORE INSERT ON max_durable_execution_tasks
  FOR EACH ROW EXECUTE FUNCTION max_p005_objective_child_guard();

-- Package B never approves an external action class, so no objective-scoped
-- task (root, step or verifier) may move a claim to dispatch_attempted. This
-- is the database-level twin of the ledger fence: it holds against direct SQL
-- and against any future caller of the ledger. Claim creation is untouched.
DO $guard$
BEGIN
  IF to_regclass('max_external_action_claims') IS NOT NULL AND EXISTS (
       SELECT 1 FROM information_schema.columns
       WHERE table_name='max_external_action_claims' AND column_name='task_id') THEN
    CREATE OR REPLACE FUNCTION max_p005_objective_dispatch_guard() RETURNS trigger
    LANGUAGE plpgsql AS $fn$
    BEGIN
      IF NEW.task_id IS NOT NULL AND NEW.state IN ('dispatch_attempted','outcome_unknown','provider_acknowledged')
         AND (TG_OP='INSERT' OR OLD.state IS DISTINCT FROM NEW.state)
         AND EXISTS (SELECT 1 FROM max_durable_execution_tasks t
                     WHERE t.id=NEW.task_id AND t.tenant_id=NEW.tenant_id
                       AND t.execution_scope->>'kind'='objective_orchestration') THEN
        RAISE EXCEPTION 'MAX-P0-005 B2: objective tasks cannot dispatch external actions';
      END IF;
      RETURN NEW;
    END $fn$;
    DROP TRIGGER IF EXISTS max_p005_objective_dispatch_guard ON max_external_action_claims;
    CREATE TRIGGER max_p005_objective_dispatch_guard BEFORE INSERT OR UPDATE ON max_external_action_claims
      FOR EACH ROW EXECUTE FUNCTION max_p005_objective_dispatch_guard();
  END IF;
END $guard$;

-- An objective-bound delegation keeps its task binding marker for life: the
-- execution guard is marker-gated, so the marker must not be removable.
DO $deleg$
BEGIN
  IF to_regclass('specialist_delegations') IS NOT NULL THEN
    CREATE OR REPLACE FUNCTION max_p005_delegation_marker_guard() RETURNS trigger
    LANGUAGE plpgsql AS $fn$
    BEGIN
      IF OLD.business_context ? 'objectiveStep'
         AND (NEW.business_context IS NULL OR NEW.business_context->'objectiveStep' IS DISTINCT FROM OLD.business_context->'objectiveStep') THEN
        RAISE EXCEPTION 'MAX-P0-005 B2: objective step delegation marker is immutable';
      END IF;
      RETURN NEW;
    END $fn$;
    DROP TRIGGER IF EXISTS max_p005_delegation_marker_guard ON specialist_delegations;
    CREATE TRIGGER max_p005_delegation_marker_guard BEFORE UPDATE ON specialist_delegations
      FOR EACH ROW EXECUTE FUNCTION max_p005_delegation_marker_guard();
  END IF;
END $deleg$;

COMMIT;
