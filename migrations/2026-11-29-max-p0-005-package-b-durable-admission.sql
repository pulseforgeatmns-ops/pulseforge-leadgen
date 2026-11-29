-- MAX-P0-005 Package B2. Additive, operator-applied only; never startup DDL.
-- The admitted revision-one plan is an append-only root event. This migration
-- deliberately does not create a worker, queue, provider route, or policy.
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

CREATE OR REPLACE FUNCTION max_p005_objective_child_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE parent_row max_durable_execution_tasks%ROWTYPE; max_children integer; child_count integer;
BEGIN
  IF NEW.parent_task_id IS NULL OR NEW.execution_scope->>'kind' <> 'objective_step' THEN RETURN NEW; END IF;
  SELECT * INTO parent_row FROM max_durable_execution_tasks
    WHERE id=NEW.parent_task_id AND tenant_id=NEW.tenant_id FOR UPDATE;
  IF NOT FOUND OR parent_row.objective_id IS NULL OR parent_row.mission_id IS NOT NULL
    OR NOT (parent_row.specialist='max_objective' OR parent_row.execution_scope->>'role'='root') THEN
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

COMMIT;
