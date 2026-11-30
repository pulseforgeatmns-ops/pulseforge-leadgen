-- MAX-P0-005 Package C (part 2): corrections. Additive, operator-applied only; never startup DDL.
-- Redefines the Package B2 child guard as guard-version r3: after a plan is admitted, a child can
-- only be added by an authorized correction transaction, and then only within the ACTIVE-child limit
-- (maxChildren counts NON-terminal children) and the lifetime bound (maxSteps + maxReplans, verifier
-- included). Requires part 1. Idempotent: re-applying upgrades an r2 guard to r3 (C-R2 F-1).
BEGIN;
DO $$
BEGIN
  IF to_regclass('max_p005_objective_supersessions') IS NULL OR to_regprocedure('max_p005_effective_task_id(text,uuid)') IS NULL
     OR to_regprocedure('max_p005_supersession_guard()') IS NULL THEN
    RAISE EXCEPTION 'MAX-P0-005 C part 2 preflight failed: apply 2026-12-02-max-p0-005-package-c-graph-progression.sql first';
  END IF;
  IF to_regprocedure('max_p005_objective_child_guard()') IS NULL THEN
    RAISE EXCEPTION 'MAX-P0-005 C part 2 preflight failed: Package B2 child guard is not installed';
  END IF;
  -- Every objective child beyond an admitted plan must already be a recorded correction.
  IF EXISTS (
    SELECT 1 FROM max_durable_execution_tasks c
    WHERE c.execution_scope->>'kind'='objective_orchestration' AND c.execution_scope->>'role' IN ('step','verifier')
      AND c.immutable_input ? 'correction'
      AND NOT EXISTS (SELECT 1 FROM max_p005_objective_supersessions s WHERE s.tenant_id=c.tenant_id AND s.replacement_task_id=c.id)
  ) THEN RAISE EXCEPTION 'MAX-P0-005 C part 2 preflight failed: a correction child has no supersession record'; END IF;
END $$;

CREATE OR REPLACE FUNCTION max_p005_objective_child_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
-- guard-version: r3
DECLARE parent_row max_durable_execution_tasks%ROWTYPE; max_children integer; max_steps integer; max_replans integer;
  child_count integer; active_count integer; parent_is_root boolean; plan_admitted boolean;
BEGIN
  IF NEW.parent_task_id IS NULL THEN
    IF NEW.execution_scope->>'kind' = 'objective_orchestration' AND NEW.execution_scope->>'role' IN ('step','verifier') THEN
      RAISE EXCEPTION 'MAX-P0-005 B2: objective child requires canonical same-tenant root';
    END IF;
    RETURN NEW;
  END IF;
  SELECT * INTO parent_row FROM max_durable_execution_tasks WHERE id=NEW.parent_task_id AND tenant_id=NEW.tenant_id;
  parent_is_root := FOUND AND parent_row.mission_id IS NULL AND parent_row.objective_id IS NOT NULL
    AND (parent_row.specialist = 'max_objective' OR parent_row.execution_scope->>'role' = 'root');
  IF NOT parent_is_root AND NEW.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration' THEN
    RETURN NEW; -- an ordinary P0-004 child: not objective-bound
  END IF;
  IF NOT parent_is_root OR parent_row.specialist <> 'max_objective'
     OR parent_row.execution_scope->>'role' IS DISTINCT FROM 'root'
     OR parent_row.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration' THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: objective child requires canonical same-tenant root';
  END IF;
  IF NEW.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration' THEN
    -- Package A: a child that owns a mission follows P0-004 mission semantics (own-mission dispatch only).
    -- A MISSION-LESS child of an objective root is objective-bound and must be a well-formed objective child.
    IF NEW.mission_id IS NOT NULL THEN RETURN NEW; END IF;
    RAISE EXCEPTION 'MAX-P0-005 B2: only objective children may hang off an objective root';
  END IF;
  IF NEW.execution_scope->>'role' IS NULL OR NEW.execution_scope->>'role' NOT IN ('step','verifier')
     OR NEW.specialist = 'max_objective' THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: objective child must have role step or verifier';
  END IF;
  -- Serialize concurrent child inserts of one root (count + insert are atomic under this lock).
  SELECT * INTO parent_row FROM max_durable_execution_tasks
    WHERE id=NEW.parent_task_id AND tenant_id=NEW.tenant_id FOR UPDATE;
  IF NEW.objective_id IS DISTINCT FROM parent_row.objective_id OR NEW.mission_id IS NOT NULL THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: objective child binding does not match root';
  END IF;
  max_children := (parent_row.immutable_input->'contract'->'plan'->>'maxChildren')::integer;
  IF max_children IS NULL OR max_children < 1 THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: root contract has invalid maxChildren';
  END IF;
  SELECT EXISTS (SELECT 1 FROM max_durable_execution_task_events e WHERE e.tenant_id=NEW.tenant_id AND e.task_id=NEW.parent_task_id AND e.event='objective_plan_admitted') INTO plan_admitted;
  SELECT count(*) INTO child_count FROM max_durable_execution_tasks
    WHERE tenant_id=NEW.tenant_id AND parent_task_id=NEW.parent_task_id;
  IF NOT plan_admitted THEN
    -- Admission: every plan child is created in this one transaction, so the total IS the active count.
    IF child_count >= max_children THEN
      RAISE EXCEPTION 'MAX-P0-005 B2: objective child limit exceeded';
    END IF;
  ELSE
    -- r3: maxChildren is the ACTIVE-child limit. Only non-terminal children count; a failed step being superseded does not.
    SELECT count(*) INTO active_count FROM max_durable_execution_tasks
      WHERE tenant_id=NEW.tenant_id AND parent_task_id=NEW.parent_task_id AND state NOT IN ('completed','failed','cancelled','escalated');
    IF active_count >= max_children THEN
      RAISE EXCEPTION 'MAX-P0-005 B2: objective child limit exceeded';
    END IF;
    -- Lifetime bound: maxSteps (which counts the verifier) + maxReplans, whatever the children's states.
    max_steps := (parent_row.immutable_input->'contract'->'plan'->>'maxSteps')::integer;
    max_replans := (parent_row.immutable_input->'contract'->'plan'->>'maxReplans')::integer;
    IF max_steps IS NULL OR max_replans IS NULL OR max_steps < 1 OR max_replans < 0 THEN
      RAISE EXCEPTION 'MAX-P0-005 C: root contract has invalid maxSteps or maxReplans';
    END IF;
    IF child_count >= max_steps + max_replans THEN
      RAISE EXCEPTION 'MAX-P0-005 C: objective lifetime child limit exceeded';
    END IF;
    -- r2 (Package C): once a plan is admitted, the ONLY way to add a child is an authorized
    -- correction (tx-local capability = this root's id) carrying a correction marker.
    IF current_setting('max_p005.objective_correction', true) IS DISTINCT FROM NEW.parent_task_id::text
       OR NOT (NEW.immutable_input ? 'correction') THEN
      RAISE EXCEPTION 'MAX-P0-005 C: after admission an objective child can only be added by an authorized correction';
    END IF;
    IF parent_row.state IN ('completed','failed','cancelled','escalated') THEN
      RAISE EXCEPTION 'MAX-P0-005 C: a terminal objective cannot be corrected';
    END IF;
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS max_p005_objective_child_guard ON max_durable_execution_tasks;
CREATE TRIGGER max_p005_objective_child_guard BEFORE INSERT ON max_durable_execution_tasks
  FOR EACH ROW EXECUTE FUNCTION max_p005_objective_child_guard();

COMMIT;
