-- MAX-P0-005 Package B2. Additive, operator-applied only; never startup DDL.
-- The admitted revision-one plan is an append-only root event. This migration
-- deliberately does not create a worker, queue, provider route, or policy.
-- Safe to re-run: every object is IF NOT EXISTS / CREATE OR REPLACE.
BEGIN;

DO $$
BEGIN
  -- R1: required prerequisites fail loudly; a guard is never silently skipped.
  IF to_regclass('max_durable_execution_tasks') IS NULL
     OR to_regclass('max_durable_execution_task_events') IS NULL
     OR to_regclass('max_durable_execution_task_dependencies') IS NULL THEN
    RAISE EXCEPTION 'MAX-P0-005 B2 preflight failed: P0-004 durable execution tables are not installed';
  END IF;
  IF to_regclass('max_external_action_claims') IS NULL THEN
    RAISE EXCEPTION 'MAX-P0-005 B2 preflight failed: P0-003 max_external_action_claims is not installed';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('max_external_action_claims') AND attname = 'task_id' AND NOT attisdropped) THEN
    RAISE EXCEPTION 'MAX-P0-005 B2 preflight failed: max_external_action_claims.task_id (P0-004 link) is missing';
  END IF;
  IF to_regclass('specialist_delegations') IS NULL THEN
    RAISE EXCEPTION 'MAX-P0-005 B2 preflight failed: specialist_delegations is not installed';
  END IF;
  IF to_regclass('operator_objectives') IS NULL THEN
    RAISE EXCEPTION 'MAX-P0-005 B2 preflight failed: operator_objectives is not installed';
  END IF;
  IF EXISTS (
    SELECT 1 FROM max_durable_execution_tasks c JOIN max_durable_execution_tasks p ON p.id = c.parent_task_id AND p.tenant_id = c.tenant_id
    WHERE p.mission_id IS NULL AND p.objective_id IS NOT NULL AND (p.specialist = 'max_objective' OR p.execution_scope->>'role' = 'root')
      AND c.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration'
  ) THEN RAISE EXCEPTION 'MAX-P0-005 B2 preflight failed: non-objective children exist beneath an objective root'; END IF;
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

-- Objective children are classified by AUTHORITATIVE PARENTAGE, never by a
-- self-declared label: any task inserted beneath a canonical objective root
-- (Package A root predicate) must be a well-formed objective child, and a task
-- that declares the objective scope must hang off such a root. A rogue child
-- (any other scope kind) beneath an objective root is refused. Children must
-- mirror the root's objective, be mission-less and never exceed the root
-- contract's maxChildren.
CREATE OR REPLACE FUNCTION max_p005_objective_child_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
-- guard-version: r1
DECLARE parent_row max_durable_execution_tasks%ROWTYPE; max_children integer; child_count integer; parent_is_root boolean;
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

-- Package B never approves an external action class, so no objective-bound task
-- (root, step, verifier, or ANY task beneath an objective root, whatever scope
-- label it carries) may move a claim to a dispatched state. 'verified' is a
-- prohibited target too: it can only follow a dispatch. This is the
-- database-level twin of the ledger fence and holds against direct SQL. Claim
-- creation (state 'claimed') is untouched.
CREATE OR REPLACE FUNCTION max_p005_objective_dispatch_guard() RETURNS trigger
LANGUAGE plpgsql AS $fn$
-- guard-version: r1
BEGIN
  IF NEW.task_id IS NOT NULL
     AND NEW.state IN ('dispatch_attempted','outcome_unknown','provider_acknowledged','verified')
     AND (TG_OP='INSERT' OR OLD.state IS DISTINCT FROM NEW.state)
     AND EXISTS (SELECT 1 FROM max_durable_execution_tasks t
                 LEFT JOIN max_durable_execution_tasks p ON p.id=t.parent_task_id AND p.tenant_id=t.tenant_id
                 WHERE t.id=NEW.task_id AND t.tenant_id=NEW.tenant_id
                   AND (t.execution_scope->>'kind'='objective_orchestration'
                     OR t.specialist IN ('max_objective','max_objective_verifier')
                     OR t.execution_scope->>'role' IN ('root','step','verifier')
                     OR (t.objective_id IS NOT NULL AND t.mission_id IS NULL)
                     OR (t.parent_task_id IS NOT NULL AND t.mission_id IS NULL AND t.immutable_input ? 'delegationId')
                     OR (p.id IS NOT NULL AND t.mission_id IS NULL AND p.mission_id IS NULL AND p.objective_id IS NOT NULL
                         AND (p.specialist='max_objective' OR p.execution_scope->>'role'='root')))) THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: objective tasks cannot dispatch external actions';
  END IF;
  RETURN NEW;
END $fn$;
DROP TRIGGER IF EXISTS max_p005_objective_dispatch_guard ON max_external_action_claims;
CREATE TRIGGER max_p005_objective_dispatch_guard BEFORE INSERT OR UPDATE ON max_external_action_claims
  FOR EACH ROW EXECUTE FUNCTION max_p005_objective_dispatch_guard();

-- An objective-bound delegation keeps its task binding marker for life (the
-- execution guard is marker-gated), and the marker can only be CREATED by an
-- objective admission transaction (which sets max_p005.objective_admission to
-- the root task id for that transaction only). A marker cannot be added to an
-- existing delegation, changed, or removed.
CREATE OR REPLACE FUNCTION max_p005_delegation_marker_guard() RETURNS trigger
LANGUAGE plpgsql AS $fn$
-- guard-version: r1
BEGIN
  IF TG_OP = 'INSERT' THEN
    IF NEW.business_context ? 'objectiveStep'
       AND current_setting('max_p005.objective_admission', true) IS DISTINCT FROM (NEW.business_context->'objectiveStep'->>'rootTaskId') THEN
      RAISE EXCEPTION 'MAX-P0-005 B2: objective step delegation marker can only be created by objective admission';
    END IF;
    RETURN NEW;
  END IF;
  IF OLD.business_context ? 'objectiveStep'
     AND (NEW.business_context IS NULL OR NEW.business_context->'objectiveStep' IS DISTINCT FROM OLD.business_context->'objectiveStep') THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: objective step delegation marker is immutable';
  END IF;
  IF NOT (OLD.business_context ? 'objectiveStep') AND NEW.business_context ? 'objectiveStep' THEN
    RAISE EXCEPTION 'MAX-P0-005 B2: objective step delegation marker is immutable';
  END IF;
  RETURN NEW;
END $fn$;
DROP TRIGGER IF EXISTS max_p005_delegation_marker_guard ON specialist_delegations;
CREATE TRIGGER max_p005_delegation_marker_guard BEFORE INSERT OR UPDATE ON specialist_delegations
  FOR EACH ROW EXECUTE FUNCTION max_p005_delegation_marker_guard();

COMMIT;
