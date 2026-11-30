-- MAX-P0-005 Package C (part 1): graph progression invariants.
-- Additive, operator-applied only; never startup DDL. Safe to re-run.
-- This migration creates NO worker, queue, provider route, verifier or policy.
-- It adds database-level twins of the Package C rules so they hold against
-- direct SQL callers too:
--   * an objective root is ADMINISTERED: it is never leased, claimed or owned;
--   * an objective step/verifier becomes `completed` only inside the verdict
--     application transaction (reported != verified);
--   * a terminal root has only terminal children;
--   * a root completes only through aggregation over EFFECTIVE steps;
--   * work cannot be claimed or inserted beneath a terminal root;
--   * edge requirements (required/optional) and supersessions are immutable,
--     append-only evidence, creatable only by the authorized store paths.
-- Production correction and verification authority remain default-deny in code.
BEGIN;

DO $$
BEGIN
  IF to_regclass('max_durable_execution_tasks') IS NULL
     OR to_regclass('max_durable_execution_task_events') IS NULL
     OR to_regclass('max_durable_execution_task_dependencies') IS NULL THEN
    RAISE EXCEPTION 'MAX-P0-005 C preflight failed: P0-004 durable execution tables are not installed';
  END IF;
  IF to_regprocedure('max_p005_objective_child_guard()') IS NULL THEN
    RAISE EXCEPTION 'MAX-P0-005 C preflight failed: Package B2 (max_p005_objective_child_guard) is not installed';
  END IF;
  IF to_regprocedure('max_reliability_forbid_delete()') IS NULL THEN
    RAISE EXCEPTION 'MAX-P0-005 C preflight failed: P0-003 max_reliability_forbid_delete is not installed';
  END IF;
  -- Existing roots must already satisfy the administered-root rule.
  IF EXISTS (
    SELECT 1 FROM max_durable_execution_tasks
    WHERE execution_scope->>'kind' = 'objective_orchestration' AND execution_scope->>'role' = 'root'
      AND (ownership_token IS NOT NULL OR lease_expires_at IS NOT NULL OR state IN ('claimed','running','awaiting_verification'))
  ) THEN RAISE EXCEPTION 'MAX-P0-005 C preflight failed: an objective root is leased or owned'; END IF;
  -- A terminal root must not have non-terminal children.
  IF EXISTS (
    SELECT 1 FROM max_durable_execution_tasks r JOIN max_durable_execution_tasks c ON c.parent_task_id = r.id AND c.tenant_id = r.tenant_id
    WHERE r.execution_scope->>'kind' = 'objective_orchestration' AND r.execution_scope->>'role' = 'root'
      AND r.state IN ('completed','failed','cancelled','escalated') AND c.state NOT IN ('completed','failed','cancelled','escalated')
  ) THEN RAISE EXCEPTION 'MAX-P0-005 C preflight failed: a terminal objective root has non-terminal children'; END IF;
  -- No objective child may already be completed (nothing can have verified one before Package C).
  IF EXISTS (
    SELECT 1 FROM max_durable_execution_tasks c
    WHERE c.execution_scope->>'kind' = 'objective_orchestration' AND c.execution_scope->>'role' IN ('step','verifier') AND c.state = 'completed'
      AND NOT EXISTS (SELECT 1 FROM max_durable_execution_task_events e WHERE e.tenant_id = c.tenant_id AND e.task_id = c.id AND e.event = 'objective_verdict_applied')
  ) THEN RAISE EXCEPTION 'MAX-P0-005 C preflight failed: an objective child is completed without a verdict'; END IF;
  IF EXISTS (
    SELECT 1 FROM max_durable_execution_task_events WHERE event = 'objective_correction_decision'
    GROUP BY tenant_id, task_id HAVING count(*) > 1
  ) THEN RAISE EXCEPTION 'MAX-P0-005 C preflight failed: duplicate correction decisions'; END IF;
END $$;

-- ---------------------------------------------------------------- tables
CREATE TABLE IF NOT EXISTS max_p005_objective_edge_requirements (
  tenant_id          TEXT NOT NULL,
  task_id            UUID NOT NULL,
  depends_on_task_id UUID NOT NULL,
  requirement        TEXT NOT NULL CHECK (requirement IN ('required','optional')),
  recorded_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, task_id, depends_on_task_id),
  FOREIGN KEY (tenant_id, task_id, depends_on_task_id)
    REFERENCES max_durable_execution_task_dependencies (tenant_id, task_id, depends_on_task_id)
);

CREATE TABLE IF NOT EXISTS max_p005_objective_supersessions (
  tenant_id            TEXT NOT NULL,
  root_task_id         UUID NOT NULL,
  step_id              TEXT NOT NULL,
  ordinal              INTEGER NOT NULL CHECK (ordinal >= 1),
  superseded_task_id   UUID NOT NULL,
  replacement_task_id  UUID NOT NULL,
  reason               TEXT NOT NULL,
  recorded_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id, replacement_task_id),
  UNIQUE (tenant_id, superseded_task_id),
  UNIQUE (tenant_id, root_task_id, step_id, ordinal),
  FOREIGN KEY (tenant_id, root_task_id) REFERENCES max_durable_execution_tasks (tenant_id, id),
  FOREIGN KEY (tenant_id, superseded_task_id) REFERENCES max_durable_execution_tasks (tenant_id, id),
  FOREIGN KEY (tenant_id, replacement_task_id) REFERENCES max_durable_execution_tasks (tenant_id, id),
  CHECK (superseded_task_id <> replacement_task_id)
);

-- One persisted, irreversible INELIGIBLE decision per failed step (resolved
-- BEFORE any downstream terminalization). Eligible is never persisted.
CREATE UNIQUE INDEX IF NOT EXISTS max_durable_execution_task_events_one_correction_decision
  ON max_durable_execution_task_events (tenant_id, task_id)
  WHERE event = 'objective_correction_decision';
CREATE UNIQUE INDEX IF NOT EXISTS max_durable_execution_task_events_one_verdict
  ON max_durable_execution_task_events (tenant_id, task_id)
  WHERE event = 'objective_verdict_applied';
CREATE INDEX IF NOT EXISTS max_p005_objective_supersessions_root
  ON max_p005_objective_supersessions (tenant_id, root_task_id);

-- ------------------------------------------------- shared effective resolution
-- The ONE effective-step resolution (SQL twin of ObjectiveProgression.effectiveTaskId):
-- dependency evaluation, claim readiness and root aggregation all use it.
CREATE OR REPLACE FUNCTION max_p005_effective_task_id(p_tenant text, p_task uuid) RETURNS uuid
LANGUAGE plpgsql STABLE AS $$
-- guard-version: c1
DECLARE cur uuid := p_task; nxt uuid; i integer := 0;
BEGIN
  LOOP
    SELECT replacement_task_id INTO nxt FROM max_p005_objective_supersessions WHERE tenant_id = p_tenant AND superseded_task_id = cur;
    IF nxt IS NULL THEN RETURN cur; END IF;
    cur := nxt; i := i + 1;
    IF i > 32 THEN RAISE EXCEPTION 'MAX-P0-005 C: supersession chain exceeds the limit'; END IF;
  END LOOP;
END $$;

-- ---------------------------------------------------- immutability / truncate
CREATE OR REPLACE FUNCTION max_p005_objective_evidence_immutable() RETURNS trigger
LANGUAGE plpgsql AS $$ BEGIN
  RAISE EXCEPTION 'MAX-P0-005 C: objective graph evidence is append-only' USING ERRCODE = 'check_violation';
END $$;
DROP TRIGGER IF EXISTS max_p005_edge_requirements_no_update ON max_p005_objective_edge_requirements;
CREATE TRIGGER max_p005_edge_requirements_no_update BEFORE UPDATE OR DELETE ON max_p005_objective_edge_requirements
  FOR EACH ROW EXECUTE FUNCTION max_p005_objective_evidence_immutable();
DROP TRIGGER IF EXISTS max_p005_edge_requirements_no_truncate ON max_p005_objective_edge_requirements;
CREATE TRIGGER max_p005_edge_requirements_no_truncate BEFORE TRUNCATE ON max_p005_objective_edge_requirements
  FOR EACH STATEMENT EXECUTE FUNCTION max_reliability_forbid_delete();
DROP TRIGGER IF EXISTS max_p005_supersessions_no_update ON max_p005_objective_supersessions;
CREATE TRIGGER max_p005_supersessions_no_update BEFORE UPDATE OR DELETE ON max_p005_objective_supersessions
  FOR EACH ROW EXECUTE FUNCTION max_p005_objective_evidence_immutable();
DROP TRIGGER IF EXISTS max_p005_supersessions_no_truncate ON max_p005_objective_supersessions;
CREATE TRIGGER max_p005_supersessions_no_truncate BEFORE TRUNCATE ON max_p005_objective_supersessions
  FOR EACH STATEMENT EXECUTE FUNCTION max_reliability_forbid_delete();

-- --------------------------------------------------------- edge requirement guard
-- Only a transaction that holds the objective's own edge-policy or correction
-- capability (tx-local GUC = the root task id) may record a requirement, and
-- only for an existing edge between two children of that same root. Package B
-- admission records none: every admitted plan edge is required.
CREATE OR REPLACE FUNCTION max_p005_edge_requirement_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
-- guard-version: c1
DECLARE a max_durable_execution_tasks%ROWTYPE; b max_durable_execution_tasks%ROWTYPE;
BEGIN
  SELECT * INTO a FROM max_durable_execution_tasks WHERE id = NEW.task_id AND tenant_id = NEW.tenant_id;
  SELECT * INTO b FROM max_durable_execution_tasks WHERE id = NEW.depends_on_task_id AND tenant_id = NEW.tenant_id;
  IF a.id IS NULL OR b.id IS NULL OR a.parent_task_id IS NULL OR a.parent_task_id IS DISTINCT FROM b.parent_task_id
     OR a.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration' OR b.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration' THEN
    RAISE EXCEPTION 'MAX-P0-005 C: an edge requirement must join two children of one objective root';
  END IF;
  IF current_setting('max_p005.objective_edge_policy', true) IS DISTINCT FROM a.parent_task_id::text
     AND current_setting('max_p005.objective_correction', true) IS DISTINCT FROM a.parent_task_id::text THEN
    RAISE EXCEPTION 'MAX-P0-005 C: edge requirements can only be recorded by an authorized objective transaction';
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS max_p005_edge_requirement_guard ON max_p005_objective_edge_requirements;
CREATE TRIGGER max_p005_edge_requirement_guard BEFORE INSERT ON max_p005_objective_edge_requirements
  FOR EACH ROW EXECUTE FUNCTION max_p005_edge_requirement_guard();

-- --------------------------------------------------------- supersession guard
CREATE OR REPLACE FUNCTION max_p005_supersession_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
-- guard-version: c1
DECLARE root_row max_durable_execution_tasks%ROWTYPE; sup max_durable_execution_tasks%ROWTYPE; rep max_durable_execution_tasks%ROWTYPE;
        existing integer; max_retries integer; k text;
BEGIN
  IF current_setting('max_p005.objective_correction', true) IS DISTINCT FROM NEW.root_task_id::text THEN
    RAISE EXCEPTION 'MAX-P0-005 C: a supersession can only be recorded by an authorized correction transaction';
  END IF;
  SELECT * INTO root_row FROM max_durable_execution_tasks WHERE id = NEW.root_task_id AND tenant_id = NEW.tenant_id FOR UPDATE;
  IF NOT FOUND OR root_row.mission_id IS NOT NULL OR root_row.specialist <> 'max_objective'
     OR root_row.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration' OR root_row.execution_scope->>'role' IS DISTINCT FROM 'root' THEN
    RAISE EXCEPTION 'MAX-P0-005 C: supersession requires a canonical objective root';
  END IF;
  IF root_row.state IN ('completed','failed','cancelled','escalated') THEN
    RAISE EXCEPTION 'MAX-P0-005 C: a terminal objective cannot be corrected';
  END IF;
  SELECT * INTO sup FROM max_durable_execution_tasks WHERE id = NEW.superseded_task_id AND tenant_id = NEW.tenant_id;
  SELECT * INTO rep FROM max_durable_execution_tasks WHERE id = NEW.replacement_task_id AND tenant_id = NEW.tenant_id;
  IF sup.id IS NULL OR rep.id IS NULL OR sup.parent_task_id IS DISTINCT FROM NEW.root_task_id OR rep.parent_task_id IS DISTINCT FROM NEW.root_task_id THEN
    RAISE EXCEPTION 'MAX-P0-005 C: supersession tasks must be children of the same root and tenant';
  END IF;
  IF sup.state <> 'failed' THEN RAISE EXCEPTION 'MAX-P0-005 C: only a failed step can be superseded'; END IF;
  IF rep.state NOT IN ('queued','blocked_dependency') THEN RAISE EXCEPTION 'MAX-P0-005 C: a replacement must be a fresh unowned task'; END IF;
  IF sup.execution_scope IS DISTINCT FROM rep.execution_scope OR sup.specialist IS DISTINCT FROM rep.specialist
     OR NEW.step_id IS DISTINCT FROM rep.execution_scope->>'stepId' THEN
    RAISE EXCEPTION 'MAX-P0-005 C: a replacement must keep the step scope, specialist and step id';
  END IF;
  FOREACH k IN ARRAY ARRAY['planFingerprint','contractFingerprint','planRevision','stepId','kind','capability','authority','provider'] LOOP
    IF (sup.immutable_input->k) IS DISTINCT FROM (rep.immutable_input->k) THEN
      RAISE EXCEPTION 'MAX-P0-005 C: a correction cannot change %', k;
    END IF;
  END LOOP;
  IF rep.accepted_at < sup.accepted_at THEN RAISE EXCEPTION 'MAX-P0-005 C: a replacement cannot predate the task it supersedes'; END IF;
  -- Acyclic and linear: the replacement is brand new (never superseded, never a superseded of anything).
  IF EXISTS (SELECT 1 FROM max_p005_objective_supersessions WHERE tenant_id = NEW.tenant_id
             AND superseded_task_id = NEW.replacement_task_id) THEN
    RAISE EXCEPTION 'MAX-P0-005 C: supersession would create a cycle';
  END IF;
  SELECT count(*) INTO existing FROM max_p005_objective_supersessions WHERE tenant_id = NEW.tenant_id AND root_task_id = NEW.root_task_id AND step_id = NEW.step_id;
  IF NEW.ordinal <> existing + 1 THEN RAISE EXCEPTION 'MAX-P0-005 C: correction ordinal must be contiguous'; END IF;
  max_retries := (root_row.immutable_input->'contract'->'plan'->>'maxRetries')::integer;
  IF max_retries IS NULL OR NEW.ordinal > LEAST(3, max_retries) THEN RAISE EXCEPTION 'MAX-P0-005 C: correction limit reached for this step'; END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS max_p005_supersession_guard ON max_p005_objective_supersessions;
CREATE TRIGGER max_p005_supersession_guard BEFORE INSERT ON max_p005_objective_supersessions
  FOR EACH ROW EXECUTE FUNCTION max_p005_supersession_guard();

-- --------------------------------------------------------- progression guard
CREATE OR REPLACE FUNCTION max_p005_objective_progression_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
-- guard-version: c1
DECLARE role text; root_row max_durable_execution_tasks%ROWTYPE; live_children integer; unfinished integer; admitted boolean;
BEGIN
  IF NEW.execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration' THEN RETURN NEW; END IF;
  role := NEW.execution_scope->>'role';

  IF role = 'root' THEN
    -- The root is ADMINISTERED, never leased (approved deviation from the original specification, ruling U1).
    IF NEW.ownership_token IS NOT NULL OR NEW.lease_expires_at IS NOT NULL OR NEW.state IN ('claimed','running','awaiting_verification') THEN
      RAISE EXCEPTION 'MAX-P0-005 C: an objective root is administered and cannot be leased, claimed or owned';
    END IF;
    IF TG_OP = 'UPDATE' AND NEW.fence_epoch IS DISTINCT FROM OLD.fence_epoch THEN
      RAISE EXCEPTION 'MAX-P0-005 C: an objective root has no fence epoch';
    END IF;
    IF TG_OP = 'UPDATE' AND NEW.state IN ('completed','failed','cancelled','escalated') AND OLD.state IS DISTINCT FROM NEW.state THEN
      SELECT count(*) INTO live_children FROM max_durable_execution_tasks c
        WHERE c.tenant_id = NEW.tenant_id AND c.parent_task_id = NEW.id AND c.state NOT IN ('completed','failed','cancelled','escalated');
      IF live_children > 0 THEN RAISE EXCEPTION 'MAX-P0-005 C: a terminal objective root requires terminal children'; END IF;
      IF NEW.state = 'completed' THEN
        IF current_setting('max_p005.objective_root_aggregation', true) IS DISTINCT FROM NEW.id::text THEN
          RAISE EXCEPTION 'MAX-P0-005 C: an objective root completes only through verified aggregation';
        END IF;
        SELECT EXISTS (SELECT 1 FROM max_durable_execution_task_events e WHERE e.tenant_id = NEW.tenant_id AND e.task_id = NEW.id AND e.event = 'objective_plan_admitted') INTO admitted;
        IF NOT admitted THEN RAISE EXCEPTION 'MAX-P0-005 C: an objective root without an admitted plan cannot complete'; END IF;
        SELECT count(*) INTO unfinished FROM max_durable_execution_tasks c
          WHERE c.tenant_id = NEW.tenant_id AND c.parent_task_id = NEW.id
            AND NOT EXISTS (SELECT 1 FROM max_p005_objective_supersessions s WHERE s.tenant_id = c.tenant_id AND s.superseded_task_id = c.id)
            AND c.state <> 'completed';
        IF unfinished > 0 OR NOT EXISTS (SELECT 1 FROM max_durable_execution_tasks c WHERE c.tenant_id = NEW.tenant_id AND c.parent_task_id = NEW.id) THEN
          RAISE EXCEPTION 'MAX-P0-005 C: every effective step must be completed before the objective completes';
        END IF;
      END IF;
    END IF;
    RETURN NEW;
  END IF;

  IF role IN ('step','verifier') THEN
    IF TG_OP = 'INSERT' THEN
      SELECT * INTO root_row FROM max_durable_execution_tasks WHERE id = NEW.parent_task_id AND tenant_id = NEW.tenant_id;
      IF FOUND AND root_row.state IN ('completed','failed','cancelled','escalated') THEN
        RAISE EXCEPTION 'MAX-P0-005 C: no work can be added beneath a terminal objective root';
      END IF;
      IF NEW.state NOT IN ('queued','blocked_dependency') OR NEW.ownership_token IS NOT NULL THEN
        RAISE EXCEPTION 'MAX-P0-005 C: an objective child is created unowned and waiting';
      END IF;
      RETURN NEW;
    END IF;
    IF NEW.state = 'completed' AND OLD.state IS DISTINCT FROM 'completed' THEN
      IF current_setting('max_p005.objective_verdict', true) IS DISTINCT FROM NEW.id::text OR OLD.state <> 'awaiting_verification' THEN
        RAISE EXCEPTION 'MAX-P0-005 C: reported is not verified; an objective task completes only through a trusted verdict';
      END IF;
    END IF;
    IF NEW.state IN ('claimed','running') AND OLD.state IS DISTINCT FROM NEW.state THEN
      SELECT * INTO root_row FROM max_durable_execution_tasks WHERE id = NEW.parent_task_id AND tenant_id = NEW.tenant_id;
      IF NOT FOUND OR root_row.state IN ('completed','failed','cancelled','escalated') THEN
        RAISE EXCEPTION 'MAX-P0-005 C: no objective task can be claimed beneath a terminal root';
      END IF;
    END IF;
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS max_p005_objective_progression_guard ON max_durable_execution_tasks;
CREATE TRIGGER max_p005_objective_progression_guard BEFORE INSERT OR UPDATE ON max_durable_execution_tasks
  FOR EACH ROW EXECUTE FUNCTION max_p005_objective_progression_guard();

COMMIT;
