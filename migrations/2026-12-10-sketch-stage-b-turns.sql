-- SKETCH-INTEGRATION-IMPLEMENT-002. Operator-applied; disposable PostgreSQL only.
-- Stage B persists non-claimable turns under a root that opted in at creation.
BEGIN;
DO $$ BEGIN
  IF to_regclass('sketch_cer_admission_identities') IS NULL OR to_regclass('max_durable_execution_tasks') IS NULL
    OR to_regclass('specialist_delegations') IS NULL OR to_regclass('sketch_sites') IS NULL THEN
    RAISE EXCEPTION 'Sketch Stage B prerequisites are missing';
  END IF;
END $$;
CREATE TABLE IF NOT EXISTS sketch_objective_turn_windows (
  tenant_id TEXT NOT NULL,
  root_task_id UUID NOT NULL,
  objective_id TEXT NOT NULL,
  mode TEXT NOT NULL CHECK (mode='sketch_turns_v1'),
  policy_hash TEXT NOT NULL CHECK (policy_hash ~ '^[a-f0-9]{64}$'),
  policy JSONB NOT NULL,
  state TEXT NOT NULL DEFAULT 'open' CHECK (state IN ('open','closing','closed')),
  synthetic BOOLEAN NOT NULL CHECK (synthetic),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id,root_task_id),
  UNIQUE (tenant_id,root_task_id,objective_id),
  FOREIGN KEY (tenant_id,root_task_id) REFERENCES max_durable_execution_tasks(tenant_id,id),
  CHECK (policy->>'mode'='sketch_turns_v1')
);
CREATE UNIQUE INDEX IF NOT EXISTS sketch_stage_b_delegation_tenant_identity
  ON specialist_delegations(tenant_id,id);
CREATE TABLE IF NOT EXISTS sketch_objective_turns (
  tenant_id TEXT NOT NULL,
  root_task_id UUID NOT NULL,
  logical_request_key TEXT NOT NULL,
  turn_id UUID NOT NULL UNIQUE,
  ordinal INTEGER NOT NULL CHECK (ordinal > 0),
  cer_id TEXT NOT NULL,
  objective_id TEXT NOT NULL,
  site_id TEXT NOT NULL,
  capability TEXT NOT NULL CHECK (capability IN ('site_design','site_revision','visual_evaluation')),
  authority TEXT NOT NULL CHECK (authority IN ('draft','observe')),
  parent_revision_id TEXT,
  source_hash TEXT,
  snapshot_hash TEXT NOT NULL CHECK (snapshot_hash ~ '^[a-f0-9]{64}$'),
  admission_fingerprint TEXT NOT NULL CHECK (admission_fingerprint ~ '^[a-f0-9]{64}$'),
  execution_fingerprint TEXT NOT NULL CHECK (execution_fingerprint ~ '^[a-f0-9]{64}$'),
  child_task_id UUID NOT NULL,
  delegation_id UUID NOT NULL,
  finalized_request JSONB NOT NULL,
  synthetic BOOLEAN NOT NULL CHECK (synthetic),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id,logical_request_key),
  UNIQUE (cer_id), UNIQUE (tenant_id,root_task_id,ordinal),
  UNIQUE (tenant_id,child_task_id), UNIQUE (tenant_id,delegation_id),
  FOREIGN KEY (tenant_id,root_task_id) REFERENCES sketch_objective_turn_windows(tenant_id,root_task_id),
  FOREIGN KEY (tenant_id,root_task_id,objective_id)
    REFERENCES sketch_objective_turn_windows(tenant_id,root_task_id,objective_id),
  FOREIGN KEY (tenant_id,logical_request_key) REFERENCES sketch_cer_admission_identities(tenant_id,logical_request_key),
  FOREIGN KEY (tenant_id,child_task_id) REFERENCES max_durable_execution_tasks(tenant_id,id),
  FOREIGN KEY (tenant_id,delegation_id) REFERENCES specialist_delegations(tenant_id,id),
  FOREIGN KEY (tenant_id,site_id) REFERENCES sketch_sites(tenant_id,site_id),
  CHECK (finalized_request->>'requestId'=cer_id),
  CHECK (finalized_request->>'taskId'=child_task_id::text),
  CHECK (finalized_request->>'delegationId'=delegation_id::text),
  CHECK (finalized_request->'idempotency'->>'requestFingerprint'=execution_fingerprint)
);
CREATE TABLE IF NOT EXISTS sketch_objective_turn_events (
  event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  logical_request_key TEXT NOT NULL,
  event_key TEXT NOT NULL,
  event_type TEXT NOT NULL CHECK (event_type IN ('admitted','verification_pending','verified','failed','cancelled')),
  detail JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id,logical_request_key,event_key),
  FOREIGN KEY (tenant_id,logical_request_key) REFERENCES sketch_objective_turns(tenant_id,logical_request_key)
);
CREATE TABLE IF NOT EXISTS sketch_objective_window_events (
  event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  root_task_id UUID NOT NULL,
  event_type TEXT NOT NULL CHECK (event_type IN ('open','closing','closed')),
  detail JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id,root_task_id,event_type),
  FOREIGN KEY (tenant_id,root_task_id) REFERENCES sketch_objective_turn_windows(tenant_id,root_task_id)
);
CREATE OR REPLACE FUNCTION sketch_stage_b_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Sketch Stage B history is immutable'; END $$;
DROP TRIGGER IF EXISTS sketch_objective_turns_immutable ON sketch_objective_turns;
CREATE TRIGGER sketch_objective_turns_immutable BEFORE UPDATE OR DELETE ON sketch_objective_turns
  FOR EACH ROW EXECUTE FUNCTION sketch_stage_b_immutable();
DROP TRIGGER IF EXISTS sketch_objective_turn_events_immutable ON sketch_objective_turn_events;
CREATE TRIGGER sketch_objective_turn_events_immutable BEFORE UPDATE OR DELETE ON sketch_objective_turn_events
  FOR EACH ROW EXECUTE FUNCTION sketch_stage_b_immutable();
DROP TRIGGER IF EXISTS sketch_objective_window_events_immutable ON sketch_objective_window_events;
CREATE TRIGGER sketch_objective_window_events_immutable BEFORE UPDATE OR DELETE ON sketch_objective_window_events
  FOR EACH ROW EXECUTE FUNCTION sketch_stage_b_immutable();
CREATE OR REPLACE FUNCTION sketch_stage_b_window_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.tenant_id IS DISTINCT FROM OLD.tenant_id OR NEW.root_task_id IS DISTINCT FROM OLD.root_task_id
     OR NEW.objective_id IS DISTINCT FROM OLD.objective_id OR NEW.mode IS DISTINCT FROM OLD.mode
     OR NEW.policy_hash IS DISTINCT FROM OLD.policy_hash OR NEW.policy IS DISTINCT FROM OLD.policy
     OR NEW.synthetic IS DISTINCT FROM OLD.synthetic OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
    RAISE EXCEPTION 'Sketch turn policy is immutable';
  END IF;
  IF NOT ((OLD.state='open' AND NEW.state='closing') OR (OLD.state='closing' AND NEW.state='closed')) THEN
    RAISE EXCEPTION 'Sketch turn window transition invalid';
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS sketch_stage_b_window_guard ON sketch_objective_turn_windows;
CREATE TRIGGER sketch_stage_b_window_guard BEFORE UPDATE ON sketch_objective_turn_windows
  FOR EACH ROW EXECUTE FUNCTION sketch_stage_b_window_guard();
-- Extend only the objective child guard's post-plan admission classification.
-- The P0 external-action guards remain untouched. Fail if the reviewed r3
-- guard has drifted, rather than replacing an unknown policy body.
DO $sketch_guard$
DECLARE definition TEXT; old_rule TEXT; new_rule TEXT;
BEGIN
  definition := pg_get_functiondef('max_p005_objective_child_guard()'::regprocedure);
  IF position('guard-version: r3' IN definition)=0 THEN RAISE EXCEPTION 'Sketch Stage B requires objective child guard r3'; END IF;
  IF position('sketch-stage-b-guard: v1' IN definition)>0 THEN RETURN; END IF;
  old_rule := 'current_setting(''max_p005.objective_correction'', true) IS DISTINCT FROM NEW.parent_task_id::text
       OR NOT (NEW.immutable_input ? ''correction'')';
  IF position(old_rule IN definition)=0 THEN RAISE EXCEPTION 'Sketch Stage B objective guard shape changed'; END IF;
  new_rule := 'NOT ((current_setting(''max_p005.objective_correction'', true) = NEW.parent_task_id::text
       AND NEW.immutable_input ? ''correction'')
       OR (current_setting(''sketch_stage_b.admission'', true) = NEW.parent_task_id::text
       AND NEW.specialist = ''sketch'' AND NEW.execution_scope->>''sketchTurn'' = ''true''
       AND NEW.immutable_input->>''sketchTurn'' = ''true''
       AND parent_row.immutable_input->''sketchObjectiveMode''->>''mode'' = ''sketch_turns_v1''
       AND parent_row.immutable_input->''sketchObjectiveMode''->>''synthetic'' = ''true'')) /* sketch-stage-b-guard: v1 */';
  EXECUTE replace(definition, old_rule, new_rule);
END $sketch_guard$;
COMMIT;
