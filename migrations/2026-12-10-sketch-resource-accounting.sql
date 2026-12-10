-- SKETCH-INTEGRATION-IMPLEMENT-004. Additive; apply only to disposable PostgreSQL here.
-- The Max objective root event ledger remains the cumulative budget authority.
BEGIN;
CREATE TABLE IF NOT EXISTS sketch_resource_uses (
  tenant_id TEXT NOT NULL,
  root_task_id UUID NOT NULL,
  child_task_id UUID NOT NULL,
  fence_epoch BIGINT NOT NULL CHECK (fence_epoch >= 0),
  dimension TEXT NOT NULL CHECK (dimension IN ('usd','calls','revision_iterations')),
  effect_key TEXT NOT NULL,
  fingerprint TEXT NOT NULL CHECK (fingerprint ~ '^[a-f0-9]{64}$'),
  amount_micro NUMERIC(30,0) NOT NULL CHECK (amount_micro > 0),
  actual_micro NUMERIC(30,0),
  state TEXT NOT NULL CHECK (state IN ('reserved','attempted','uncertain','settled','released')),
  provider TEXT NOT NULL,
  deadline_at TIMESTAMPTZ NOT NULL,
  reservation_id UUID NOT NULL UNIQUE,
  synthetic BOOLEAN NOT NULL CHECK (synthetic),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id,root_task_id,child_task_id,fence_epoch,dimension,effect_key),
  FOREIGN KEY (tenant_id,root_task_id) REFERENCES max_durable_execution_tasks(tenant_id,id),
  FOREIGN KEY (tenant_id,child_task_id) REFERENCES sketch_objective_turns(tenant_id,child_task_id),
  CHECK (actual_micro IS NULL OR (actual_micro >= 0 AND actual_micro <= amount_micro)),
  CHECK ((state='settled')=(actual_micro IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS sketch_resource_uses_root ON sketch_resource_uses(tenant_id,root_task_id,dimension);
CREATE TABLE IF NOT EXISTS sketch_resource_use_events (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id TEXT NOT NULL, root_task_id UUID NOT NULL, child_task_id UUID NOT NULL,
  fence_epoch BIGINT NOT NULL, dimension TEXT NOT NULL, effect_key TEXT NOT NULL,
  event TEXT NOT NULL CHECK (event IN ('reserved','attempted','uncertain','settled','released')),
  detail JSONB NOT NULL,
  at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id,root_task_id,child_task_id,fence_epoch,dimension,effect_key,event),
  FOREIGN KEY (tenant_id,root_task_id,child_task_id,fence_epoch,dimension,effect_key)
    REFERENCES sketch_resource_uses(tenant_id,root_task_id,child_task_id,fence_epoch,dimension,effect_key)
);
CREATE OR REPLACE FUNCTION sketch_resource_use_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP='DELETE' THEN RAISE EXCEPTION 'Sketch resource history is immutable'; END IF;
  IF (NEW.tenant_id,NEW.root_task_id,NEW.child_task_id,NEW.fence_epoch,NEW.dimension,NEW.effect_key,
      NEW.fingerprint,NEW.amount_micro,NEW.provider,NEW.deadline_at,NEW.reservation_id,NEW.synthetic,NEW.created_at)
    IS DISTINCT FROM
     (OLD.tenant_id,OLD.root_task_id,OLD.child_task_id,OLD.fence_epoch,OLD.dimension,OLD.effect_key,
      OLD.fingerprint,OLD.amount_micro,OLD.provider,OLD.deadline_at,OLD.reservation_id,OLD.synthetic,OLD.created_at)
  THEN RAISE EXCEPTION 'Sketch resource identity is immutable'; END IF;
  IF NOT ((OLD.state='reserved' AND NEW.state IN ('attempted','released')) OR
          (OLD.state='attempted' AND NEW.state IN ('uncertain','settled','released')) OR
          (OLD.state='uncertain' AND NEW.state IN ('settled','released')))
  THEN RAISE EXCEPTION 'Sketch resource transition invalid'; END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS sketch_resource_use_guard ON sketch_resource_uses;
CREATE TRIGGER sketch_resource_use_guard BEFORE UPDATE OR DELETE ON sketch_resource_uses
  FOR EACH ROW EXECUTE FUNCTION sketch_resource_use_guard();
CREATE OR REPLACE FUNCTION sketch_resource_event_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Sketch resource events are immutable'; END $$;
DROP TRIGGER IF EXISTS sketch_resource_event_immutable ON sketch_resource_use_events;
CREATE TRIGGER sketch_resource_event_immutable BEFORE UPDATE OR DELETE ON sketch_resource_use_events
  FOR EACH ROW EXECUTE FUNCTION sketch_resource_event_immutable();
COMMIT;
