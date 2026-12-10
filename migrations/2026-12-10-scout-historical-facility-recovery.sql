BEGIN;
-- SPEC-SCOUT-FACILITY-004A. Apply through the normal reviewed migration path.
-- A recovery has its own authority and ledger; completed cycle rows are never reopened.
CREATE TABLE scout_historical_facility_recoveries (
  id text PRIMARY KEY CHECK (id ~ '^[a-f0-9]{64}$'),
  tenant_id text NOT NULL CHECK (tenant_id='10'),
  root_task_id uuid NOT NULL,
  source_grant_id text NOT NULL,
  source_cycle_number integer NOT NULL,
  research_mission_id text NOT NULL REFERENCES scout_research_missions(id),
  authorization_ref text NOT NULL UNIQUE,
  manifest_hash text NOT NULL CHECK (manifest_hash ~ '^[a-f0-9]{64}$'),
  manifest jsonb NOT NULL,
  operator_id text NOT NULL,
  classifier_version text NOT NULL CHECK (classifier_version='anchor-facility-research-v3'),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (id,tenant_id,research_mission_id),
  FOREIGN KEY (source_grant_id,source_cycle_number)
    REFERENCES scout_research_only_cycles(grant_id,cycle_number)
);
CREATE TABLE scout_historical_facility_recovery_items (
  id bigserial PRIMARY KEY,
  recovery_id text NOT NULL,
  tenant_id text NOT NULL CHECK (tenant_id='10'),
  research_mission_id text NOT NULL REFERENCES scout_research_missions(id),
  search_fingerprint text NOT NULL,
  plan_version text NOT NULL,
  ticket_version text NOT NULL,
  candidate_key text NOT NULL,
  place_id text NOT NULL,
  original_state text NOT NULL,
  original_reason text NOT NULL,
  original_outcome jsonb NOT NULL,
  original_attempts bigint NOT NULL,
  attempt_token uuid NOT NULL,
  attempted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  classifier_version text NOT NULL CHECK (classifier_version='anchor-facility-research-v3'),
  state text NOT NULL DEFAULT 'claimed' CHECK (state IN ('claimed','finished')),
  final_state text,
  final_reason text,
  final_evidence jsonb,
  candidate_id bigint,
  finished_at timestamptz,
  UNIQUE (tenant_id,search_fingerprint,plan_version,ticket_version,candidate_key),
  UNIQUE (recovery_id,place_id),
  UNIQUE (id,tenant_id,research_mission_id),
  FOREIGN KEY (recovery_id,tenant_id,research_mission_id)
    REFERENCES scout_historical_facility_recoveries(id,tenant_id,research_mission_id),
  FOREIGN KEY (tenant_id,search_fingerprint,plan_version,ticket_version,candidate_key)
    REFERENCES scout_candidate_work(tenant_id,search_fingerprint,plan_version,ticket_version,candidate_key),
  CHECK ((state='claimed' AND finished_at IS NULL AND final_state IS NULL AND final_reason IS NULL AND candidate_id IS NULL)
      OR (state='finished' AND finished_at IS NOT NULL AND final_state IS NOT NULL AND final_reason IS NOT NULL))
);
ALTER TABLE scout_research_candidates
  ALTER COLUMN grant_id DROP NOT NULL,
  ALTER COLUMN cycle_number DROP NOT NULL,
  ADD COLUMN recovery_item_id bigint,
  ADD CONSTRAINT scout_research_candidate_origin_check CHECK
    ((grant_id IS NOT NULL AND cycle_number IS NOT NULL AND recovery_item_id IS NULL)
      OR (grant_id IS NULL AND cycle_number IS NULL AND recovery_item_id IS NOT NULL)),
  ADD CONSTRAINT scout_research_candidate_recovery_fk FOREIGN KEY (recovery_item_id,tenant_id,research_mission_id)
    REFERENCES scout_historical_facility_recovery_items(id,tenant_id,research_mission_id);
CREATE UNIQUE INDEX scout_research_candidate_recovery_one ON scout_research_candidates(recovery_item_id)
  WHERE recovery_item_id IS NOT NULL;
CREATE UNIQUE INDEX scout_research_candidate_recovery_pair ON scout_research_candidates(id,recovery_item_id);
ALTER TABLE scout_historical_facility_recovery_items ADD CONSTRAINT scout_facility_recovery_candidate_fk
  FOREIGN KEY(candidate_id,id) REFERENCES scout_research_candidates(id,recovery_item_id);

CREATE FUNCTION scout_facility_recovery_item_forward() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.state <> 'claimed' OR NEW.state <> 'finished'
    OR (to_jsonb(NEW) - ARRAY['state','final_state','final_reason','final_evidence','candidate_id','finished_at'])
       IS DISTINCT FROM (to_jsonb(OLD) - ARRAY['state','final_state','final_reason','final_evidence','candidate_id','finished_at'])
  THEN RAISE EXCEPTION 'facility_recovery_item_permanent'; END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER scout_facility_recovery_no_delete BEFORE DELETE OR TRUNCATE ON scout_historical_facility_recoveries
  FOR EACH STATEMENT EXECUTE FUNCTION scout_research_only_permanent();
CREATE TRIGGER scout_facility_recovery_no_update BEFORE UPDATE ON scout_historical_facility_recoveries
  FOR EACH STATEMENT EXECUTE FUNCTION scout_research_only_permanent();
CREATE TRIGGER scout_facility_recovery_item_no_delete BEFORE DELETE OR TRUNCATE ON scout_historical_facility_recovery_items
  FOR EACH STATEMENT EXECUTE FUNCTION scout_research_only_permanent();
CREATE TRIGGER scout_facility_recovery_item_forward BEFORE UPDATE ON scout_historical_facility_recovery_items
  FOR EACH ROW EXECUTE FUNCTION scout_facility_recovery_item_forward();
COMMIT;
