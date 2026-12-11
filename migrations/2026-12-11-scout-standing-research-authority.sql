-- SCOUT-P0-022. Apply separately from deployment, with operational approval.
-- Historical v1 release rows and their trigger behavior are preserved.
BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='30s';

CREATE FUNCTION scout_research_expected_objective_id(grant_id text, mission_id text, mission_hash text)
RETURNS uuid LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE p text := 'max-p0-006-research-objective:v1'; s text; h text;
BEGIN
  s := array_to_string(ARRAY[char_length(p)||':'||p, '2:10', char_length(grant_id)||':'||grant_id,
    char_length(mission_id)||':'||mission_id, char_length(mission_hash)||':'||mission_hash], '|');
  h := encode(sha256(convert_to(s, 'UTF8')), 'hex');
  RETURN (substr(h,1,8)||'-'||substr(h,9,4)||'-5'||substr(h,14,3)||'-'||
    lpad(to_hex((get_byte(decode(h,'hex'),8) & 63) | 128),2,'0')||substr(h,19,2)||'-'||substr(h,21,12))::uuid;
END $$;

CREATE OR REPLACE FUNCTION scout_research_cycle_released() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE g scout_research_only_grants%ROWTYPE; allowance integer; consumed integer; root_id text; objective_id uuid;
BEGIN
  SELECT * INTO g FROM scout_research_only_grants WHERE grant_id=NEW.grant_id FOR UPDATE;
  IF NOT FOUND OR g.tenant_id<>NEW.tenant_id OR g.revoked_at IS NOT NULL
    OR clock_timestamp()<g.not_before OR clock_timestamp()>=g.expires_at THEN
    RAISE EXCEPTION 'research_only_grant_window_inactive';
  END IF;
  SELECT count(*) INTO consumed FROM scout_research_only_cycles WHERE grant_id=NEW.grant_id;
  IF consumed>=g.max_cycles THEN RAISE EXCEPTION 'research_only_cycles_exhausted'; END IF;
  IF g.manifest->>'authorizationPolicyVersion'='scout-research-authorization-v2' THEN
    IF NEW.state<>'claimed' OR NEW.cycle_number<>consumed+1 THEN RAISE EXCEPTION 'research_only_cycle_sequence_invalid'; END IF;
    IF g.manifest->>'objectiveBinding'<>'grant_mission_deterministic_v1' OR
      NEW.cycle_id !~ '^obj:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}:[1-9][0-9]*$' THEN
      RAISE EXCEPTION 'research_only_objective_not_authorized';
    END IF;
    root_id := split_part(NEW.cycle_id, ':', 2);
    IF NEW.cycle_id<>('obj:'||root_id||':'||NEW.cycle_number::text) THEN
      RAISE EXCEPTION 'research_only_objective_not_authorized';
    END IF;
    SELECT t.objective_id INTO objective_id FROM max_durable_execution_tasks t
      WHERE t.id=root_id::uuid AND t.tenant_id='10' AND t.parent_task_id IS NULL
        AND t.execution_scope->>'kind'='objective_orchestration' AND t.execution_scope->>'role'='root'
        AND t.state NOT IN ('completed','failed','cancelled','escalated');
    IF objective_id IS DISTINCT FROM scout_research_expected_objective_id(g.grant_id,
      g.manifest->>'researchMissionId', g.manifest->>'researchMissionHash') THEN
      RAISE EXCEPTION 'research_only_objective_not_authorized';
    END IF;
  ELSE
    SELECT COALESCE(max(released_cycles),0) INTO allowance FROM scout_research_cycle_releases WHERE grant_id=NEW.grant_id;
    IF consumed>=allowance OR NEW.cycle_number>allowance THEN RAISE EXCEPTION 'research_only_awaiting_cycle_release'; END IF;
    IF NEW.state<>'claimed' OR NEW.cycle_number<>consumed+1 THEN RAISE EXCEPTION 'research_only_cycle_sequence_invalid'; END IF;
  END IF;
  RETURN NEW;
END $$;
COMMENT ON FUNCTION scout_research_cycle_released() IS 'scout-standing-research-authority-v2';

COMMIT;
