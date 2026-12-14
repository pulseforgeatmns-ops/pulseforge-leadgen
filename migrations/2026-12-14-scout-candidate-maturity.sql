-- SCOUT-P0-035. Apply only through a separately authorized migration workflow.
BEGIN;
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE UNIQUE INDEX IF NOT EXISTS scout_research_candidates_tenant_identity
  ON scout_research_candidates (tenant_id, id);

CREATE TABLE scout_candidate_maturity_records (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id text NOT NULL CHECK (tenant_id = '10'),
  research_candidate_id bigint NOT NULL,
  premises_key text NOT NULL CHECK (length(btrim(premises_key)) > 0),
  kind text NOT NULL CHECK (kind IN ('evidence','assessment')),
  dimension text NOT NULL CHECK (length(btrim(dimension)) > 0),
  finding text NOT NULL CHECK (finding IN ('supported','contradicted','unknown','conflicted')),
  source_ref text,
  source_observed_at timestamptz,
  assessment_version text,
  evidence_record_ids uuid[] NOT NULL DEFAULT '{}',
  conflict_record_ids uuid[] NOT NULL DEFAULT '{}',
  payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
  record_sha256 text NOT NULL CHECK (record_sha256 ~ '^[a-f0-9]{64}$'),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (tenant_id, research_candidate_id)
    REFERENCES scout_research_candidates (tenant_id, id),
  UNIQUE (tenant_id, research_candidate_id, record_sha256),
  CHECK ((kind='evidence' AND source_ref IS NOT NULL AND btrim(source_ref) <> ''
          AND source_observed_at IS NOT NULL AND assessment_version IS NULL
          AND cardinality(evidence_record_ids)=0)
      OR (kind='assessment' AND assessment_version IS NOT NULL
          AND btrim(assessment_version) <> '' AND source_ref IS NULL
          AND source_observed_at IS NULL
          AND (finding IN ('unknown','conflicted') OR cardinality(evidence_record_ids)>0)))
);
CREATE INDEX scout_candidate_maturity_history
  ON scout_candidate_maturity_records (tenant_id, research_candidate_id, premises_key, created_at, id);

-- The store is append-only; references may only point to already committed
-- records for the same tenant, candidate and premises. No parent evidence is
-- silently promoted to a child facility.
CREATE FUNCTION scout_candidate_maturity_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE ref_id uuid; ref_row scout_candidate_maturity_records%ROWTYPE;
BEGIN
  IF TG_OP <> 'INSERT' THEN RAISE EXCEPTION 'candidate_maturity_immutable'; END IF;
  FOREACH ref_id IN ARRAY (NEW.evidence_record_ids || NEW.conflict_record_ids) LOOP
    SELECT * INTO ref_row FROM scout_candidate_maturity_records WHERE id=ref_id;
    IF NOT FOUND OR ref_row.tenant_id <> NEW.tenant_id
      OR ref_row.research_candidate_id <> NEW.research_candidate_id
      OR ref_row.premises_key <> NEW.premises_key
      OR ref_row.kind <> 'evidence'
      OR (NEW.kind='evidence' AND ref_row.dimension <> NEW.dimension)
    THEN RAISE EXCEPTION 'candidate_maturity_reference_scope'; END IF;
  END LOOP;
  IF NEW.finding = 'conflicted' AND cardinality(NEW.conflict_record_ids)=0 THEN
    RAISE EXCEPTION 'candidate_maturity_conflict_reference_required';
  END IF;
  IF NEW.kind='evidence' AND NEW.finding IN ('supported','contradicted')
    AND NEW.payload->>'subjectScope'='organization'
    AND NOT (jsonb_typeof(NEW.payload->'applicablePremises')='array'
      AND NEW.payload->'applicablePremises' ? NEW.premises_key)
  THEN RAISE EXCEPTION 'candidate_maturity_organization_scope'; END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER scout_candidate_maturity_insert_guard
  BEFORE INSERT ON scout_candidate_maturity_records
  FOR EACH ROW EXECUTE FUNCTION scout_candidate_maturity_guard();
CREATE TRIGGER scout_candidate_maturity_no_update
  BEFORE UPDATE ON scout_candidate_maturity_records
  FOR EACH ROW EXECUTE FUNCTION scout_candidate_maturity_guard();
CREATE TRIGGER scout_candidate_maturity_no_delete
  BEFORE DELETE ON scout_candidate_maturity_records
  FOR EACH ROW EXECUTE FUNCTION scout_candidate_maturity_guard();
CREATE TRIGGER scout_candidate_maturity_no_truncate
  BEFORE TRUNCATE ON scout_candidate_maturity_records
  FOR EACH STATEMENT EXECUTE FUNCTION scout_candidate_maturity_guard();
COMMIT;
