-- ATLAS-PERSIST-002. Refuse to remove any historical Atlas evidence.
BEGIN;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM atlas_artifact_versions LIMIT 1) THEN
    RAISE EXCEPTION 'Atlas artifact history exists; rollback refused' USING ERRCODE = '55000';
  END IF;
END $$;
DROP TABLE atlas_artifact_versions;
DROP FUNCTION atlas_artifact_insert_guard();
DROP FUNCTION atlas_artifact_mutation_guard();
-- pgcrypto is shared and is intentionally retained.
COMMIT;
