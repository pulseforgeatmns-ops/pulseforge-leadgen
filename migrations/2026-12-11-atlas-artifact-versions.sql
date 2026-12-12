-- ATLAS-PERSIST-002. Apply only through an authorized migration process.
-- The application role must be distinct from the table owner and must not be
-- a superuser or carry BYPASSRLS. No grant to an application role is made here.
BEGIN;
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE atlas_artifact_versions (
  physical_id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  mission_id TEXT NOT NULL,
  logical_id TEXT NOT NULL,
  artifact_type TEXT NOT NULL,
  version INTEGER NOT NULL CHECK (version > 0),
  parent_physical_id TEXT,
  canonical_json TEXT NOT NULL,
  preimage_json TEXT NOT NULL,
  content_digest TEXT NOT NULL CHECK (content_digest ~ '^sha256:[0-9a-f]{64}$'),
  digest_profile TEXT NOT NULL CHECK (digest_profile = 'PF-ATLAS-JCS-SHA256-v1'),
  dependency_refs JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(dependency_refs) = 'array'),
  evidence_refs JSONB NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(evidence_refs) = 'array'),
  responsible_actor TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (tenant_id, mission_id, logical_id, version),
  CHECK ((version = 1) = (parent_physical_id IS NULL)),
  CHECK (length(tenant_id) > 0 AND length(mission_id) > 0 AND length(logical_id) > 0)
);
CREATE INDEX atlas_artifact_versions_mission_history
  ON atlas_artifact_versions (tenant_id, mission_id, created_at, physical_id);
REVOKE ALL ON atlas_artifact_versions FROM PUBLIC;
-- No application login is granted this role by the migration. A separately
-- authorized Max decision writer must receive membership through deployment governance.
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='atlas_review_decision_writer') THEN
    CREATE ROLE atlas_review_decision_writer NOLOGIN;
  END IF;
END $$;

CREATE FUNCTION atlas_artifact_insert_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  owning_mission RECORD;
  preceding RECORD;
  ref JSONB;
  linked RECORD;
  required_roles TEXT[];
  role_name TEXT;
  binding JSONB;
  expected_type TEXT;
  allowed_fields TEXT[];
  article JSONB;
  review_payload JSONB;
  disposition_payload JSONB;
  qualification_payload JSONB;
  contact_payload JSONB;
  pitch_payload JSONB;
  item_payload JSONB;
  assessment_payload JSONB;
  article_ref JSONB;
  review_ref JSONB;
  applicability_ref JSONB;
  applicability_payload JSONB;
  applicability_audit JSONB;
  contact_ref JSONB;
  pitch_ref JSONB;
  item_ref JSONB;
  contribution_ref JSONB;
  objective_ref JSONB;
  recipient_ref JSONB;
  sender_ref JSONB;
  authorization_ref JSONB;
  package_preimage JSONB;
BEGIN
  -- Serialize writers for this logical artifact, including initially empty histories.
  PERFORM pg_advisory_xact_lock(hashtextextended(
    NEW.tenant_id || E'\x1f' || NEW.mission_id || E'\x1f' || NEW.logical_id, 917));
  SELECT tenant_id, objective, payload INTO owning_mission
    FROM acquisition_missions WHERE id = NEW.mission_id;
  IF NOT FOUND OR owning_mission.tenant_id <> NEW.tenant_id THEN
    RAISE EXCEPTION 'atlas mission scope invalid' USING ERRCODE = '23514';
  END IF;
  IF owning_mission.payload->>'runtimeOwner' IS DISTINCT FROM 'amo' THEN
    RAISE EXCEPTION 'atlas mission runtime owner unproven' USING ERRCODE = '23514';
  END IF;
  IF (NEW.artifact_type='max.seo_review_applicability_decision'
      OR (NEW.artifact_type='max.mission_audit_event'
        AND NEW.canonical_json::jsonb->'payload'->>'kind' IN
          ('seo_review_applicability_authorized','seo_review_applicability_invalidated')))
      AND NOT pg_has_role(session_user,'atlas_review_decision_writer','MEMBER') THEN
    RAISE EXCEPTION 'atlas trusted review decision writer required' USING ERRCODE='42501';
  END IF;
  IF NEW.artifact_type='max.mission_audit_event'
      AND NEW.canonical_json::jsonb->'payload'->>'kind'='seo_review_applicability_invalidated' THEN
    ref:=NEW.canonical_json::jsonb->'payload'->'decisionRef';
    IF ref IS NULL OR NOT EXISTS (SELECT 1 FROM atlas_artifact_versions d
      WHERE d.physical_id=ref->>'physicalId' AND d.tenant_id=NEW.tenant_id
        AND d.mission_id=NEW.mission_id AND d.artifact_type='max.seo_review_applicability_decision'
        AND d.content_digest=ref->>'digest') THEN
      RAISE EXCEPTION 'atlas review invalidation reference invalid' USING ERRCODE='23514';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(
      NEW.tenant_id || E'\x1f' || NEW.mission_id || E'\x1f' || (ref->>'logicalId'),917));
  END IF;
  IF NEW.content_digest <> 'sha256:' || encode(digest(convert_to(
    (CASE WHEN NEW.artifact_type IN ('atlas.publication_package', 'atlas.outreach_package')
      THEN 'PF-ATLAS-PACKAGE/v1' ELSE 'PF-ATLAS-ARTIFACT/v1' END)
    || E'\n' || NEW.preimage_json, 'UTF8'), 'sha256'), 'hex') THEN
    RAISE EXCEPTION 'atlas content digest mismatch' USING ERRCODE = '23514';
  END IF;
  IF NEW.artifact_type IN ('atlas.publication_package', 'atlas.outreach_package') THEN
    package_preimage := NEW.preimage_json::jsonb;
    IF NEW.preimage_json::jsonb->>'schema' IS DISTINCT FROM 'atlas.package.v1'
      OR NEW.preimage_json::jsonb->>'tenantId' IS DISTINCT FROM NEW.tenant_id
      OR NEW.preimage_json::jsonb->>'missionId' IS DISTINCT FROM NEW.mission_id
      OR NEW.preimage_json::jsonb->>'kind' IS DISTINCT FROM
        (CASE WHEN NEW.artifact_type='atlas.publication_package' THEN 'publication' ELSE 'outreach' END)
      OR NEW.preimage_json::jsonb->>'presentedAt' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'presentedAt' THEN
      RAISE EXCEPTION 'atlas package preimage binding mismatch' USING ERRCODE = '23514';
    END IF;
  ELSE
    IF NEW.preimage_json::jsonb->>'schema' IS DISTINCT FROM 'atlas.artifact.v1'
      OR NEW.preimage_json::jsonb->>'tenantId' IS DISTINCT FROM NEW.tenant_id
      OR NEW.preimage_json::jsonb->>'missionId' IS DISTINCT FROM NEW.mission_id
      OR NEW.preimage_json::jsonb->>'logicalId' IS DISTINCT FROM NEW.logical_id
      OR NEW.preimage_json::jsonb->>'artifactType' IS DISTINCT FROM NEW.artifact_type
      OR (NEW.preimage_json::jsonb->>'version')::integer IS DISTINCT FROM NEW.version
      OR NEW.preimage_json::jsonb->'inputRefs' IS DISTINCT FROM NEW.dependency_refs
      OR NEW.preimage_json::jsonb->'evidenceRefs' IS DISTINCT FROM NEW.evidence_refs
      OR NEW.preimage_json::jsonb->'payload' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'
      OR NEW.preimage_json::jsonb->>'responsibleSpecialist' IS DISTINCT FROM NEW.responsible_actor
      OR NEW.preimage_json::jsonb->>'createdAt' IS DISTINCT FROM
        to_char(NEW.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
      OR (NEW.version=1 AND NEW.preimage_json::jsonb->'parent' IS DISTINCT FROM 'null'::jsonb)
      OR (NEW.version>1 AND NEW.preimage_json::jsonb->'parent'->>'physicalId' IS DISTINCT FROM NEW.parent_physical_id) THEN
      RAISE EXCEPTION 'atlas artifact preimage binding mismatch' USING ERRCODE = '23514';
    END IF;
  END IF;
  -- JSONB equality is only structural consistency. The application writer
  -- separately verifies RFC 8785 canonical bytes and complete typed content.
  IF NEW.canonical_json::jsonb->>'tenantId' IS DISTINCT FROM NEW.tenant_id
    OR NEW.canonical_json::jsonb->>'missionId' IS DISTINCT FROM NEW.mission_id
    OR NEW.canonical_json::jsonb->>'logicalId' IS DISTINCT FROM NEW.logical_id
    OR NEW.canonical_json::jsonb->>'physicalId' IS DISTINCT FROM NEW.physical_id
    OR (NEW.canonical_json::jsonb->>'version')::integer IS DISTINCT FROM NEW.version
    OR NEW.canonical_json::jsonb->>'artifactType' IS DISTINCT FROM NEW.artifact_type
    OR NEW.canonical_json::jsonb->>'responsibleActor' IS DISTINCT FROM NEW.responsible_actor
    OR NEW.canonical_json::jsonb->>'parentPhysicalId' IS DISTINCT FROM NEW.parent_physical_id
    OR NEW.canonical_json::jsonb->'dependencies' IS DISTINCT FROM NEW.dependency_refs
    OR NEW.canonical_json::jsonb->'evidence' IS DISTINCT FROM NEW.evidence_refs THEN
    RAISE EXCEPTION 'atlas content/column binding mismatch' USING ERRCODE = '23514';
  END IF;

  SELECT physical_id, version INTO preceding FROM atlas_artifact_versions
    WHERE tenant_id = NEW.tenant_id AND mission_id = NEW.mission_id
      AND logical_id = NEW.logical_id ORDER BY version DESC LIMIT 1;
  IF NEW.version = 1 THEN
    IF FOUND THEN RAISE EXCEPTION 'atlas version already exists' USING ERRCODE = '23505'; END IF;
  ELSIF NOT FOUND OR preceding.version <> NEW.version - 1
     OR preceding.physical_id <> NEW.parent_physical_id THEN
    RAISE EXCEPTION 'atlas version or parent invalid' USING ERRCODE = '23514';
  END IF;

  FOR ref IN SELECT value FROM jsonb_array_elements(NEW.dependency_refs) LOOP
    IF ref->>'tenantId' IS DISTINCT FROM NEW.tenant_id
      OR ref->>'missionId' IS DISTINCT FROM NEW.mission_id THEN
      RAISE EXCEPTION 'atlas dependency scope invalid' USING ERRCODE = '23514';
    END IF;
    SELECT physical_id, logical_id, version, artifact_type, content_digest INTO linked
      FROM atlas_artifact_versions WHERE physical_id = ref->>'physicalId';
    IF NOT FOUND OR linked.logical_id IS DISTINCT FROM ref->>'logicalId'
      OR linked.version IS DISTINCT FROM (ref->>'version')::integer
      OR linked.artifact_type IS DISTINCT FROM ref->>'artifactType'
      OR linked.content_digest IS DISTINCT FROM ref->>'digest' THEN
      RAISE EXCEPTION 'atlas dependency reference invalid' USING ERRCODE = '23514';
    END IF;
  END LOOP;
  FOR ref IN SELECT value FROM jsonb_array_elements(NEW.evidence_refs) LOOP
    IF ref->>'tenantId' IS DISTINCT FROM NEW.tenant_id
      OR ref->>'missionId' IS DISTINCT FROM NEW.mission_id
      OR NOT (ref ?& ARRAY['evidenceId','claimId','sourceType','sourceUrlOrAuthorizedRef',
                           'observedAt','recordedAt','classification','checkProvenance','limitations'])
      OR ref->>'classification' NOT IN ('observed','inferred','unknown')
      OR ref->>'checkProvenance' NOT IN ('source_reported','independently_checked','check_unavailable','not_checked')
      OR jsonb_typeof(ref->'limitations') <> 'array' THEN
      RAISE EXCEPTION 'atlas evidence scope invalid' USING ERRCODE = '23514';
    END IF;
  END LOOP;

  IF NEW.artifact_type='max.seo_review_applicability_decision' THEN
    IF NEW.responsible_actor IS DISTINCT FROM 'max'
      OR NEW.canonical_json::jsonb->'payload'->>'runtimeOwner' IS DISTINCT FROM 'amo'
      OR NEW.canonical_json::jsonb->'payload'->>'authorizedBy' IS DISTINCT FROM 'max'
      OR NEW.canonical_json::jsonb->'payload'->>'classification' IS DISTINCT FROM 'cosmetic'
      OR NEW.canonical_json::jsonb->'payload'->>'comparisonProfile' IS DISTINCT FROM 'PF-ATLAS-COSMETIC-DIFF-v1'
      OR NEW.canonical_json::jsonb->'payload'->'protectedFieldsUnchanged' IS DISTINCT FROM 'true'::jsonb
      OR NEW.canonical_json::jsonb->'payload'->'seoClaimsAndFindingsUnchanged' IS DISTINCT FROM 'true'::jsonb
      OR jsonb_array_length(NEW.evidence_refs)=0
      OR NEW.canonical_json::jsonb->'payload'->'evidenceRefs' IS DISTINCT FROM NEW.evidence_refs THEN
      RAISE EXCEPTION 'atlas review decision invalid' USING ERRCODE='23514';
    END IF;
    SELECT canonical_json::jsonb->'payload' INTO review_payload FROM atlas_artifact_versions
      WHERE physical_id=NEW.canonical_json::jsonb->'payload'->'reviewRef'->>'physicalId';
    SELECT canonical_json::jsonb->'payload' INTO applicability_audit FROM atlas_artifact_versions
      WHERE physical_id=NEW.canonical_json::jsonb->'payload'->'auditEventRef'->>'physicalId';
    IF review_payload->'draftRef' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->'originalDraftRef'
      OR review_payload->>'assessment' IS DISTINCT FROM 'clear'
      OR review_payload->'findings' IS DISTINCT FROM '[]'::jsonb
      OR applicability_audit->>'kind' IS DISTINCT FROM 'seo_review_applicability_authorized'
      OR applicability_audit->>'actor' IS DISTINCT FROM 'max'
      OR applicability_audit->>'decisionId' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'decisionId'
      OR applicability_audit->>'authorizationRef' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'authorizationRef'
      OR applicability_audit->'evidenceRefs' IS DISTINCT FROM NEW.evidence_refs
      OR NOT EXISTS (SELECT 1 FROM jsonb_array_elements(NEW.dependency_refs) b(value)
        WHERE b.value=NEW.canonical_json::jsonb->'payload'->'auditEventRef') THEN
      RAISE EXCEPTION 'atlas review decision relations invalid' USING ERRCODE='23514';
    END IF;
  END IF;

  IF NEW.artifact_type IN ('atlas.publication_package', 'atlas.outreach_package') THEN
    IF NEW.canonical_json::jsonb->'payload'->>'packageType' IS DISTINCT FROM NEW.artifact_type
      OR NEW.canonical_json::jsonb->'payload'->>'objective' IS DISTINCT FROM owning_mission.objective
      OR NEW.canonical_json::jsonb->'payload'->'bindings' IS DISTINCT FROM NEW.dependency_refs THEN
      RAISE EXCEPTION 'atlas package preimage invalid' USING ERRCODE = '23514';
    END IF;
    IF NEW.artifact_type = 'atlas.publication_package' THEN
      required_roles := ARRAY['objective','article','atlas_review','paige_dispositions'];
      allowed_fields := ARRAY['packageType','objective','bindings','siteId','publicationPath','canonicalUrl','title','metadata','internalLinkPlan','blockingFindingIds','validationEvidenceRefs','presentedAt'];
      IF NOT (NEW.canonical_json::jsonb->'payload' ?& ARRAY['siteId','publicationPath','canonicalUrl','title','metadata','internalLinkPlan','blockingFindingIds','validationEvidenceRefs','presentedAt']) THEN
        RAISE EXCEPTION 'atlas publication package fields missing' USING ERRCODE = '23514';
      END IF;
      IF jsonb_typeof(NEW.canonical_json::jsonb->'payload'->'metadata') <> 'object'
        OR jsonb_typeof(NEW.canonical_json::jsonb->'payload'->'internalLinkPlan') <> 'array' THEN
        RAISE EXCEPTION 'atlas publication package shape invalid' USING ERRCODE = '23514';
      END IF;
    ELSE
      required_roles := ARRAY['objective','qualification','scout_contact','recipient','sender','authorization','paige_pitch','emmett_item','emmett_assessment'];
      allowed_fields := ARRAY['packageType','objective','bindings','publicationUrl','recipient','sender','targetUrl','contactRestrictions','contactAuthorization','assessmentObservedAt','unresolvedBlockers','presentedAt'];
      IF NOT (NEW.canonical_json::jsonb->'payload' ?& ARRAY['publicationUrl','recipient','sender','targetUrl','contactRestrictions','contactAuthorization','assessmentObservedAt','unresolvedBlockers','presentedAt']) THEN
        RAISE EXCEPTION 'atlas outreach package fields missing' USING ERRCODE = '23514';
      END IF;
      IF jsonb_typeof(NEW.canonical_json::jsonb->'payload'->'contactRestrictions') <> 'array'
        OR NEW.canonical_json::jsonb->'payload'->>'contactAuthorization' <> 'authorized_for_preparation' THEN
        RAISE EXCEPTION 'atlas outreach package shape or authority invalid' USING ERRCODE = '23514';
      END IF;
    END IF;
    IF EXISTS (SELECT 1 FROM jsonb_object_keys(NEW.canonical_json::jsonb->'payload') key
               WHERE NOT key = ANY(allowed_fields)) THEN
      RAISE EXCEPTION 'atlas package unexpected field' USING ERRCODE = '23514';
    END IF;
    FOREACH role_name IN ARRAY required_roles LOOP
      SELECT value INTO binding FROM jsonb_array_elements(NEW.dependency_refs) value
        WHERE value->>'role' = role_name;
      IF NOT FOUND OR (SELECT count(*) FROM jsonb_array_elements(NEW.dependency_refs) value
                        WHERE value->>'role' = role_name) <> 1 THEN
        RAISE EXCEPTION 'atlas mandatory package dependency missing or duplicated' USING ERRCODE = '23514';
      END IF;
    END LOOP;
    FOR ref IN SELECT value FROM jsonb_array_elements(NEW.dependency_refs) LOOP
      IF NOT (ref->>'role' = ANY(required_roles)
          OR (NEW.artifact_type='atlas.publication_package' AND ref->>'role'='review_applicability')
          OR (NEW.artifact_type = 'atlas.outreach_package' AND ref->>'role' = 'contribution')) THEN
        RAISE EXCEPTION 'atlas unauthorized package dependency' USING ERRCODE = '23514';
      END IF;
      expected_type := CASE ref->>'role'
        WHEN 'objective' THEN 'max.objective'
        WHEN 'article' THEN 'paige.article_draft'
        WHEN 'atlas_review' THEN 'atlas.seo_review'
        WHEN 'paige_dispositions' THEN 'paige.finding_dispositions'
        WHEN 'review_applicability' THEN 'max.seo_review_applicability_decision'
        WHEN 'qualification' THEN 'atlas.publication_qualification'
        WHEN 'scout_contact' THEN 'scout.verified_contact'
        WHEN 'paige_pitch' THEN 'paige.outreach_pitch'
        WHEN 'emmett_item' THEN 'emmett.prepared_item'
        WHEN 'emmett_assessment' THEN 'emmett.safety_assessment'
        WHEN 'contribution' THEN 'paige.editorial_contribution' END;
      IF ref->>'role' = 'recipient' THEN expected_type := 'max.recipient_identity'; END IF;
      IF ref->>'role' = 'sender' THEN expected_type := 'max.sender_identity'; END IF;
      IF ref->>'role' = 'authorization' THEN expected_type := 'max.contact_authorization'; END IF;
      IF ref->>'artifactType' IS DISTINCT FROM expected_type THEN
        RAISE EXCEPTION 'atlas package dependency type invalid' USING ERRCODE = '23514';
      END IF;
    END LOOP;
    IF (SELECT count(*) FROM jsonb_array_elements(NEW.dependency_refs) value
        WHERE value->>'role' = 'contribution') > 1 THEN
      RAISE EXCEPTION 'atlas package contribution duplicated' USING ERRCODE = '23514';
    END IF;
    IF (SELECT count(*) FROM jsonb_array_elements(NEW.dependency_refs) value
        WHERE value->>'role' = 'review_applicability') > 1 THEN
      RAISE EXCEPTION 'atlas review applicability duplicated' USING ERRCODE = '23514';
    END IF;
    SELECT a.canonical_json::jsonb->'payload'->>'objective' INTO role_name
      FROM atlas_artifact_versions a
      JOIN LATERAL jsonb_array_elements(NEW.dependency_refs) AS b(value) ON b.value->>'role' = 'objective'
      WHERE a.physical_id = b.value->>'physicalId';
    IF role_name IS DISTINCT FROM owning_mission.objective THEN
      RAISE EXCEPTION 'atlas objective artifact mismatch' USING ERRCODE = '23514';
    END IF;
    SELECT value INTO objective_ref FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='objective';
    IF package_preimage->'objectiveRef' IS DISTINCT FROM objective_ref - 'role' THEN
      RAISE EXCEPTION 'atlas package objective preimage mismatch' USING ERRCODE = '23514';
    END IF;
    IF NEW.artifact_type = 'atlas.publication_package' THEN
      SELECT value INTO article_ref FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='article';
      SELECT value INTO review_ref FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='atlas_review';
      SELECT value INTO applicability_ref FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='review_applicability';
      SELECT canonical_json::jsonb->'payload' INTO article FROM atlas_artifact_versions WHERE physical_id=article_ref->>'physicalId';
      SELECT canonical_json::jsonb->'payload' INTO review_payload FROM atlas_artifact_versions WHERE physical_id=review_ref->>'physicalId';
      SELECT a.canonical_json::jsonb->'payload' INTO disposition_payload FROM atlas_artifact_versions a
        JOIN LATERAL jsonb_array_elements(NEW.dependency_refs) AS b(value) ON b.value->>'role'='paige_dispositions'
        WHERE a.physical_id=b.value->>'physicalId';
      IF (applicability_ref IS NULL AND review_payload->'draftRef' IS DISTINCT FROM article_ref - 'role')
        OR (applicability_ref IS NOT NULL AND NOT EXISTS (
          SELECT 1 FROM atlas_artifact_versions d WHERE d.physical_id=applicability_ref->>'physicalId'
            AND d.artifact_type='max.seo_review_applicability_decision'
            AND d.content_digest=applicability_ref->>'digest'
            AND d.canonical_json::jsonb->'payload'->'originalDraftRef'=review_payload->'draftRef'
            AND d.canonical_json::jsonb->'payload'->'revisedDraftRef'=article_ref - 'role'
            AND d.canonical_json::jsonb->'payload'->'reviewRef'=review_ref - 'role'))
        OR disposition_payload->'reviewRef' IS DISTINCT FROM review_ref - 'role'
        OR article->>'title' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'title'
        OR article->'metadata' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->'metadata'
        OR article->>'siteId' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'siteId'
        OR article->>'publicationPath' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'publicationPath'
        OR article->>'canonicalUrl' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'canonicalUrl' THEN
        RAISE EXCEPTION 'atlas publication package relation invalid' USING ERRCODE = '23514';
      END IF;
      IF package_preimage->'articleRef' IS DISTINCT FROM article_ref - 'role'
        OR package_preimage->'reviewRef' IS DISTINCT FROM review_ref - 'role'
        OR package_preimage->'reviewApplicabilityRef' IS DISTINCT FROM
          (CASE WHEN applicability_ref IS NULL THEN NULL ELSE applicability_ref - 'role' END)
        OR package_preimage->>'title' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'title'
        OR package_preimage->'metadata' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->'metadata'
        OR package_preimage->>'siteId' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'siteId'
        OR package_preimage->>'path' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'publicationPath'
        OR package_preimage->'internalLinks' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->'internalLinkPlan'
        OR package_preimage->'blockingFindingIds' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->'blockingFindingIds'
        OR package_preimage->'validationEvidenceRefs' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->'validationEvidenceRefs'
        OR package_preimage->'dispositionRefs' IS DISTINCT FROM jsonb_build_array(
          (SELECT value - 'role' FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='paige_dispositions')) THEN
        RAISE EXCEPTION 'atlas publication preimage binding mismatch' USING ERRCODE = '23514';
      END IF;
    ELSE
      SELECT value INTO contact_ref FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='scout_contact';
      SELECT value INTO pitch_ref FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='paige_pitch';
      SELECT value INTO item_ref FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='emmett_item';
      SELECT value INTO contribution_ref FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='contribution';
      SELECT value INTO recipient_ref FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='recipient';
      SELECT value INTO sender_ref FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='sender';
      SELECT value INTO authorization_ref FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='authorization';
      SELECT a.canonical_json::jsonb->'payload' INTO qualification_payload FROM atlas_artifact_versions a
        JOIN LATERAL jsonb_array_elements(NEW.dependency_refs) AS b(value) ON b.value->>'role'='qualification'
        WHERE a.physical_id=b.value->>'physicalId';
      SELECT canonical_json::jsonb->'payload' INTO contact_payload FROM atlas_artifact_versions WHERE physical_id=contact_ref->>'physicalId';
      SELECT canonical_json::jsonb->'payload' INTO pitch_payload FROM atlas_artifact_versions WHERE physical_id=pitch_ref->>'physicalId';
      SELECT canonical_json::jsonb->'payload' INTO item_payload FROM atlas_artifact_versions WHERE physical_id=item_ref->>'physicalId';
      SELECT a.canonical_json::jsonb->'payload' INTO assessment_payload FROM atlas_artifact_versions a
        JOIN LATERAL jsonb_array_elements(NEW.dependency_refs) AS b(value) ON b.value->>'role'='emmett_assessment'
        WHERE a.physical_id=b.value->>'physicalId';
      IF qualification_payload->>'publicationUrl' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'publicationUrl'
        OR qualification_payload->>'targetUrl' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'targetUrl'
        OR contact_payload->>'recipient' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'recipient'
        OR pitch_payload->'contactRef' IS DISTINCT FROM contact_ref - 'role'
        OR pitch_payload->>'recipient' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'recipient'
        OR pitch_payload->>'targetUrl' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'targetUrl'
        OR item_payload->'pitchRef' IS DISTINCT FROM pitch_ref - 'role'
        OR item_payload->'contactRef' IS DISTINCT FROM contact_ref - 'role'
        OR item_payload->>'recipient' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'recipient'
        OR item_payload->>'sender' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'sender'
        OR item_payload->>'targetUrl' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'targetUrl'
        OR assessment_payload->'itemRef' IS DISTINCT FROM item_ref - 'role'
        OR assessment_payload->>'status' IS DISTINCT FROM 'clear'
        OR COALESCE(assessment_payload->>'governorObservation' NOT IN ('proceed','slow'), TRUE)
        OR assessment_payload->>'observedAt' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'assessmentObservedAt'
        OR (contribution_ref IS NULL AND item_payload ? 'contributionRef')
        OR (contribution_ref IS NOT NULL AND item_payload->'contributionRef' IS DISTINCT FROM contribution_ref - 'role') THEN
        RAISE EXCEPTION 'atlas outreach package relation invalid' USING ERRCODE = '23514';
      END IF;
      IF package_preimage->'qualificationRef' IS DISTINCT FROM
          (SELECT value - 'role' FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='qualification')
        OR package_preimage->'contactRef' IS DISTINCT FROM contact_ref - 'role'
        OR package_preimage->'recipientRef' IS DISTINCT FROM recipient_ref - 'role'
        OR package_preimage->'senderRef' IS DISTINCT FROM sender_ref - 'role'
        OR package_preimage->'authorizationRef' IS DISTINCT FROM authorization_ref - 'role'
        OR package_preimage->'pitchRef' IS DISTINCT FROM pitch_ref - 'role'
        OR package_preimage->'preparedItemRef' IS DISTINCT FROM item_ref - 'role'
        OR package_preimage->'safetyAssessmentRef' IS DISTINCT FROM
          (SELECT value - 'role' FROM jsonb_array_elements(NEW.dependency_refs) AS b(value) WHERE value->>'role'='emmett_assessment')
        OR package_preimage->>'targetUrl' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->>'targetUrl'
        OR package_preimage->'contactRestrictions' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->'contactRestrictions'
        OR package_preimage->'unresolvedBlockers' IS DISTINCT FROM NEW.canonical_json::jsonb->'payload'->'unresolvedBlockers'
        OR (contribution_ref IS NULL AND package_preimage ? 'contributionRef')
        OR (contribution_ref IS NOT NULL AND package_preimage->'contributionRef' IS DISTINCT FROM contribution_ref - 'role') THEN
        RAISE EXCEPTION 'atlas outreach preimage binding mismatch' USING ERRCODE = '23514';
      END IF;
    END IF;
  END IF;
  RETURN NEW;
END $$;

CREATE FUNCTION atlas_artifact_mutation_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'atlas artifact history is append only' USING ERRCODE = '55000';
END $$;
CREATE TRIGGER atlas_artifact_insert_guard BEFORE INSERT ON atlas_artifact_versions
  FOR EACH ROW EXECUTE FUNCTION atlas_artifact_insert_guard();
CREATE TRIGGER atlas_artifact_update_guard BEFORE UPDATE ON atlas_artifact_versions
  FOR EACH ROW EXECUTE FUNCTION atlas_artifact_mutation_guard();
CREATE TRIGGER atlas_artifact_delete_guard BEFORE DELETE ON atlas_artifact_versions
  FOR EACH ROW EXECUTE FUNCTION atlas_artifact_mutation_guard();
CREATE TRIGGER atlas_artifact_truncate_guard BEFORE TRUNCATE ON atlas_artifact_versions
  FOR EACH STATEMENT EXECUTE FUNCTION atlas_artifact_mutation_guard();
COMMIT;
