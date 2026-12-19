-- Disposable PostgreSQL acceptance role. Only demonstrated operational paths
-- belong here; the manifest is not a production grant transition.
CREATE ROLE lw_005g_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
REVOKE USAGE, CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO lw_migration_owner, lw_gateway_runtime,
  lw_gateway_key_admin, lw_challenge_runtime;
GRANT CONNECT ON DATABASE postgres TO lw_005g_runtime,
  lw_gateway_runtime, lw_gateway_key_admin, lw_challenge_runtime;
GRANT USAGE ON SCHEMA public TO lw_005g_runtime;

GRANT SELECT ON clients, users, "session", companies, prospects,
  aim_models, cie_business_blueprints, cie_interview_sessions,
  emmett_schema_migrations, emmett_warmup_config,
  api_spend_policies, api_usage_events, places_api_requests,
  tenant_workspaces, missions, acquisition_missions,
  acquisition_mission_execution_audit, acquisition_knowledge_objects,
  scout_queue, operator_objectives, paige_social_content_artifacts,
  paige_media_assets, post_analytics, content_performance_summary,
  tenant_outreach_scheduled_sends, agent_run_health,
  agent_alert_dispatches
  TO lw_005g_runtime;
-- 005L Hunter stub acceptance: only the named reservation/settlement columns
-- and agent_log RETURNING columns are granted. No provider access is granted.
GRANT INSERT ON users, "session", prospects, missions,
  acquisition_missions, acquisition_mission_execution_audit,
  mission_audit_events, api_spend_policies, api_spend_policy_changes,
  operator_objectives, paige_social_content_artifacts, paige_media_assets,
  agent_log, agent_run_health, agent_alert_dispatches,
  content_performance_summary, scout_queue
  TO lw_005g_runtime;
GRANT UPDATE ON clients, users, "session", prospects,
  acquisition_knowledge_objects, api_spend_policies,
  cie_interview_sessions, operator_objectives, scout_queue,
  companies, paige_media_assets, post_analytics,
  content_performance_summary
  TO lw_005g_runtime;
GRANT INSERT (id, provider, agent_name, tenant_id, mission_id, operation,
  requested_model, model, status, reserved_usd, pricing_basis, usage)
  ON api_usage_events TO lw_005g_runtime;
GRANT UPDATE (status, estimated_usd, usage, http_status, model, finished_at)
  ON api_usage_events TO lw_005g_runtime;
-- 005V synthetic Places text-search terminal path: recordPlacesRequest inserts
-- one attribution row after spend settlement. The restricted test demonstrates
-- denial without the table INSERT and requires only this BIGSERIAL sequence.
GRANT INSERT (caller, feature, mission_id, mission_stage, tenant_id,
  execution_id, operator_id, trigger_mode, endpoint, is_autocomplete,
  is_nearby_search, is_find_place, cost_class, http_status, google_status,
  latency_ms, hypothesis_id, hypothesis_label, evidence_requirement,
  investigation_task, provider_id, cache_hit, cache_miss, cache_age,
  cache_key, cache_strategy, original_query, normalized_query,
  businesses_returned, businesses_accepted, candidates_created,
  qualified_candidates) ON places_api_requests TO lw_005g_runtime;
GRANT USAGE ON SEQUENCE places_api_requests_id_seq TO lw_005g_runtime;
GRANT SELECT (id, ran_at) ON agent_log TO lw_005g_runtime;
-- 005M: Max's existing enrichment signal write, after the canonical Max
-- migration has been applied by the owner. No decision or execution grant.
GRANT INSERT (id, client_id, prospect_id, company_id, event_type,
  event_timestamp, source, source_record_id, metadata)
  ON prospect_signal_events TO lw_005g_runtime;
GRANT SELECT (id, created_at) ON prospect_signal_events TO lw_005g_runtime;
-- 005O Prospeo quota ledger: check, insert, and conflict increment only.
GRANT SELECT (api, day, count) ON api_usage TO lw_005g_runtime;
GRANT INSERT (api, day, count) ON api_usage TO lw_005g_runtime;
GRANT UPDATE (count) ON api_usage TO lw_005g_runtime;
GRANT DELETE ON "session" TO lw_005g_runtime;
GRANT USAGE ON SEQUENCE users_id_seq, api_spend_policy_changes_id_seq,
  agent_run_health_id_seq, agent_alert_dispatches_id_seq,
  scout_queue_id_seq
  TO lw_005g_runtime;

-- No Living Workspace draft, gateway, challenge, signing-key, migration-owner,
-- schema CREATE, role administration, or protected-function grant is given.
