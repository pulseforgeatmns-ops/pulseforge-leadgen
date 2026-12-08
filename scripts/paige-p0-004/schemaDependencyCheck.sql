-- PAIGE-P0-004: READ ONLY pre-migration dependency check. Run with:
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f scripts/paige-p0-004/schemaDependencyCheck.sql
-- (or paste into the Render psql prompt). SELECT only; it changes nothing and prints no copy.
BEGIN READ ONLY;
\echo '== 1. Paige tables present, with row counts =='
SELECT t.table_name, (xpath('/row/c/text()', query_to_xml(format('SELECT count(*) AS c FROM %I', t.table_name), false, true, '')))[1]::text::bigint AS row_count
  FROM information_schema.tables t
 WHERE t.table_schema = current_schema()
   AND t.table_name IN ('paige_social_content_artifacts','paige_media_assets','paige_content_backlog','paige_social_platform_history','pending_comments','specialist_delegations')
 ORDER BY 1;
\echo '== 2. Columns the migrations would add (rows listed = already present; absent rows = would be added) =='
SELECT table_name, column_name, udt_name, is_nullable FROM information_schema.columns
 WHERE table_schema = current_schema() AND table_name = 'paige_social_content_artifacts'
   AND column_name IN ('approval_binding','publication','source_type','business_id','media_refs','publish_state','rejection_reason','publish_error','published_url','approved_at','rejected_at','published_at')
 ORDER BY 2;
\echo '== 3. Indexes and constraints the migrations create (present now?) =='
SELECT i AS object, EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = current_schema() AND indexname = i) AS present
  FROM unnest(ARRAY['paige_social_content_artifacts_tenant_client_idx','paige_media_assets_client_discovered_idx','paige_content_backlog_client_state_idx']) i;
SELECT conname, pg_get_constraintdef(oid) AS definition FROM pg_constraint WHERE conrelid = to_regclass('paige_social_content_artifacts') ORDER BY 1;
\echo '== 4. Foreign keys into or out of the Paige tables (migrations add none; any row here is a dependency to review) =='
SELECT conrelid::regclass AS from_table, confrelid::regclass AS to_table, conname FROM pg_constraint
 WHERE contype = 'f' AND (conrelid::regclass::text LIKE 'paige_%' OR confrelid::regclass::text LIKE 'paige_%');
\echo '== 5. Views, triggers and functions that reference the Paige tables =='
SELECT 'view' AS kind, v.viewname AS name FROM pg_views v WHERE v.schemaname = current_schema() AND v.definition ILIKE '%paige_%'
UNION ALL SELECT 'trigger', tgname FROM pg_trigger WHERE NOT tgisinternal AND tgrelid::regclass::text LIKE 'paige_%'
UNION ALL SELECT 'function', p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = current_schema() AND p.prosrc ILIKE '%paige_social_content_artifacts%';
\echo '== 6. Locks the migrations would contend with: open transactions touching the Paige tables =='
SELECT l.pid, l.mode, l.relation::regclass AS rel, a.state, now() - a.xact_start AS xact_age
  FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
 WHERE l.relation::regclass::text LIKE 'paige_%' AND a.pid <> pg_backend_pid();
\echo '== 7. Extension required by 2026-10-07 =='
SELECT name, installed_version FROM pg_available_extensions WHERE name = 'pgcrypto';
\echo '== 8. Rows the legacy backfill in 2026-09-18 would rewrite (why that file is NOT applied to production) =='
SELECT count(*) AS legacy_published_rows FROM paige_social_content_artifacts WHERE approval_state = 'PUBLISHED';
ROLLBACK;
