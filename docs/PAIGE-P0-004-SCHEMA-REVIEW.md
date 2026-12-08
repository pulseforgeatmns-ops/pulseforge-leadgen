# PAIGE-P0-004: schema ownership review package

Nothing here has been executed against production. Versioned migrations remain the proposed canonical owner.

## 1. Review of the legacy runtime default

Today `ensureOrganicSocialSchema` and `ensureSocialContentArtifactsTable` run DDL (`CREATE TABLE IF NOT EXISTS`, `ALTER ... ADD COLUMN IF NOT EXISTS`, `CREATE INDEX IF NOT EXISTS`) on request paths (every social generation, inspection and route call, including inside a generation transaction), and the artifact one also repeats a data `UPDATE ... WHERE approval_state='PUBLISHED'` every time. Risks: a web request can take schema locks; deploy-time and migration-time definitions can differ silently; a repeated data rewrite runs under load; the application needs DDL privileges forever.

The default stays `legacy` until the migrations are applied, because flipping it earlier would make every Paige path throw `paige_schema_not_migrated` on a database the migrations have not touched. What changed in this PR: the guard test, verify mode, a one-time process warning while in legacy mode, the missing runtime index, and the missing creating migration.

## 2. Safe cutover sequence (each step reversible until step 6)

| Step | Action | Authorization | Reversal |
|---|---|---|---|
| 0 | Merge this PR (default still `legacy`, behavior unchanged except one extra idempotent index) | PR review | revert |
| 1 | Run `scripts/paige-p0-004/schemaDependencyCheck.sql` (read-only) and `schemaVerify.cjs`; save the output | none (read-only) | n/a |
| 2 | Apply the two migrations in section 4, each `psql -1 -v ON_ERROR_STOP=1` | **separate approval** | none needed: additive; see section 6 |
| 3 | `schemaVerify.cjs` must exit 0 (`conforms:true`) | none | n/a |
| 4 | Staging first, then production: set `PAIGE_SCHEMA_MODE=verify`, redeploy | **separate approval** | unset the variable |
| 5 | Observe at least one full Paige generation, one approval and one inspection with no `paige_schema_not_migrated` | none | unset the variable |
| 6 | Follow-up PR: default becomes `verify`; `legacy` must be requested explicitly | PR review | revert |
| 7 | Later PR: delete the legacy DDL functions; the drift guard is replaced by migration-vs-live verification in CI | PR review | revert |

Gate between 4 and 6: no `legacy` warning in logs and no schema errors for a full week.

## 3. Schema diff

**Runtime DDL vs migrations, before this PR** (found by `test/paigeSchemaOwnership.test.js`):

| Object | Runtime | Migrations | Resolution |
|---|---|---|---|
| table `paige_social_content_artifacts` (base columns, CHECK, PK) | created | **no creating migration** (2026-09-18 and 2026-09-24 only ALTER it) | new `2026-12-09` migration |
| index `paige_media_assets_client_discovered_idx` | **missing** | present in 2026-10-07 | added to runtime DDL (idempotent) |
| `id ... DEFAULT gen_random_uuid()` on organic tables | absent | present | accepted: defaults are not contract-compared; migration is the superset, the app supplies ids |

**After this PR:** runtime vs migrations, empty diff for all four organic and artifact tables (types, nullability, indexes, named CHECK). **Live production vs migrations: unknown until `schemaVerify.cjs` runs.** Verified on PostgreSQL 16: a migrations-only database conforms; a runtime-built database accepts all migrations as no-ops.

### Contract (derived from the migrations, never hand-written)

**paige_social_content_artifacts**

| column | type | not null |
|---|---|---|
| source_type | text | yes |
| business_id | text | no |
| media_refs | jsonb | no |
| publish_state | text | yes |
| rejection_reason | text | no |
| publish_error | text | no |
| published_url | text | no |
| approved_at | timestamptz | no |
| rejected_at | timestamptz | no |
| published_at | timestamptz | no |
| approval_binding | jsonb | no |
| publication | jsonb | yes |
| id | uuid | yes |
| tenant_id | text | yes |
| client_id | integer | yes |
| platform | text | yes |
| content_objective | text | no |
| mission_id | text | no |
| company_name | text | no |
| content_type | text | no |
| label | text | yes |
| body | text | yes |
| meta | jsonb | yes |
| provenance | jsonb | yes |
| approval_state | text | yes |
| pending_comment_id | uuid | no |
| created_at | timestamptz | yes |
| updated_at | timestamptz | yes |

**paige_media_assets**

| column | type | not null |
|---|---|---|
| id | uuid | yes |
| client_id | integer | yes |
| drive_file_id | text | yes |
| drive_folder_id | text | no |
| filename | text | yes |
| mime_type | text | no |
| media_kind | text | yes |
| byte_size | bigint | no |
| created_time | timestamptz | no |
| modified_time | timestamptz | no |
| thumbnail_link | text | no |
| web_view_link | text | no |
| job_group_key | text | no |
| visual_hints | jsonb | yes |
| usage_count | integer | yes |
| last_used_at | timestamptz | no |
| discovered_at | timestamptz | yes |
| metadata | jsonb | yes |

**paige_content_backlog**

| column | type | not null |
|---|---|---|
| id | uuid | yes |
| client_id | integer | yes |
| story_concept | text | yes |
| content_category | text | yes |
| target_platform | text | yes |
| proposed_format | text | yes |
| asset_ids | uuid[] | yes |
| body_draft | text | no |
| platform_variants | jsonb | yes |
| proposed_publish_at | timestamptz | no |
| scheduling_rationale | text | no |
| planning_rationale | text | no |
| approval_state | text | yes |
| artifact_id | uuid | no |
| exploration | boolean | yes |
| meta | jsonb | yes |
| created_at | timestamptz | yes |
| updated_at | timestamptz | yes |

**paige_social_platform_history**

| column | type | not null |
|---|---|---|
| client_id | integer | yes |
| platform | text | yes |
| content_category | text | yes |
| format | text | yes |
| dow | smallint | yes |
| hour_local | smallint | yes |
| sample_count | integer | yes |
| impressions_sum | bigint | yes |
| engagement_sum | bigint | yes |
| engagement_rate_avg | numeric | no |
| last_observed_at | timestamptz | no |


## 4. Exact migration SQL

### 4.1 `migrations/2026-12-09-paige-social-artifacts-canonical-schema.sql` (new)
```sql
-- PAIGE-P0-004: canonical owner of the Paige social-content artifact table.
-- Until now this table was created only by SocialContentStore.ensureSocialContentArtifactsTable()
-- at runtime; the 2026-09-18 and 2026-09-24 migrations only ALTER it, so a database built from
-- migrations alone had no table to alter. This file closes that gap and is the owner from now on.
--
-- Additive and idempotent: CREATE ... IF NOT EXISTS only. No data change, no backfill, no
-- UPDATE. (The legacy-state backfill stays in 2026-09-18 and is run once, not on every call.)
-- Apply order: 2026-12-09 BEFORE 2026-09-18 / 2026-09-24 on a fresh database; on production
-- (table already present) the order is immaterial and every statement is a no-op or an index add.
-- Rollback: none by design. Dropping this table would destroy approval and publication evidence.

CREATE TABLE IF NOT EXISTS paige_social_content_artifacts (
  id UUID PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  client_id INTEGER NOT NULL,
  platform TEXT NOT NULL,
  content_objective TEXT,
  mission_id TEXT,
  company_name TEXT,
  content_type TEXT,
  label TEXT NOT NULL,
  body TEXT NOT NULL,
  meta JSONB NOT NULL DEFAULT '{}'::jsonb,
  provenance JSONB NOT NULL DEFAULT '{}'::jsonb,
  approval_state TEXT NOT NULL DEFAULT 'PENDING_APPROVAL',
  pending_comment_id UUID,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT paige_social_content_artifacts_approval_state_check
    CHECK (approval_state IN ('DRAFT', 'PENDING_APPROVAL', 'APPROVED', 'REJECTED', 'PUBLISHED'))
);

ALTER TABLE paige_social_content_artifacts
  ADD COLUMN IF NOT EXISTS approval_binding JSONB,
  ADD COLUMN IF NOT EXISTS publication JSONB NOT NULL DEFAULT '{}'::jsonb,
  ADD COLUMN IF NOT EXISTS source_type TEXT NOT NULL DEFAULT 'unknown',
  ADD COLUMN IF NOT EXISTS business_id TEXT,
  ADD COLUMN IF NOT EXISTS media_refs JSONB,
  ADD COLUMN IF NOT EXISTS publish_state TEXT NOT NULL DEFAULT 'NOT_PUBLISHED',
  ADD COLUMN IF NOT EXISTS rejection_reason TEXT,
  ADD COLUMN IF NOT EXISTS publish_error TEXT,
  ADD COLUMN IF NOT EXISTS published_url TEXT,
  ADD COLUMN IF NOT EXISTS approved_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS rejected_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS published_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS paige_social_content_artifacts_tenant_client_idx
  ON paige_social_content_artifacts (tenant_id, client_id, created_at DESC);
```

### 4.2 `migrations/2026-10-07-paige-anchor-organic-social-002.sql` (existing; on a runtime-built database it differs only by adding the one index)
```sql
-- SPEC-PAIGE-ANCHOR-SOCIAL-002 — Anchor adaptive organic social planning state
-- Rollback: migrations/2026-10-07-paige-anchor-organic-social-002.rollback.sql

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS paige_media_assets (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  client_id INTEGER NOT NULL,
  drive_file_id TEXT NOT NULL,
  drive_folder_id TEXT,
  filename TEXT NOT NULL,
  mime_type TEXT,
  media_kind TEXT NOT NULL DEFAULT 'other',
  byte_size BIGINT,
  created_time TIMESTAMPTZ,
  modified_time TIMESTAMPTZ,
  thumbnail_link TEXT,
  web_view_link TEXT,
  job_group_key TEXT,
  visual_hints JSONB NOT NULL DEFAULT '{}'::jsonb,
  usage_count INTEGER NOT NULL DEFAULT 0,
  last_used_at TIMESTAMPTZ,
  discovered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
  UNIQUE (client_id, drive_file_id)
);

CREATE INDEX IF NOT EXISTS paige_media_assets_client_discovered_idx
  ON paige_media_assets (client_id, discovered_at DESC);

CREATE TABLE IF NOT EXISTS paige_content_backlog (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  client_id INTEGER NOT NULL,
  story_concept TEXT NOT NULL,
  content_category TEXT NOT NULL,
  target_platform TEXT NOT NULL,
  proposed_format TEXT NOT NULL,
  asset_ids UUID[] NOT NULL DEFAULT '{}'::uuid[],
  body_draft TEXT,
  platform_variants JSONB NOT NULL DEFAULT '{}'::jsonb,
  proposed_publish_at TIMESTAMPTZ,
  scheduling_rationale TEXT,
  planning_rationale TEXT,
  approval_state TEXT NOT NULL DEFAULT 'draft',
  artifact_id UUID,
  exploration BOOLEAN NOT NULL DEFAULT false,
  meta JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS paige_content_backlog_client_state_idx
  ON paige_content_backlog (client_id, approval_state, proposed_publish_at);

CREATE TABLE IF NOT EXISTS paige_social_platform_history (
  client_id INTEGER NOT NULL,
  platform TEXT NOT NULL,
  content_category TEXT NOT NULL DEFAULT '',
  format TEXT NOT NULL DEFAULT '',
  dow SMALLINT NOT NULL,
  hour_local SMALLINT NOT NULL,
  sample_count INTEGER NOT NULL DEFAULT 0,
  impressions_sum BIGINT NOT NULL DEFAULT 0,
  engagement_sum BIGINT NOT NULL DEFAULT 0,
  engagement_rate_avg NUMERIC,
  last_observed_at TIMESTAMPTZ,
  PRIMARY KEY (client_id, platform, content_category, format, dow, hour_local)
);
```

### 4.3 Deliberately NOT applied to production: `2026-09-18` and `2026-09-24`
Their columns are already in 4.1 (proven by the guard). `2026-09-18` contains a data `UPDATE` of legacy `PUBLISHED` rows; the legacy runtime path already repeats it on every call, so it adds no benefit and a row-rewrite risk while those rows are under investigation. On a **fresh** database, order is 4.1 first, then 2026-09-18, 2026-09-24, 2026-10-07.

## 5. Dependency checks (read-only)
`scripts/paige-p0-004/schemaDependencyCheck.sql` reports: Paige table presence and row counts; which of the 12 added columns already exist; which indexes and constraints already exist; foreign keys into or out of Paige tables (the migrations add none); views, triggers and functions referencing the tables; open transactions holding locks on them; `pgcrypto` availability; and the count of legacy `PUBLISHED` rows. Interpretation: any row in 4 or 5, any lock in 6, or a missing `pgcrypto` in 7 stops step 2 for review. Lock behavior: `CREATE INDEX` (non-concurrent) takes a SHARE lock blocking writes to that table while it builds; these tables are small (section 1 gives the counts), so build time should be sub-second, but check row counts first and schedule outside Paige generation.

## 6. Rollback implications
- 4.1: **no rollback script by design.** Dropping the table destroys approval and publication evidence. Its effects are additive; to undo the index only: `DROP INDEX IF EXISTS paige_social_content_artifacts_tenant_client_idx;` (nothing depends on it).
- 4.2: `2026-10-07-...rollback.sql` drops the three organic tables and **must not be run if they hold data**; to undo only the new index: `DROP INDEX IF EXISTS paige_media_assets_client_discovered_idx;`.
- Cutover (step 4) rolls back instantly by unsetting `PAIGE_SCHEMA_MODE`; the legacy path then resumes (and re-asserts the same objects).
- Failure mode to expect after step 4: if the database ever loses an object, Paige paths fail closed with `paige_schema_not_migrated` naming it, instead of silently recreating it.
