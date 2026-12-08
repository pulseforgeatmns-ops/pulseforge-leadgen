# Organic-social schema approval item

Status: **prepared, not authorized for production execution**.

## Ownership and scope

`migrations/2026-10-07-paige-anchor-organic-social-002.sql` is the sole DDL owner for `paige_media_assets`, `paige_content_backlog`, and `paige_social_platform_history`. `packages/capabilities/paigeOrganicSocial/store.js` now checks required schema columns and does not create or alter tables at runtime. The migration creates these three tables and two indexes; it performs no backfill, social publication, credential change, or account binding. The definitions use `gen_random_uuid()` from `pgcrypto`. Earlier Paige social migrations affect `paige_social_content_artifacts`; they do not create these three tables and need not be reapplied to satisfy this migration.

## Pre-execution evidence for executive approval

1. Pin the deployed commit and SHA-256 of the versioned forward and rollback SQL files. Confirm the approved code uses the read-only runtime schema check.
2. In a read-only transaction, confirm the three table names are absent or verify their full column/index definitions if partially present. Confirm `pgcrypto` and `gen_random_uuid()` availability. Confirm no dependent objects or existing rows would be overwritten.
3. Identify the production migration operator and mechanism. This repository has no central migration ledger for this file, so table presence is schema evidence, not proof that the versioned migration ran. Record the execution command, operator, timestamp, commit and resulting catalog state externally.
4. Confirm backups and a maintenance window. Keep organic-social publication flags disabled until the separately approved account and publication readiness checks pass.

## Proposed execution, only after separate approval

**Required order:** approve the exact migration and deployed commit; run the read-only dependency preflight; execute the versioned migration through the approved migration operator; verify tables, constraints and both indexes; only then deploy the verification-only runtime code. Deploying this PR's runtime change before the migration would make organic-social access fail closed with `paige_organic_schema_missing`. This ordering is a release gate, not an instruction to execute now.

Run the single versioned forward file inside a transaction with `ON_ERROR_STOP=1`, using the production migration operator:

```bash
cd /app && psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -1 -f migrations/2026-10-07-paige-anchor-organic-social-002.sql
```

Do not run runtime `ensureSchema` as a substitute for the versioned file. Verify all three tables, their columns, primary/unique keys and two indexes from the catalog. Then run the application's schema check read-only. Record that verification alongside the applied commit and SQL hashes.

## Reconciliation with draft #1275

The three-table migration already contains `paige_media_assets_client_discovered_idx` and `paige_content_backlog_client_state_idx`; neither index is lost by removing runtime DDL here. Draft #1275 adds the former index to its retained legacy runtime path, which is unnecessary after this PR's migration-first cutover. Its separate `paige_social_content_artifacts` creating migration addresses an artifact-table dependency outside these three tables and must be reviewed independently before any migration-only fresh database build. Its read-only schema verification and dependency tooling may be retained in a follow-up focused PR. Do not merge #1275's legacy organic `ensureSchema` wrapper over this verification-only implementation; that would restore a second schema owner.

## Rollback decision

The repository rollback file drops the three tables. That is appropriate only if the migration was just applied, no records have been created and no dependent object exists. Verify row counts and dependencies before using it. The separately approved rollback command would be:

```bash
cd /app && psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -1 -f migrations/2026-10-07-paige-anchor-organic-social-002.rollback.sql
```

If data exists, retain the tables and disable the organic-social path while a data-preserving rollback is reviewed separately. A failed transactional application rolls back the forward transaction directly; do not issue destructive cleanup without evidence.

## Deployment boundary

Applying this migration, deploying the runtime schema check, enabling social accounts or changing publication flags each require their own authorization. None is included in this draft.
