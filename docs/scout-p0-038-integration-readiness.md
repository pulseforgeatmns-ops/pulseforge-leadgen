# SCOUT-P0-038 isolated integration and operator runbook

## Identity and limits

Integration base: `migration/render-current-main` at `15cc347de897648e8b9a8e05c522722f5077f10c`. Both paths are merged into the isolated branch: #1315 → #1316 → #1317 → #1318 and #1315 → #1319 → #1320 → #1321. #1315 is shared ancestry, not a second import. Original PRs and release branch stay unmerged. No production access, provider request, deployment, CRM activation or outbound execution is part of this package.

The unchanged retained-evidence artifacts are snapshot `89a202cf56cb87af3fcdf3acb8759dcb7dc611f0fe4bd78b7258eed8e3df6d3d`, source plan `3d204f5299e367729f343d18d31b498d3733fd9f3ff5d5ce8222a35b7b09ab2a`, and trial receipt `c457a96530997ab29c09363493c016e47f7b88ec034351bda79b0639d02cfaec`.

## Execution contracts

`previewReconciliation(pool, {researchMissionId, scope})` accepts an exact tenant 10 candidate subset only when every pending candidate has current premises-scoped maturity and routing evidence. The subset, premises and assessment references enter the plan hash. `applyReconciliation` requires an explicit scoped authority, matching plan hash, mission and execution reference. An advisory lock serializes a mission, ownership is checked again inside the transaction, and a unique receipt claim commits atomically with queue linkage. Repeating a completed authority returns its stored result. Omitting `scope` retains the existing mission-wide operator path. A scoped queue row uses source `governed_research_reconciliation`; the ordinary batch enrichment selector excludes that source.

`runGovernedCandidate` is the separate single-row entry point in the existing Scout enrichment agent. It queries the exact reconciled queue identity and shared queue eligibility SQL, current maturity records, CRM ownership and suppression. It rejects unrelated queue rows and missing, expired, consumed, mismatched or insufficient authority. A unique receipt claim and an atomic request/cost reservation precede the contact provider call. The existing Prospeo or Hunter functions run at most one contact request, with no fallback chain, retry, website crawl, verification, promotion or CRM write. The synthetic mode supplies a test provider and permits zero spend only. Stored results retain attribution and unknown purchasing authority, cleaning scope and buying intent. CRM creation, Emmett preparation and outbound remain separate and unauthorized.

The receipt migration creates only `scout_candidate_execution_receipts`. It is a claim and accounting ledger, not a second queue or prospect store. The candidate foreign identity remains in `scout_research_candidates`; maturity history remains append-only; definitive qualification decisions are not written.

## Cohort disposition and current blockers

Candidates 90, 93, 103 and 110 have supported relationship routing and are eligible for **review**, based on retained evidence. IDs 87–89, 91–92, 94–102, 104 and 111–116 remain in source identity review. No retained candidate has a verified trigger, purchasing authority, confirmed cleaning scope or live enrichment authority. Synthetic fixture contacts do not change these findings.

All four relationship prospects have queue vertical `medical` or `school`. Neither is in `ENRICHABLE_SCOUT_VERTICALS`, the existing Tenant 10 enrichment policy. The candidate-bound agent therefore holds all four at queue policy preflight. Do not widen the list or relabel them to force admission. A separate policy review is required before a live canary. Also verify whether the actual production research grant is revoked: the existing reconciliation plan blocks while **any** Tenant 10 research grant has `revoked_at IS NULL`, even if exhausted. Recovery maintenance must be off and the active target mission targeting must match. The text queue-ID migration must have been applied if production queue IDs are UUID. Existing queue/CRM collisions and suppression are unknown until read-only preflight.

## Migration and retained evidence import procedure (not executed)

1. Freeze and record the intended release/deployment SHA. Take an operator-approved, restorable production database backup and verify its restore location and retention. Record pre-migration row counts and schema types. Do not start if a production execution or recovery maintenance condition is active.
2. In the authorized migration window, check whether `2026-10-28-scout-research-only-grants_queue-id-text.sql` was applied. If `reconciled_queue_id` is still bigint while queue `id` is UUID, apply that lossless bigint-to-text migration first. It is conditional and may be rerun.
3. Apply `2026-12-14-scout-candidate-maturity.sql` once through the governed migration process. It creates the tenant/candidate key, append-only history table, reference guards and immutability triggers. It is **not** repeatable as a whole because its function/trigger creation is not `IF NOT EXISTS`; use the migration ledger to prevent replay.
4. Apply `2026-12-14-scout-governed-execution-receipts.sql` after the maturity migration. Its table and index creation are idempotent where supported. Verify the table is empty before any authority issuance.
5. In a separate authorized import, validate the three artifact checksums and exact tenant 10/25-candidate cohort before inserting existing retained facility evidence and maturity/routing assessments. The import uses record hashes and conflict-safe inserts; rerun must insert zero rows. Do not import synthetic trial contact data or overwrite definitive qualification.
6. Verify counts, foreign-key and premises scope, immutable triggers, record hashes, queue-ID type and absence of new queue/CRM/outbound rows. Start the candidate service only after startup smoke passes in the same release candidate.

Expected authorized changes before any execution: schema objects above plus append-only evidence and assessment rows for the 25 retained candidates. Expected queue, prospect, definitive decision, preparation and outbound changes: zero. If a migration fails, stop and inspect the migration ledger and transaction outcome; restore the verified backup for a failed destructive schema transition, or apply a separately reviewed forward correction. Do not delete or rewrite append-only evidence to roll back an import; correct it with sourced superseding records. The candidate-bound execution receipt ledger is not reset to permit retries.

## Read-only production preflight (not executed)

Run the following only through the existing authorized production read-only mechanism, inside `BEGIN READ ONLY` (or stronger), then `ROLLBACK`:

- `SELECT current_database(), current_setting('transaction_read_only'), inet_server_addr();` Require `pulseforge_production` and `on`. Record instance identity without credentials.
- Record the current repository SHA and Render API deployed SHA from their read-only views. Require the proposed candidate revision before code-dependent queries.
- Inspect `information_schema.columns` for `scout_research_candidates.reconciled_queue_id` and `scout_unenriched.id`; confirm text can hold the queue ID. Check the migration ledger, table definitions and immutability triggers.
- Query the exact Tenant 10 research mission, grant status, 25 candidate IDs, existing `reconciled_at` and queue links. Verify no unexpected candidate or queue mutations.
- For 90, 93, 103 and 110 only, inspect current maturity/routing records, evidence refs, premises keys, ownership classifier inputs, CRM companies/prospects, suppression/quarantine and contact restrictions, and duplicate queue identities. Treat any ambiguity as a hold.
- Evaluate the shared queue policy for their actual verticals; expect the current `medical`/`school` hold unless a separately approved policy revision has occurred. Verify recovery maintenance state and the active acquisition program target hash. Check whether any grant still has `revoked_at IS NULL`.
- Check available provider configuration **presence and policy state only**, never secret values. Verify request-cost upper bounds, provider pause flags, receipt table state, unique authority IDs, and current P0 restrictions. Check no preparation, send or new specialist route is enabled.

Do not run mutating queries during preflight. Record the checked time, operator, database identity, release SHA and evidence checksum in the review packet.

## Regression and bounded certification

The mandatory PR CI exercises focused qualification, source-bound collection, maturity/routing, research reconciliation, isolated PostgreSQL and existing outbound safety lanes. The full-platform regression is separately restricted by the existing P0 freeze. After explicit release/operator authorization, pin this branch to the reviewed SHA, then dispatch `gh workflow run full-regression.yml --ref scout-p0-038-consolidated-integration` and inspect all jobs with `gh run view <run-id> --json headSha,status,conclusion,jobs`. The exact job commands, PostgreSQL setup, network guards and the acquisition-mission ratchet are defined in `.github/workflows/full-regression.yml`; record that workflow file's SHA with the candidate SHA before dispatch. Do not infer a green result from PR CI or a run on another revision. This package does not dispatch the workflow.

After review, the proposed certification order is: approve migration and backup plan; perform read-only preflight; apply migrations and import under separate authorization; recheck all four candidates and the current queue policy; resolve any policy hold through a separately reviewed decision; issue one exact candidate-scoped reconciliation authority; verify receipt and unchanged 21 candidates; issue a distinct, bounded enrichment authority for one eligible candidate; reconcile actual provider reservations and contact evidence; review restricted handoff; separately decide CRM, preparation or outbound authority. Stop on any mismatch. No live canary is authorized by this document.
