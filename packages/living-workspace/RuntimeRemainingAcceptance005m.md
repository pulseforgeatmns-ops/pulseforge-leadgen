# 005M preparation and provider acceptance evidence

## Revision and scope

The 005M branch is based on `feat/living-workspace-preparation-recovery-005l`
at `8f81ee625baeda0d9308c2ba73a4f1998ac71652`. At verification,
`migration/render-current-main` remained
`ca70c222a4f057a92ed7b7c6f75a0b7e2850547c`; there were no intervening
release changes. All database work used temporary PostgreSQL 18.7 clusters
and synthetic identities. No production database, provider, gateway, outbound,
or approval service was invoked.

## Owner preparation recovery

The 005K inventory listed 60 phases without individual recovery proof. 005L
accepted `call_disposition` and `acquisition_targets`. 005M adds
`business_name_short`; 57 phases in that inventory remain individually
unverified. The source of truth for their entry points and step order is
`scripts/prepareRuntimeSchema005d.js`. A successful ordinary preparation run
does not prove rollback or safe retry for each step. The existing receipt
store marks nontransactional failures `recovery_required` rather than
claiming success.

| Phase | Existing entry and effects | 005M failure/retry result | State |
| --- | --- | --- | --- |
| `business_name_short` | `utils/businessNameShort.ensureBusinessNameShortColumns(db)` adds three `companies` columns; no sequence or data backfill. The helper clears its pending promise after completion. | The owner step now uses the existing advisory-locked transaction and same-client query object. Injected post-action failure leaves no columns and a durable failed receipt. Authorized retry commits all three columns and a linked committed receipt. Repetition retains one set of columns and the synthetic company row. Prepared-runtime invocation checks columns without DDL. | Individually verified in disposable PostgreSQL 18.7. |
| `call_disposition`, `acquisition_targets` | Existing 005L entry points, backfill, indexes, and sequence/constraint effects. | 005L rollback and retry tests reran successfully. | Previously verified; unchanged. |
| `closer` | `utils/closerSchema.ensureCloserSchema`, including its own client architecture and users-role transaction. | No safe same-client outer transaction or forward checkpoint demonstrated. | `recovery_required`. |
| `lifecycle`, `open_signal`, `places_attribution` | Existing cached schema readiness or db-object promises. | An outer rollback could leave a stale success cache; no individual safe retry demonstrated. | `recovery_required`. |
| Other 53 phases from the 005K list | Existing owner step callbacks in `prepareRuntimeSchema005d.js`; a mix of default-pool calls and explicit db calls. | No per-phase injected failure, effect/receipt reconciliation, sequence check, or active-path classification in 005M. | Unverified; no transactional claim. |

The remaining names are `users`, `client_architecture`, `closer`, `lifecycle`,
`places_attribution`, `signal_v1`, `mira`, `emmett_autosend`, `ao_field`,
`ao_prospect_routing`, `ao_crm`, `tenant_mailbox`,
`ao_communication_identity`, `anchor_portal`, `tenant_workspace`,
`registration`, `setter_visibility`, `setter`, `tiered_enrichment`,
`api_routes`, `api_usage`, `mission_engine`, `acquisition_mission`,
`acquisition_knowledge`, `acquisition_execution_audit`,
`acquisition_outbound_persistence`, `max_state_ingestion`,
`max_decision_execution`, `max_attention`,
`acquisition_prospect_operationalization`, `health`, `linkedin_scout`,
`agent_lessons`, `operator_scorecards`, `emmett_outbound`,
`command_deck_priority`, `mission_bound_crm`, `open_signal`,
`scout_memory`, `aic`, `cog`, `prepared_cadence`, `scout_skip_log`,
`agent_observability`, `scout_personalization`, `prospeo_usage`,
`email_event_identity`, `client_playbooks`, `discovery_profiles`,
`social_content`, `organic_social`, `acquisition_intelligence`,
`penny_ad_accounts`, `website_opportunities`, `studio_substral`,
`tenant_mailbox_capacity`, and `tenant_outreach_scheduler`. Their exact
effects, receipt correlation, runtime activity, and recovery path require
separate individual verification before 005M can pass. No new migration
ledger or receipt mechanism was added.

## Provider SQL and gated test disposition

The six PostgreSQL cases in `test/hunterSpendControl.test.js` were skipped in
005L solely because `API_USAGE_TEST_DATABASE_URL` was unset. Their test guard
requires a localhost URL with database name `api_usage_test`; PostgreSQL 18.7
`initdb` and `pg_ctl` were available. `test/hunterSpendPostgres005m.test.js`
now creates that database in a disposable cluster and runs all nine Hunter
tests in a child process: nine pass, zero skip. The six database cases cover
no policy, incomplete policy, pause, daily limit, success/error settlement,
and 20 concurrent reservations against a five-request cap. Transport is an
in-memory stub. This does not extend the 005L restricted-role grant proof
beyond its previously accepted Hunter enrichment path.

| Path | Source gate and SQL | Grant evidence and limit |
| --- | --- | --- |
| Hunter `enrichProspects.run` | Cron secret, tenant enablement, pilot/budget policy; `api_spend_policies` SELECT, `api_usage_events` reservation/settlement, `prospects` UPDATE, `agent_log` INSERT/RETURNING. | 005L column-scoped grants, denial and success, paused-provider refusal, and synthetic CRM/audit effects reran in prepared acceptance. No real HTTP. |
| Other Scout/Prospeo/Places, Max/Mira, Paige/social, analytics, Vera, Setter/Cal/AMO, Signal and scheduled handlers | Source-reachable inventory and gates remain in `RuntimeReceiptRecovery005k.md` and `RuntimeRecoveryGrant005l.md`. | Their provider-stubbed terminal SQL, exact runtime grants, and failure receipts were not established by 005M. Outbound paths were not exercised. |

The test-only `test/fixtures/runtimePrivileges005g.sql` manifest adds only
the demonstrated Max signal INSERT and RETURNING SELECT columns. The prepared
runtime test applies the authoritative Max migration as owner before this
manifest, and the existing synthetic enrichment agent then persists one
signal under the restricted role. This does not confer decision, execution,
gateway, or signing authority. It is not a production grant transition.

## Max signal-ingestion compatibility

The bounded 005L revenue fixture lacked `prospect_signal_events`. 005M
applied the complete authoritative
`migrations/2026-07-15-max-prospect-orchestration-v1.sql` to that disposable
fixture. `test/maxSignalIngestionPostgres005m.test.js` uses the existing
`utils/maxSignalIngestion.ingestNormalizedSignal` with `evaluate:false` and
a canonical same-tenant prospect. Its exact SQL needs INSERT on
`prospect_signal_events` columns `id, client_id, prospect_id, company_id,
event_type, event_timestamp, source, source_record_id, metadata` and SELECT
on `id, created_at` for RETURNING. Without INSERT the test gets SQLSTATE
42501. An interrupted transaction leaves no signal; retry inserts one row;
repeat is a duplicate. Ordinary-role UPDATE is denied, and the migration's
append-only trigger refuses owner UPDATE. The role cannot CREATE in `public`.

This is a **bounded persistence acceptance**, not end-to-end Max ingestion.
The direct test's `evaluate:false` deliberately avoids decision/audit side
effects. The prepared-runtime test now verifies the existing enrichment agent
persists one signal after the canonical migration, eliminating 005L's
missing-table warning in that synthetic path. The helper trusts the caller's
`client_id` and prospect reference; its upstream authorization and
cross-tenant binding were not established in these tests. Full decision
evaluation, related audit writes, and other signal-source paths remain open.
No alternative signal model or fixture authority was introduced.

## Historical migration and protected boundary

`migrations/2026-06-22-closer-status-fix.sql` still needs an operator-confirmed
first application. `migrations/2026-06-23-linkedin-slot-test.sql` expects
`pending_comments`, but the bounded base schema and preceding migration files
do not provide an authoritative creation. `scripts/phaseA2Preview.js` creates
a temporary preview table and is not a production base-schema source. The
Railway catalog supplies metadata, not replayable DDL. Complete historical
replay remains blocked pending the original source schema or an independently
verified isolated restore and an approved operator procedure. The 005I
diagnostic replay remains bounded and is not full acceptance.

The 005L prepared-runtime test continues to deny the ordinary role protected
Living Workspace drafts, reviews, gateway claims, keys, preparation receipts,
schema creation, and elevated roles. The targeted 005M regression includes
governed draft PostgreSQL and gateway suites. No protected-domain permission,
runtime mount, credential, or direct database fallback was introduced.

## Verification and verdict

| Check on 005M | Result | 005L comparison |
| --- | --- | --- |
| Focused preparation, historical blocker, Hunter harness, Max signal unit and PG files | 27/27, zero skip | New business-name and Max PG cases; 005L focused combined run had 16 pass, six gated skips. |
| Hunter child suite in disposable PostgreSQL 18.7 | 9/9, zero skip | Six PG cases skipped when database URL absent. |
| Targeted Living Workspace, Command Deck, governed draft, and protected gateway | 98/98 | No new failure established. |
| Mission/CRM/tenant comparison | 110/113 on 005M and exact 005L commit with PostgreSQL 18.7; identical three failures | Two SPEC-118 Max Ask assertions and one MissionBoundCrmAdmission assertion inherited. |
| SPEC-071 outbound | 5/12; same seven failed case names as 005L | Inherited; not resolved. |

The 46 AMO, five Scout owner-evidence, six mission, two Signal, two SPEC-118,
`psql ENOENT`, and AO setup counts reported in 005L have not all been rerun
on this branch. Do not classify them as cleared. The release HEAD was verified
but not put through full comparative CI in 005M. No new failure is established
by the focused 005M comparison; this is not a full-platform regression claim.

**Repository: partial / NO-GO.** Fifty-seven previously listed owner phases,
remaining provider paths, Max caller/audit acceptance, and full
historical replay remain open. **Production: NO-GO.** No production role
transition, migration, activation, provider action, or P0 clearance occurred.
