# 005K runtime preparation and receipt verification

## Revisions and isolation

The isolated `feat/living-workspace-runtime-receipt-recovery-005k` branch starts
at 005J `14261e7dc44df30606cf063663d6a5e42734fff0`. Remote
`migration/render-current-main` remained
`ca70c222a4f057a92ed7b7c6f75a0b7e2850547c` at initial verification;
there were no intervening release changes. This work uses disposable
PostgreSQL 18.7 and synthetic identities only. The release branch, production
database, provider configuration, gateways, outbound controls, and P0 gates
were not changed.

## Preparation and durable evidence

The owner-only `scripts/prepareRuntimeSchema005d.js` now creates
`runtime_schema_preparation_receipts` when explicitly run with
`PF_SCHEMA_PREPARATION_APPROVED=1`, the exact expected database role, and a
40-character source revision. Normal Express startup does not call it. The
schema is installed under the existing preparation advisory lock. It contains
an immutable receipt ID, run ID, component, actual database owner role, source
revision, preparation schema version, deterministic step fingerprint, retry
link, start/finish/commit times, outcome, redacted SQLSTATE classification,
and evidence reference. No credential or exception message is stored. A
trigger prevents terminal receipt updates and deletion. The ordinary API
role has no table grant.

For a transaction-scoped step, `started` is durably recorded first. The step
effect and its `committed` receipt are then written in the **same transaction**
before COMMIT. Failure rolls back both effects and the success transition; a
separate `failed` receipt transition records the classified failure. An
interrupted attempt remains `started`, and the next attempt points to it via
`retry_of`. For legacy autocommit steps, completion is recorded as
`recovery_required`, even when the helper returned normally: partial effects
cannot be atomically certified. These records are durable evidence, not a
replacement historical migration framework or proof that every legacy helper
is recoverable. The step fingerprint identifies schema version, source
revision, and component; it is **not** an SQL text digest.

A synthetic lost COMMIT response was also exercised. The database had
committed both the step and receipt, while the process reported an uncertain
outcome. The terminal receipt remained `committed` and immutable for later
inspection; the process did not overwrite it with a false failure. This
models commit ambiguity without treating the response error as proof of
rollback.

Two more earlier multistatement helpers now accept the transaction client:
`icp_score_history` and `scout_expansion`. The explicit owner script runs them
under the existing advisory lock. Injected failures roll back their schema and
indexes; retry and repeated application preserve one set of objects. Tests
verify sequence initialization and a Scout expansion foreign-key refusal.
The 005H–005J transactional steps remain intact.

The remaining pre-005H owner phases in the explicit script still include
`users`, `client_architecture`, `call_disposition`, `closer`, `lifecycle`,
`places_attribution`, `signal_v1`, `mira`, `emmett_autosend`, `ao_field`,
`ao_prospect_routing`, `ao_crm`, `tenant_mailbox`,
`ao_communication_identity`, `anchor_portal`, `tenant_workspace`,
`registration`, `setter_visibility`, `setter`, `tiered_enrichment`,
`business_name_short`, `api_routes`, `api_usage`, `mission_engine`,
`acquisition_mission`, `acquisition_knowledge`,
`acquisition_execution_audit`, `acquisition_outbound_persistence`,
`max_state_ingestion`, `max_decision_execution`, `max_attention`,
`acquisition_prospect_operationalization`, `health`, `linkedin_scout`,
`agent_lessons`, `operator_scorecards`, `emmett_outbound`,
`command_deck_priority`, `mission_bound_crm`, `open_signal`, `scout_memory`,
`aic`, `cog`, `prepared_cadence`, `acquisition_targets`, `scout_skip_log`,
`agent_observability`, `scout_personalization`, `prospeo_usage`,
`email_event_identity`, `client_playbooks`, `discovery_profiles`,
`social_content`, `organic_social`, `acquisition_intelligence`,
`penny_ad_accounts`, `website_opportunities`, `studio_substral`,
`tenant_mailbox_capacity`, and `tenant_outreach_scheduler`. Their individual
rollback or forward recovery remains **unverified**. In particular, shared
pool calls and cached schema promises require separate inspection before
assigning a transaction boundary. The durable ledger marks those phases
`recovery_required` rather than asserting committed success.

## Active path and grant boundary

The [005I path inventory](RuntimeMigrationAcceptance005i.md) and [005J
grant probe](RuntimeGrantRecovery005j.md) remain the bounded evidence for cron,
provider, and agent paths. The accepted restricted-role path through
`/cron/analytics` reaches tenant enablement, agent logging, and analytics
summary SQL. The stranded alert path proves `agent_alert_dispatches` INSERT
is required by denial when revoked. These are already named in
`test/fixtures/runtimePrivileges005g.sql`; 005K adds **no new grant**. The
remaining Scout/enrichment, Max/Mira, Paige/social, Setter/Cal/AMO, Signal,
and dedicated scheduled branches retain their existing gates and potential
SQL dependencies. Provider, outbound, and worker branches have not all been
exercised under the restricted role with controlled stubs. The manifest is
therefore not an exact proven production minimum. No permission was inferred
from an unexercised source path.

The reachable `routes/cron.js` inventory below distinguishes source
reachability from actual deployment activation. All generic names require the
legacy cron secret and `isAgentEnabledForClient`; `scout` and
`scout_unenriched_enrichment` additionally check the research-provider pause.
Their 200 response precedes the agent promise, so each remaining acceptance
test must observe a terminal database receipt under the restricted role.

| Generic `/cron/:agent` names | SQL/authority owner and prepared dependency | Status and next safe test |
| --- | --- | --- |
| `scout`, `scout_unenriched_enrichment`, `enrich_prospects`, `tiered_enrichment` | Prospect/company/queue/lock and provider-budget services; prepared Scout tables. | Reachable when gated; queue and pause probes passed, full provider-stubbed SQL paths unverified. |
| `max`, `max_decay`, `mira_digest`, `mira_transcription`, `mira_classifier`, `mira_router`, `warm_routing` | Max/Mira state, mission, audit, attention and agent logs; prepared state tables. | Reachable when gated; read/navigation and targeted Max tests pass, autonomous write paths need isolated terminal-receipt probes. |
| `paige`, `paige_reflection`, `faye`, `link`, `vera`, `analytics`, `rex`, `penny` | Content/approval, media, review, analytics, observability and provider stores; prepared content/analytics tables. | Analytics provider-free cron and bounded Buffer SQL stub pass; generation, review ingestion, reporting and publishing paths remain unverified. |
| `emmett`, `sam`, `riley`, `cal`, `cal_batch`, `warm_signal`, `setter_handoff`, `handoff_utility`, `sync_setter`, `tenant_outreach_executor` | CRM eligibility/DNC, mission, scheduler, touchpoint, audit and outbound governance; prepared mail/scheduler tables. | Reachable when gated; Setter and scheduler reads pass. Contacting, sending, inbound-provider and execution paths are outside this safe probe. |

Dedicated handlers are separately reachable for `scoutExpansion`,
`scout_levi`/`scout-levi`,
`penny-daily`, `pulse-health`, `scout-places-diagnostic` (two spellings),
`max-attention-cycle`, `tenant-outreach-executor`, `tenant-mailbox-poll`,
`signal-shadow`, `max-conversation-context-cleanup`,
`clarity-weekly-review`, `anchor-daily-outbound`, `governed-outbound-tick`,
`anchor-outbound-replies`, `anchor-max-outbound-control`,
`seed-direct-mail-ao`, `execute-anchor-one-outbound`,
`inspect-anchor-canonical-outbound`, `recover-anchor-canonical-outbound`,
and `continue-anchor-str-scout-investigation`. They use handler-specific
secret/bearer, enablement, approval, or outbound gates; their terminal SQL
and minimal grants are not established by the generic Analytics probe.
The `paige_organic` branch inside the generic dispatcher is unreachable
through `CRON_MODULES` as written, and `sketch` is explicitly forbidden.
Background worker flags were disabled in the synthetic Express probe;
actual production scheduling and credentials were not inspected here.

## Historical chain disposition

`migrations/2026-06-22-closer-status-fix.sql` starts the forward chain with
an interactive `\prompt` and operator-confirmed COMMIT. The separate
`2026-11-24-levi-scout-cycle-claim-unique.sql` requires an operator precheck
and `CREATE INDEX CONCURRENTLY`. Neither was rewritten, skipped as a valid
replay, or auto-approved. A diagnostic bounded replay excluding the two
operator files applies two migrations and stops at
`2026-06-23-linkedin-slot-test.sql` with SQLSTATE 42P01:
`pending_comments` is absent from the bounded `revenueBaseSchema.sql`.
No forward SQL migration creates that table. The historical Railway catalog
lists it but states **METADATA ONLY**; it is not an authoritative bootstrap or
restored schema. Full historical replay remains blocked pending the original
base-schema/restore evidence and an approved operator execution procedure.
The four Living Workspace migrations have separate synthetic acceptance only.

## Results and decision

Disposable PostgreSQL 18.7 tests verify owner-role refusal before ledger
creation, committed and failed receipts, interruption/retry linkage, terminal
immutability, absence of raw error text, legacy-row preservation, rollback,
sequence/FK integrity, restricted-role ledger denial, normal Express startup,
tenant/session behavior, CRM/AMO reads, prepared-runtime no-DDL, and protected
Living Workspace denial. The local PostgreSQL binary and library paths were
set for database suites. The full owner-preparation script and restricted
Express test pass; synthetic CRM rows, tenant relationships, and application
sequences remain intact after repeat preparation.

| 005K command / suite | Result | 005J baseline |
| --- | --- | --- |
| `node --test test/preparedRuntimeSchema005d.test.js test/runtimeMaxCalQueuePreparation005g.test.js test/historicalMigrationReplay005i.test.js` | 11/11 | 8/8 before three new receipt/recovery cases |
| Living Workspace projection, Max navigation, presentation browser, draft and retention contracts, Command Deck brief | 38/38 | 38/38 |
| Governed draft PostgreSQL, privileges, protected gateway, production-shaped PostgreSQL | 28/28 | 28/28 |
| Migration fingerprints, target, split manifest | 14/14 | 14/14 |
| Max; mission; Paige; tenant; Signal | 3246/3247 plus one todo; 248/254; 242/242; 35/35; 327/329 | Same counts |
| AMO; Scout owner evidence; Levi Scout; portal; SPEC-071; Scout queue | 498/544; 201/206; 132/133; 51/51; 5/12; 1/1 | Same counts |

The seven SPEC-071, 46 AMO, five Scout owner-evidence, six mission, and two
Signal failures are inherited. The one Levi Scout failure is the inherited
missing `psql` client executable. The 005J baseline also recorded two
SPEC-118 failures and one AO setup cancellation; 005K did not rerun them or
claim a fix. The initial mission invocation omitted the local PostgreSQL
binary path, was rerun with it, and matched 005J at 248/254. No reproducible
new regression was established. Equivalent broad release suites were not
rerun at `ca70c222`; that release comparison relies on the 005J evidence at
the same unchanged release head.

**Repository: partial / NO-GO.** Durable receipts and two more earlier phases
are independently verified, but individual recovery for the remaining owner
phases and the active provider-dependent grant matrix remain open. Historical
replay has an identified authoritative prerequisite. **Production: NO-GO.**
Production role transition, restore proof, migration authorization and
recording, final retention policy, inherited reliability failures, and P0
clearance require separate evidence and approval. No activation is implied.
