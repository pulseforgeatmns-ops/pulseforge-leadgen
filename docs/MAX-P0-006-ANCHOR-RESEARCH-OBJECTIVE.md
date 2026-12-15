# MAX-P0-006 — Anchor Cleaning research objective (Gate 1 implementation)

First live objective: discover and independently verify **10 net-new, unique, in-area, research-qualified** Tenant 10 prospects. Research only:
no enrichment, no verification provider, no outbound, no change to any outreach hold, DNC or setter state. Default-off; nothing here runs unless an
operator starts it.

## What was added
| Piece | File |
|---|---|
| Platform-neutral revision (`RENDER_GIT_COMMIT` / `RAILWAY_GIT_COMMIT_SHA`): one valid 40-hex SHA; missing, invalid or conflicting identifiers refuse | `services/maxReliability/platformRevision.js`, used by `scoutResearchOnlyGrant.js` |
| Control authority fails closed: active Tenant 10 admin/manager **and** on `MAX_OBJECTIVE_AUTHORITY_USER_IDS` (one bad token voids the list). Same decision gates admission, halt, resume, escalate | `objectiveAdmissionAuthorization.js` |
| Verifier predicates `research_candidates_verified_10` (observe) and `research_discovery_milestone_recorded_10` (recommend); verification kind stays `discovery_evidence` (P0-005 kind list untouched) | `outcomeVerifiers/researchDiscovery.js`, catalog, composite, two closed reads |
| One research cycle when due (ledger-derived; daily ceiling = wait to next UTC day; cycles/monthly cap = terminal escalation with progress kept) | `researchObjectiveRunner.js` |
| Driver `advance` hook (optional, halt-respecting, error-contained; offers its due time to `nextWakeAt`; no polling added) | `maxObjectiveDriver.js` |
| Lowest authorized Google limit: grant ceiling, $5 platform max, `api_spend_policies` pause/daily/remaining-monthly | `scoutResearchOnlyGrant.js` (`policyLimits`) |
| Read-only preflight of the existing research mission's tenant/program/scope/operator bindings before reuse | `validateOpenGrantBindings` |
| Operator CLI (`--plan` default, `--create`, `--drive`, `--tick`), Telegram alerts via the existing Mira integration (rate limited; stderr if no credentials) | `scripts/max-reliability/researchObjective.cjs`, `researchObjectiveAlerts.js` |

## Decisions to be aware of
1. **Research qualification ≠ outreach qualification.** Research candidates carry no ICP score, phone or email, so the predicate uses what discovery
   evidence supports: retained by this objective's own cycles (`obj:<root>:<n>`), discovered after the objective began, not in the tenant's CRM before
   discovery (canonical domain), approved facility category, city in the tenant's `service_area`, unique by domain **and** name key. It never reads or
   writes outreach holds, DNC or setter visibility. Reachability is established later, by enrichment, under its own authorization.
2. **Provider label.** The plan's steps are labelled `deterministic_fixture` (the only plan provider P0-005 approves) and make no provider call.
   Real Google Places discovery runs only through the governed research-only grant. Fixture-shadow tests prove orchestration, not yield.
3. **Vertical check is an assumption.** It accepts the approved facility category keys and sub-segments. If live retained candidates carry a
   different vertical string the objective would wait rather than complete; the first live run measures this.
4. **Effective daily spend is $2** (policy) although the grant allows $5; each Places Text Search reserves $0.04 at its upper bound (Place Details $0.025, Geocode $0.005), so $2/day funds at most 50 text searches and the $10 / 400-call objective cap is reached by spend before calls on text searches.
5. **Cycles beyond the released allowance wait for the operator's existing cycle release.** The runner reports and alerts; it never releases one.
6. **A Render Shell session ends on disconnect.** All progress persists and restarts are safe, but cycles only run while some operator process is
   running `--drive`, or on a schedule that runs `--tick`. Choosing and approving that host is a Gate 2 decision.

## Quiesce inventory (before migrations)
`PF_DISABLE_BACKGROUND_WORKERS=1` stops the Signal/Mira/warm-routing/Anchor-unenriched and governed-outbound clocks (all inside the `else` branch of
`server.js`). It does **not** stop:
- **Levi Scout weekly clock (Tenant 21)** — started in `app.listen`, gated only by `SCOUT_LEVI_RESEARCH_ONLY_ENABLED`; fires Mondays 00:00 UTC.
  Quiesce by leaving that flag unset/false for the migration window; it writes Tenant 21 research tables only.
- **External triggers** — `/cron/:agent` is reachable by any scheduler holding `CRON_SECRET` (Railway cron, n8n). Their schedules must be
  confirmed paused read-only in Gate 2; they are not visible from this repository.
- The research-only branch itself runs only inside a Max control loop with `SCOUT_RESEARCH_ONLY_GRANTS_ENABLED=true` and an open grant.

## Proposed Gate 2 sequence (each step needs its own approval; none is authorized by this PR)
Render restarts a service when its environment changes, so env edits are **batched into one update**; deploys are manual (autodeploy is off).
1. Read-only: confirm Levi flag, external cron schedules and `PF_DISABLE_BACKGROUND_WORKERS` (no change).
2. Migrations in order, schema report after each: P0-003, P0-004, Package A, B, C1, C2, D1, then `2026-08-23-scout-intelligence-memory.sql`,
   plus any research-grant migration the schema report shows missing.
3. Manual deploy of the exact candidate SHA (no env change yet).
4. One env update: objective flags, allowlist, `SCOUT_RESEARCH_ONLY_GRANTS_ENABLED`, existing recovery pins unchanged.
5. Install the research-only grant pinned to the deployed SHA (admin session + fresh confirmation), after `--plan` preflight is green.
6. `--create`, then `--drive`/`--tick`; halt via `recover.cjs --objective <root> --resolve-intervention halt`.

## Operational resolutions (post Gate 1 review)

**1. Persistent host.** Render has exactly one runtime service (`pulseforge-api-migration`, always-on web service; no worker or cron service exists). The
smallest host is an env-gated in-process loop in that service: `services/maxReliability/researchObjectiveWorker.js`, started only from `server.js`'s
`app.listen` block (same pattern as the independent Levi clock, therefore not stopped by `PF_DISABLE_BACKGROUND_WORKERS`). It runs the existing objective
driver with tenant `'10'`, concurrency one, per-tenant one and the driver's advisory-lock single flight; leases, fencing, halt and verification are unchanged.
Default-off: needs `MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED=true` plus the objective flags. An interactive Render Shell is never the host (`--drive` remains
an operator diagnostic). Wakes are derived from durable state; the loop sleeps to the persisted next wake, capped at 5 minutes (one cheap read, not a poll
of the provider). A structural test pins the only importers/starters.

**2. Provider governance.** `google_places` is a reviewed additive entry in `APPROVED_PROVIDERS`. The objective contract lists it with cumulative `usd`/`calls`
caps ($10 / 400 per objective; the provider-wide $2/day and $20/month still bind on top). `objectiveGovernance.evaluateResearchProvider` is enforced by the runner
before every research cycle (provider listed, caps present, deadline, halt, cumulative spend/calls read from the durable `scout_research_google_spend` debit ledger
per `obj:<root>:%` cycle). Exhaustion is terminal and escalates. Plan steps stay `deterministic_fixture` (genuinely local); the eligibility policy still pins them
to the fixture, and `evaluateDispatch` refuses a `google_places` executor against a fixture task. Per-cycle accounting is recorded on the driver decision event.
Every Places HTTP attempt still takes a Tenant 10 debit and then the shared `reserveApiCall` (atomic under the provider lock).

**3. Outcome semantics.** The first milestone is **10 independently verified research candidates** (`research_candidates_verified_10`, then
`research_discovery_milestone_recorded_10`): unique, net-new, in-area, approved-vertical businesses retained in the research ledger. It is NOT "fully qualified
prospects". ICP scoring and reachability (decision-maker + contact) are the **next operational milestone**; research candidates reach the enrichment queue only through the
existing maintenance-gated reconciliation, and every existing qualification, hold, DNC and outreach gate is untouched.

**Confirmations.**
- *Halt*: the driver checks halt on every tick for already-owned work; it is not gated by admission or by `MAX_AUTONOMOUS_OBJECTIVES` (P6-10).
- *$2/day, $20/month*: enforced at two atomic layers, both under locks: `reserveGoogle` (Tenant 10 debit, `SPEND_LOCK_KEY`, now including in-flight debits in the monthly
  check) and the shared `reserveApiCall` (provider lock) which every runtime Places caller uses through `utils/placesApi.guardedPlacesCall`. Concurrency scenario added to
  `scoutResearchOnlyGrantPostgres`. Raw-URL Places calls exist only in operator scripts (`scripts/importAnchorCallList.js`, `scripts/marketBakeoff.js`), not in any runtime path.
- *Waits*: daily-ceiling wait = next UTC day derived from the day ledger; between-cycle wait = gap after the last finished cycle; release-gated and blocked objectives offer no wake of
  their own and are retried at the driver's durable verification-poll cadence (1h to 6h, attempt-bounded). Nothing is held in memory (P6-5, P6-10).
- *Quiesce before migration*: Levi clock via `SCOUT_LEVI_RESEARCH_ONLY_ENABLED` unset (restart of the one service; next fire Mon Dec 7 00:00 UTC); external `/cron/:agent`
  triggers by rotating/withholding `CRON_SECRET` use or disabling the Railway/n8n schedules; the new worker stays off by default. All are operator-approved steps in Gate 2.

## Independent review remediation (B1 / B2, Dec 2026)

**B1 — durable emergency halt.** `controlObjective` skips the progression/admission flag requirement for **`halt` only**. Tenant binding, the trusted
operator-allowlist authorization (default-deny), the idempotent durable `objective_halted` event and the root lock are unchanged; **resume and escalate still
require the flags**, so a halt can never be lifted, and nothing new can start, while they are off. The halt is then enforced in depth, each time from the
database and never from a caller snapshot: (1) the driver per tick (unchanged); (2) the runner re-reads the durable halt immediately before it runs a
cycle; (3) the cycle claim refuses a halted objective without consuming a cycle; (4) **every Google reservation** re-reads it under the root row lock
(`researchObjectiveBinding`). A halt records its event holding the root `FOR UPDATE`; a reservation holds the root `FOR SHARE`, so each reservation is ordered
wholly before the halt (already-authorized in-flight work: its ledger row is already written and stays counted, and its settlement still completes) or
sees the halt and is refused.

**B2 — hard cumulative caps.** The objective's $10 / 400-call limits are enforced inside the reservation transaction (`reserveGoogle`), under the Tenant 10
spend advisory lock that every ledger insert takes, so the check-then-insert cannot race. The cycle id is only a label: `obj:<root>:<n>` must be a canonical
lowercase UUID root that resolves, in the same transaction, to a **Tenant 10 objective-orchestration root**, not terminal, with a valid contract that lists
`google_places` with caps; the id is read from the locked cycle row, not from the in-memory claim. Any `obj:` id that fails is refused (fail closed); other
research-only cycle ids are untouched. Cumulative usage is every debit ever written for the root's cycles (reserved, settled or uncertain: debits are written
before the HTTP attempt and never refunded), so in-flight reservations always count, and each call counts as one call whatever its endpoint. The claim applies the
same check (and one search's worth of headroom) so no cycle is consumed for an unfundable, halted or unknown objective. The $2/day, $20/month, grant ceiling and
shared provider limits are unchanged and still apply on top. No schema change.

**Other.** The research contract allows **48** verification attempts (was 32), with the deadline and the 1h–6h cadence unchanged; this raises the shared
`MAX_POLL_ATTEMPTS` upper bound in `ObjectiveContract` from 32 to 48 (existing contracts remain valid). The runner now also treats a day already spent
provider-wide (shared metered Google total against the `api_spend_policies` daily limit, plus unlinked in-flight research debits) as a daily wait before
consuming a research cycle; the claim and the reservation meter remain authoritative.

**Remaining limitations.** Monthly-reset handling and crashed-cycle spacing are deferred. A halt recorded between a reservation's authorization and its HTTP
response cannot recall that one call. Runner `root_invalid` now requires a canonical lowercase UUID root id. The reservation-time binding queries the durable
task tables only for `obj:` cycle ids; if those tables are missing, such reservations fail closed (`reservation_unavailable`).

## Reading the objective budget

`node scripts/max-reliability/recover.cjs --tenant 10 --objective <root-uuid>` reads the graph, verifier evidence and budget
in one read-only PostgreSQL snapshot. It works with execution flags off. A debit committed after the snapshot appears on the next read.

Google debits replace the generic USD and call totals only for the two research predicates together, Scout alone,
exactly `deterministic_fixture` and `google_places`, and no additional action classes or provider policy entries.
For Tenant 10 objectives containing a research predicate, any other authority makes both totals unavailable.
Unrelated objectives retain their generic budget accounting.

For the approved research contract, `status.budget.usd` and `status.budget.calls` report `available`, `source` and `used` in place of
the generic `settled` and `reserved` fields. Each `scout_research_google_spend` debit for the root counts once against its
caps, including reserved, error and uncertain attempts. These totals measure cap consumption. They do not establish provider billing.
For example, 1,500,000 micros across 57 debits leaves `"8.5"` USD and `"343"` calls under a $10 and 400-call contract.

If accounting is unavailable, both dimensions report `available: false`, a `reason` and null `used`, `remaining` and `overrun`.
Check availability separately from `consistent`, which describes the snapshot, and `achieved`, which describes the objective outcome.
