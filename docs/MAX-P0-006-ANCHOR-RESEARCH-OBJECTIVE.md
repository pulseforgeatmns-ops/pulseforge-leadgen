# MAX-P0-006 — Anchor Cleaning research objective (Gate 1 implementation)

First live objective: discover and independently verify **10 net-new, unique, in-area, research-qualified** Tenant 10 prospects. Research only:
no enrichment, no verification provider, no outbound, no change to any outreach hold, DNC or setter state. Default-off; nothing here runs unless an
operator starts it.

## What was added
| Piece | File |
|---|---|
| Platform-neutral revision (`RENDER_GIT_COMMIT` / `RAILWAY_GIT_COMMIT_SHA`): one valid 40-hex SHA; missing, invalid or conflicting identifiers refuse | `services/maxReliability/platformRevision.js`, used by `scoutResearchOnlyGrant.js` |
| Control authority fails closed: active Tenant 10 admin/manager **and** on `MAX_OBJECTIVE_AUTHORITY_USER_IDS` (one bad token voids the list). Same decision gates admission, halt, resume, escalate | `objectiveAdmissionAuthorization.js` |
| Verifier predicates `research_qualified_prospects_10` (observe) and `research_recommendation_recorded_10` (recommend); verification kind stays `discovery_evidence` (P0-005 kind list untouched) | `outcomeVerifiers/researchDiscovery.js`, catalog, composite, two closed reads |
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
4. **Effective daily spend is $2** (policy) although the grant allows $5; each Places text search reserves roughly $0.026 at its upper bound.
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
