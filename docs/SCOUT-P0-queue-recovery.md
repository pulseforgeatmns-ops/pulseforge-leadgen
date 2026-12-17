# Tenant 10 queue recovery for #1072

## Protected release

Keep `SCOUT_P0_QUEUE_ENABLED` absent or `false` and `SCOUT_P0_QUEUE_AUTHORITY` absent. The initial release does not authorize calls. No DDL, grants, schema initialization, separate cron or new worker service is required. Existing queue rows, candidate decisions, spend events, verifier calls and outbound events carry the records. The runtime needs no delete on the queue.

Qualification PR #1335 is integrated. Merge the queue PR through the protected release branch only after approval. Require the push-triggered full regression on its actual release tip. Use the standard protected Render release only with deployment authorization. Confirm the exact release revision, restricted role, health, disabled controls and unchanged hold counts. The following inspection uses the deployed code only after a separately authorized release.

```bash
cd /app && DOTENV_CONFIG_QUIET=true node scripts/scoutQueueRecoveryPlan.cjs
```

The read-only planner counts independent passes after deduplication, reports holds and previews the first one to five fully eligible ordinary rows in queue ID order. No eligible row means no proposal. An unscoped preview never authorizes execution. Three December 16 research-only rows remain excluded.

## Source review and admission

First establish the final immutable mission and policy described below. Follow the [source replay and operator admission procedure](SCOUT-P0-queue-admission.md) on existing Tenant 10 inventory with the queue switch off. Each row must pass the existing source, targeting, qualification, ownership and suppression checks. The admission binds the mission, policy, evidence and protected release. Queue notes and public text matches alone confer no authority.

Before approval, use `--select` with one to five distinct, privately reviewed 16-hex subject keys to request an exact set. For example, this read-only preview selects a single ordinary warehouse row. It will not yield a proposal without its valid admission.

```bash
cd /app && DOTENV_CONFIG_QUIET=true node scripts/scoutQueueRecoveryPlan.cjs --select 54c984ddc08490e9
```

Each key must resolve uniquely. Requested sets are all-or-nothing. Confirm the canonical queue order and archive the exact proposal with Jacob’s separate execution approval. Each slot pins a queue snapshot and a durable admission. The activation binding includes the ordered slot list as well as the mission binding. Use the new planner's binding, never an old preview or the per-row subject binding. The scheduler rechecks the approved set at the first claim. It cannot fill vacancies from the rest of the inventory or adopt newly eligible candidates. Never edit an approved set.

## Separate activation decision

Use the existing approved immutable mission process. The shadow program must point to the approved Tenant 10 source. Bind its exact validated targeting hash. In `structuredMission.triggerEventResearchBudget`, require `authorized=true`, `limits.contactEnrichment={hunter:1,prospeo:0,bouncer:1}`, `limits.cycleUsd=0.40`, `limits.google_places={text_search:0,place_details:0}`, and `limits.serpQueries=0`. Preserve existing deferral rules. If the prior-cycle condition is unmet, stop. No discovery to satisfy it. The mission's current zero contact limits authorize no execution. Never edit the approved source in place.

Verify existing positive daily and monthly request headroom for both providers and the verified contractual upper bound for each exact operation, including credit multipliers. Keep lower existing limits. Each price must be positive, at most 200000 USD micros, include its reviewed reference and be valid through the window. No unknown, estimated-only or unverified price may be approved. Use the existing secret references for Hunter and Bouncer. Bouncer must already be enabled for verified use. Stop if any broader provider enablement would be required.

Retain these controls unchanged.

```text
PF_DB_RUNTIME_ROLE=pulseforge_runtime
PF_DISABLE_BACKGROUND_WORKERS=1
ANCHOR_RESEARCH_PROVIDERS_PAUSED=true
ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED=false
ANCHOR_EMAIL_RECOVERY_MAINTENANCE=false
ANCHOR_GOVERNED_PREPARATION_ENABLED=false
ANCHOR_GOVERNED_OUTBOUND_ENABLED=false
ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED=false
GOVERNED_OUTBOUND_EXECUTION_CLOCK_ENABLED=false
```

After independent authorization only, set `SCOUT_P0_QUEUE_AUTHORITY` to the exact proposal fields plus the approved release, business-day start, reference, internal handoff and two verified quotes. This illustrative template is intentionally invalid. Copy the exact one to five digests from the approved proposal in order, without padding. No request arguments can select work.

```json
{
  "tenantId":"10", "release":"<merged SHA>", "programId":"<program>", "missionId":"<mission>",
  "binding":"<binding>", "slots":["<first approved digest>","<second approved digest>"],
  "start":"<YYYY-MM-DD>", "approvalRef":"<approval>", "internalHandoff":true,
  "prices":{
    "hunter":{"maxMicros":null,"verified":false,"reference":"","verifiedAt":"","validUntil":""},
    "bouncer":{"maxMicros":null,"verified":false,"reference":"","verifiedAt":"","validUntil":""}
  }
}
```

Dates for pricing are UTC timestamps ending in Z. The activation switch is `SCOUT_P0_QUEUE_ENABLED=true`. The existing scheduler checks once per minute. Observe five business days including start, 17:00–17:15 America/New_York, exclusive end. For N approved rows, assign exactly one to each of the first N weekdays in order. No catch-up, substitutions or retries. Subsequent weekdays produce one observation-only receipt each, with no claims, reservations or provider work. At most one Hunter domain search and one Bouncer verification per day and five each total. Prospeo is zero. Each request is capped at $0.20, each day at $0.40 and the window at $2.00. A shorter list can consume at most $0.40 per approved slot. No other providers, account refill, preparation or sends. Verified contact promotion, canonical qualification, clean inventory admission, internal receipt and outcome commit together. No outbound items or setter work are created.

## Verification and rollback

```bash
cd /app && DOTENV_CONFIG_QUIET=true node scripts/anchorScoutScorecard.js --days 7
```

Check `queueRecovery` for the exact release, one claim per assigned slot, provider counts, reservations and handoff. Unassigned days show `observation_only` with reason `no_scheduled_candidate`. They do not create replenishment cycles, deficit coverage or exhaustion evidence. A missing day is a gap. A single slot cannot independently demonstrate multiple successful cycles. Reconcile `replenishmentDaily`, clean growth and holds daily per #1072. Require multiple qualifying autonomous cycles with internal handoff or independently documented legitimate approved-scope exhaustion. A spent allowance, missing slot, zero yield or unresolved receipt cannot establish exhaustion.

Stop immediately for scope drift, duplicate work, control failure, unexpected activity, unknown outcome, stale claim or unexpected expenditure. Disable the queue switch and remove the authority together via protected configuration. Keep the mission and provider restrictions closed. Reconcile all open claims and reserved or uncertain debits without replay, deletion, refund assumptions or release. If code rollback is required, use the established protected rollback to the previously verified revision with the same restricted database role. Verify health, controls and the unchanged historical holds. No database rollback, grant extension or automatic restart of this window.
