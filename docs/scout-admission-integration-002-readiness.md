# SPEC-SCOUT-P0-ADMISSION-INTEGRATION-002 readiness

Baseline: merge commit `9d68207ef123cbc7a86f4a1a78a176591c939f14` (#1290).

The Anthropic Evidence Reader now uses the same shallow wire schema as the
successful isolated evaluation. Its response is normalized to the unchanged
canonical reading, then strictly validated and source verified. A provider
response has one dispatch and no SDK retries. No live provider client, model
grant, scheduler, or new execution route is installed.

The existing owned Scout research cycle can run one additional journalled
admission stage when supplied the claimed research mission source. That stage
rechecks the durable grant/cycle lease, owned task and source revision; validates
the reading against retrieved source bytes and receipt; then calls the existing
`processTriggerEventResearchCycle` qualification and allocation transaction.
Research-only records use `inventory_pending` with `researchOnly` provenance.
They are never reported as delivered, cannot promote automatically, and dedupe
by organization across cycles under the canonical mission lock. Max receives
research-qualified, rejected, duplicate and source-refusal dispositions.

## Test evidence

- Scout intelligence unit suite: 112 passed, 0 failed, 0 skipped.
- Full governed research-only PostgreSQL suite on disposable PostgreSQL 17:
  55 passed, 0 failed, 0 skipped. The new Max entrypoint cases cover two cycles,
  compact provider mock, source receipt hash, one qualified research hold, one
  canonical rejection, second-cycle duplicate and changed search order, shared
  objective budget, cross-tenant disposition isolation, uncertain Evidence
  Reader response charged once with no replay dispatch, and report publication
  recovery without new admission or provider dispatch.
- Canonical allocation PostgreSQL tests: 9 passed, 0 failed, 0 skipped.
- No paid or outbound calls. Docker test container had `--network none`.

## Remaining gates

1. Production still selects the durable blocked disposition because the model
   provider grant and activation flags remain absent. A separately approved
   grant and an injected real source/transport composition are required before
   a production pilot. Four planner calls remain a call cap, not spending
   authority.
2. Research held rows are scoped to the canonical trigger ledger and dedupe
   across these cycles. Before promotion, establish cross-channel identity
   against CRM, enrichment queue and research candidate ledger, and confirm
   purchasing responsibility. No held row is outreach-ready.
3. The independently labelled, frozen genuine-source corpus and unchanged
   held-out acceptance thresholds remain outstanding. The authored 41-page
   pass does not establish field-source admission quality.
4. The default production source investigation still runs its deterministic
   path; this integration is reached only through the existing Max-owned task
   with an explicitly supplied research source and governed provider ports.
   No recurring production composition is enabled by this PR.
