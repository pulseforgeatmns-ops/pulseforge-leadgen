# Proposed Anchor qualification invalidation

**Status:** Prepared for review. No production query, research call or mutation was performed for this procedure. Apply only with separate operator approval.

| Scope | Expected value |
| --- | --- |
| Tenant | `10` |
| Origin cycle | `moc_10_d850222fe9659490` |
| Mission | `mission_anchor_trigger_events_d4485c27a777a54f886d` |
| Targeting hash | `12054f414cd97b4897a2aad1f45f2ae8d7fa93c59fac383b1d1517914a16ac26` |

The mission and hash come from the repository's research-budget authorization notes. Verify both against the active program and cycle receipt before preparing the write.

| Source to match by exact URL | Expected state | Proposed reason |
| --- | --- | --- |
| [Core Scientific expansion](https://investors.corescientific.com/news-events/press-releases/detail/107/core-scientific-announces-expansion-into-auburn-alabama-with-new-high-performance-computing-facility) | Delivered | `event_outside_service_territory`: the event is in Auburn, Alabama |
| [Auburn building inspector](https://www.auburnnh.gov/207/building-inspector) | Delivered | `generic_information_no_buyer_event`: department information lacks a buyer-specific permit, inspection or turnover |
| [The Lawson Group](https://thelawsongroup.com/health-safety-consulting/mold-testing-remediation-consulting/) | Delivered | `vendor_offering_no_buyer_event`: consulting service page |
| [Advanced Mold](https://www.advanced-mold-nh.com/mold-removal-auburn-nh-black-mold-remediation.html) | Delivered | `vendor_offering_no_buyer_event`: remediation service area page |
| [SAU 15](https://www.applitrack.com/sau15/onlineapp/default.aspx?category=maintenance%2fcustodial) | Inventory pending | Hold for a dated, facility-specific vacancy with evidence of an actual custodial staffing gap and in-territory performance |

## Before approval

1. Use a read-only transaction to select all rows from `anchor_trigger_event_records` for the four scope values above, including any invalidated rows. Export IDs, exact source URLs from `evidence.evidenceUrl`, organization keys, state, evidence, provenance, existing reason and timestamps. Export the matching Max control event and cycle-scoped spend receipt.
2. Match the four exact delivered URLs and the single exact pending URL to their row IDs. Stop if there is ambiguity, a state mismatch, or a mission, cycle or hash mismatch. Record the four approved IDs and reason codes, the approval reference, and the read-only export in the incident record.

Read-only export from the production shell (retain the unredacted result in the incident record, not in Git):

```sh
psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 <<'SQL'
BEGIN READ ONLY;
SELECT id, tenant_id, mission_id, targeting_hash, cycle_id, record_kind,
       organization_key, primary_trigger_category, evidence, provenance,
       reason, created_at, invalidated_at
FROM anchor_trigger_event_records
WHERE tenant_id='10'
  AND mission_id='mission_anchor_trigger_events_d4485c27a777a54f886d'
  AND targeting_hash='12054f414cd97b4897a2aad1f45f2ae8d7fa93c59fac383b1d1517914a16ac26'
ORDER BY created_at, id;
SELECT operation, count(*) AS calls,
       coalesce(sum(coalesce(estimated_usd, reserved_usd, 0)), 0) AS usd
FROM api_usage_events
WHERE tenant_id=10 AND mission_id='mission_anchor_trigger_events_d4485c27a777a54f886d'
  AND usage->>'budgetScope'='anchor_trigger_event_research'
  AND usage->>'cycleId'='moc_10_d850222fe9659490'
GROUP BY operation ORDER BY operation;
COMMIT;
SQL
```

## After separate approval

1. In a single transaction take the same transaction-scoped advisory lock as allocation, `pg_advisory_xact_lock(hashtextextended('anchor_trigger_event_allocation:' || mission_id, 0))`. Select the exact four approved rows `FOR UPDATE` using ID, tenant, mission, targeting hash, origin cycle, source URL, `record_kind = 'delivered'` and `invalidated_at IS NULL`. Require exactly four matches with the approved evidence and row states.
2. On those same predicates, set `invalidated_at` and append the reason, approver reference, operator, timestamp and corrective PR identifier under an invalidation entry in `provenance`. Preserve the existing reason if present, evidence, key, record kind, origin cycle and existing provenance. Use `RETURNING` to capture the four updated rows. Verify that SAU 15 is still pending and that evidence, source IDs, cycle records, and spend receipts match the prior export. Roll back if any verification fails.
3. After commit, capture the read-only reconciliation report. Expect four invalidated rows from this cycle, zero valid deliveries from the five listed records and one pending. Recalculate mission-wide deficits from active durable deliveries, allowing for deliveries from other cycles. Check the approved mission and targeting hash, zero enrichment authorization, outbound disabled, and durable scheduling disabled. Save before and after reports alongside the approval. Any reversal requires separate approval and a review of current identity and category conflicts.

The five category targets are 8 purchasing, 7 opening, 5 regulatory, 5 construction and 5 hiring. Recompute each deficit as `greatest(target - active_delivered_count, 0)` for this tenant, mission and targeting hash. Exclude invalidated rows and all `inventory_pending` rows. Count a canonical organization once; stop if any active delivered rows share an organization key. The total outstanding count is the sum of those five deficits. Never subtract the number of newly rejected records from a prior reported deficit: rebuild from the durable ledger after the transaction commits.

## Bounded production acceptance, after deployment approval

Run from the deployed application shell. Save each JSON receipt. The dispatch is one synchronous tenant-10 cycle; it does not resume the recurring Max heartbeat.

```sh
cd /opt/render/project/src
node scripts/anchorTriggerEventProductionPreflight.cjs
node scripts/anchorTriggerEventBoundedDispatch.cjs
node scripts/anchorTriggerEventReconciliation.cjs --cycle-id ACTUAL_CYCLE_ID_FROM_DISPATCH
```

Require the preflight to report `ready=true`, shadow mode, the exact mission and targeting hash, a $2 cycle ceiling, at most eight shared SerpAPI queries, zero Hunter/Prospeo/Bouncer authorization, disabled sending and durable scheduling. Stop on any blocker. In the cycle receipt require Max-to-Scout delegation and actual trigger research provider calls, no enrichment calls or send attempts, and source-grounded qualified buyers; a zero-buyer cycle is a valid observation but does not establish production acceptance. In reconciliation compare the cycle-scoped spend receipt, active delivered identities, pending inventory and five category deficits to the prior snapshot. Do not run another cycle as an automatic retry.
