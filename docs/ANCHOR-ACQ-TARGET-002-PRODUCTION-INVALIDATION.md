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

## After separate approval

1. In a single transaction take the same transaction-scoped advisory lock as allocation, `pg_advisory_xact_lock(hashtextextended('anchor_trigger_event_allocation:' || mission_id, 0))`. Select the exact four approved rows `FOR UPDATE` using ID, tenant, mission, targeting hash, origin cycle, source URL, `record_kind = 'delivered'` and `invalidated_at IS NULL`. Require exactly four matches with the approved evidence and row states.
2. On those same predicates, set `invalidated_at` and append the reason, approver reference, operator, timestamp and corrective PR identifier under an invalidation entry in `provenance`. Preserve the existing reason if present, evidence, key, record kind, origin cycle and existing provenance. Use `RETURNING` to capture the four updated rows. Verify that SAU 15 is still pending and that evidence, source IDs, cycle records, and spend receipts match the prior export. Roll back if any verification fails.
3. After commit, capture the read-only reconciliation report. Expect four invalidated rows from this cycle, zero valid deliveries from the five listed records and one pending. Recalculate mission-wide deficits from active durable deliveries, allowing for deliveries from other cycles. Check the approved mission and targeting hash, zero enrichment authorization, outbound disabled, and durable scheduling disabled. Save before and after reports alongside the approval. Any reversal requires separate approval and a review of current identity and category conflicts.
