# SPEC-OUTCOME-001 — Governed Operator Outcome Ingestion

Platform capability for authorized operators to report real-world prospect/customer outcomes conversationally (via a structured intent Max populates), then resolve, preview, confirm, and durably record them against the canonical commercial lifecycle.

**Not Penny-specific.** Penny Gate 006/007, Max, Scout, AO, attribution, and future revenue intelligence consume the resulting canonical records.

## Existing lifecycle reused (Gate 006 chain)

```
walkthrough_request (agent_actions)
  → prospect
  → lead_qualification_review (agent_actions)
  → opportunities
  → revenue_jobs
  → revenue_payments / revenue_outcomes
```

Mutations go through `services/revenueService.js` (idempotent ledger on `revenue_events`).

New table (confirmation ledger only — not a parallel CRM):

- `operator_outcome_receipts` — preview/confirm receipts + idempotency

## Platform lifecycle

`LEAD → QUALIFIED → QUOTED → BOOKED → COMPLETED → PAID`  
also `LOST | CANCELLED | NURTURE`

Mapped onto opportunity.stage + job.status + payments. Intermediate stages inferred from a later authoritative outcome are marked `DERIVED_FROM_CONFIRMED_OUTCOME`.

## Revenue semantics (distinct)

| Field | Meaning |
|---|---|
| quoted_value | Estimate / quote |
| booked_value | Scheduled/booked work value (≠ paid) |
| completed_value | Delivered work value (≠ paid) |
| collected_revenue | Cash collected (PAID) |

`ZERO != UNKNOWN`. Collected-revenue ROAS must not silently use booked value.

## Workflow

1. Parse/structure `OutcomeIntent`
2. Resolve entity → `RESOLVED | AMBIGUOUS | NOT_FOUND` (ambiguous/not-found never mutate)
3. Build proposed lifecycle mutation
4. Show preview
5. Operator confirms
6. Commit via revenueService
7. Return durable receipt

## Package

`packages/outcome-ingestion/`  
HTTP: `POST /api/v1/outcomes/preview`, `POST /api/v1/outcomes/confirm`  
Service: `services/operatorOutcomeIngestion.js`

## Tests

`npm run test:outcome-ingestion`
