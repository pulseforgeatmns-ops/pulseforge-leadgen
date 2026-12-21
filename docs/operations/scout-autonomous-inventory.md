# Scout autonomous internal inventory

The Scout autonomous scheduler serves Anchor Cleaning, tenant 10. Each approved lease covers five weekdays in the 17:00–17:15 America/New_York window. One authenticated approval covers a bounded mission, ordered city/vertical search sectors, provider prices, request ceilings and dollar ceilings. The scheduler selects candidates from discovery results. Every candidate still needs independently replayed first-party evidence, an ordinary qualification decision, a clean identity, a verified contact and atomic internal handoff.

## Production approval and activation

1. Review and merge the exact engineering PR through branch protection. Run the full platform regression on the merge SHA. Separately authorize and approve the standard protected Render release with `SCOUT_P0_AUTONOMOUS_ENABLED=false`, `SCOUT_P0_AUTONOMOUS_AUTHORITY` absent, `SCOUT_P0_QUEUE_ENABLED=false` and `SCOUT_P0_QUEUE_AUTHORITY` absent. Keep the historical programs, receipts and holds intact. Confirm database-backed health, the exact release, restricted runtime and the existing containment controls.
2. Use Jacob's authenticated Tenant 10 manager session on the application origin. Preview `POST /api/v1/scout/queue-admission/autonomous-plan` with `{"input": policy}`. Use the exact immutable Tenant 10 parent with approved targeting. The preview verifies the tenant, mission and unchanged targeting, validates city/vertical sectors, and returns the authority ID, program ID, dated lease, reviewed prices and plan hash. Select the future start as part of approval.
3. Use the existing password confirmation endpoint `POST /api/v1/scout/queue-admission/confirm` with purpose `scout_autonomous_approve` and the returned `planHash`. Submit `{"input": policy, "planHash": "<exact preview hash>"}` to `POST /api/v1/scout/queue-admission/autonomous-approve` once. A successful receipt creates a dedicated shadow mission and program. If the result is uncertain, reconcile the durable `scout_autonomous_approved` receipt before doing anything else.
4. With distinct approval for autonomous execution, set `SCOUT_P0_AUTONOMOUS_ENABLED=true` and set `SCOUT_P0_AUTONOMOUS_AUTHORITY` to exactly the committed 64-character authority ID. Use the protected release workflow on the same SHA pinned by the approval. Retain the legacy queue settings from step 1 and all global provider, background-worker, Max, Emmett and outbound controls. The scheduler rechecks the approved release, tenant, operator, source digest, shadow program, time, reservation balances and containment at every effect boundary.
5. Use the `autonomousRecovery` section of `node scripts/anchorScoutScorecard.js --days 7` and reconcile successful company, prospect, decision, promotion, handoff and outcome rows within one transaction. Compare claim and ledger fences, provider counts, reserved amounts and outbound counts. The approved pathway has zero outbound creation and zero delivery. Both successful production cycles and the existing acceptance requirements still need verification for Scout #1072.

For revocation, use `autonomous-revoke-plan` and then `autonomous-revoke` on the same authenticated route, with input `{"authorityId":"<exact ID>"}` and the plan hash. The confirmation purpose is `scout_autonomous_revoke`. A revocation adds a receipt and leaves all prior records intact. A missing outcome, provider uncertainty or a halted outcome blocks subsequent autonomous cycles for separate investigation.

## Minimum budget for two qualifying cycles

One Places Text Search page can provide two eligible candidates for separate scheduled days. At the current modeled upper bounds a minimal policy uses **one Google Places search at $0.0400, two Hunter requests at $0.0245 each and two Bouncer verifications at $0.0070 each**. The additional authorization is **$0.1030 total and $0.0715 per day**. This assumes both paid lookups resolve a compliant contact and both verifications pass. The PR's isolated progression scenario also consumes one unresolved Hunter lookup and uses $0.1275. That scenario needs three Hunter requests. The last verified production ledger had two of the existing five lifetime Hunter requests and four lifetime Bouncer verifications available. Revalidate contractual prices and both cumulative and shared balances separately before approving execution. Reservations are distinct from invoices.

The approval input uses this shape. Set the approval reference, the immutable parent and window dates from the reviewed production plan. Each price reference must attest to an upper bound through lease expiry.

```json
{
  "tenantId": "10",
  "parentMissionId": "<immutable approved Anchor mission ID>",
  "start": "<YYYY-MM-DD weekday>",
  "approvalRef": "<operator approval reference>",
  "sectors": [{"city": "Manchester", "vertical": "manufacturer"}],
  "limits": {"google_places": 1, "hunter": 2, "bouncer": 2, "dailyMicros": 71500, "maxMicros": 103000},
  "prices": {
    "google_places": {"maxMicros": 40000, "reference": "<quote reference>", "verifiedAt": "<timestamp>", "validUntil": "<timestamp>"},
    "hunter": {"maxMicros": 24500, "reference": "<quote reference>", "verifiedAt": "<timestamp>", "validUntil": "<timestamp>"},
    "bouncer": {"maxMicros": 7000, "reference": "<quote reference>", "verifiedAt": "<timestamp>", "validUntil": "<timestamp>"}
  }
}
```

Each selected sector uses one approved first page. The scheduler records a continuation token's presence as incomplete coverage. It reports scope exhaustion only when each approved sector returned a terminal page, the resulting identities were processed or excluded, and the lease did not leave identities blocked by cost. A continuation page or wider targeting needs a newly approved acquisition policy. Search responses can rediscover a company, while the durable place, domain, name and premises claims block repeat candidate research and contact purchases.
