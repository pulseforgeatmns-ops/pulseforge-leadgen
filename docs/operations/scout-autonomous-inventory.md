# Scout autonomous internal inventory

The Scout autonomous scheduler serves Anchor Cleaning, tenant 10. Each approved lease covers five weekdays in the 17:00–17:15 America/New_York window. One authenticated approval covers a bounded mission, ordered city/vertical search sectors, provider prices, request ceilings and dollar ceilings. The scheduler selects candidates from discovery results. Every candidate still needs independently replayed first-party evidence, an ordinary qualification decision, a clean identity, a verified contact and atomic internal handoff.

## Production approval and activation

1. Review and merge the exact engineering PR through branch protection. Run the full platform regression on the merge SHA. Separately authorize and approve the standard protected Render release with `SCOUT_P0_AUTONOMOUS_ENABLED=false`, `SCOUT_P0_AUTONOMOUS_AUTHORITY` absent, `SCOUT_P0_QUEUE_ENABLED=false` and `SCOUT_P0_QUEUE_AUTHORITY` absent. Keep the historical programs, receipts and holds intact. Confirm database-backed health, the exact release, restricted runtime and the existing containment controls.
2. Use Jacob's authenticated Tenant 10 manager session on the application origin. Preview `POST /api/v1/scout/queue-admission/autonomous-plan` with `{"input": policy}`. Use the exact immutable Tenant 10 parent with approved targeting. The preview verifies the tenant, mission and unchanged targeting, validates city/vertical sectors, and returns the authority ID, program ID, dated lease, reviewed prices and plan hash. Select the future start as part of approval.
3. Use the existing password confirmation endpoint `POST /api/v1/scout/queue-admission/confirm` with the preview's `operation` as the purpose, the returned `planHash`, and the manager's password. The base purpose is `scout_autonomous_approve`. A policy with supplemental requests requires `scout_autonomous_successor_approve`. Submit `{"input": policy, "planHash": "<exact preview hash>"}` to `POST /api/v1/scout/queue-admission/autonomous-approve` once. A successful receipt creates a dedicated shadow mission and program. If the result is uncertain, reconcile the durable `scout_autonomous_approved` receipt before doing anything else.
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

## Five-weekday successor validation

For five independent attempts, use up to five Places searches, five Hunter lookups and five Bouncer verifications. There is at most one search, lookup and verification per scheduled day. The scheduler uses buffered results before buying another first page. Its first-party review examines up to five distinct candidates per day and advances at most one through contact resolution. At the upper bounds above, the proposed mission reserves up to $0.0715 per day and $0.3575 in total. A five-attempt mission can withstand up to three routine contact or verification misses and still produce two successful cycles if suitable candidates are available. Fewer qualifying companies or a systemic hold can reduce that result.

After reconciling a ledger with three Hunter and one Bouncer requests, replace the example `limits` with the following and add `successorBudget` to the policy. Use a distinct operator approval reference.

```json
{
  "limits": {"google_places": 5, "hunter": 5, "bouncer": 5, "dailyMicros": 71500, "maxMicros": 357500},
  "successorBudget": {
    "approvalRef": "<separate successor spending approval reference>",
    "extraLifetimeRequests": {"hunter": 3, "bouncer": 1}
  }
}
```

The preview signs the current combined reservation amounts and request counts into the approval. If the ledger changes before approval, obtain a fresh preview and confirmation. The extension can serve only its approved mission, date range and release. It permits ceilings of at most eight lifetime Hunter and six lifetime Bouncer calls, including existing queue and autonomous reservations. The normal five-request ceilings, combined $2 lifetime cap, and shared provider request and dollar policies still apply. Subsequent missions count every previous request against their applicable ceilings. A reused successor approval reference is rejected and pending or uncertain accounting fails closed. Reservations above the base ceiling have a `successorBudgetRef` in their existing usage record.

Under the approved Anchor targeting hash, an initial set is Manchester manufacturing, Nashua manufacturing, Londonderry warehousing, Merrimack warehousing and Bedford commercial offices. The preview reports sectors whose normalized Text Search already incurred a Tenant 10 request. The scheduler skips those terms without buying them again. Skipped historical coverage is incomplete unless the current mission has its own durable results. Choose unused sectors within the immutable parent's approved scope.

All three shared provider rows must be unpaused and have positive daily and monthly request limits before the mission can be approved or claim a day. Use the existing governed spend-policy approval if those fields are missing. Retain the provider dollar limits and recheck shared headroom, the Places project quota and the live Hunter and Bouncer balances and contractual unit rates through expiration before seeking activation. Production readiness also requires verifying health, runtime role and containment after the protected disabled release.
