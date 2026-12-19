# Tenant 10 queue recovery for #1072

## Successor windows

The standard transition preserves the deployed predecessor through its fifth Eastern weekday and reconciles all five receipts. The original two-assignment bootstrap has one explicit early closure option below. Every successor still requires five actual weekday receipts. Stop for any incomplete day, unresolved or halted claim, uncertain reservation, unexplained expenditure, missing handoff or changed identity. Preserve the original ledger. Never invoke a scheduler manually, manufacture a receipt or replay a candidate.

### Protected release

After separate release approval, merge the reviewed head through branch protection into `migration/render-current-main`. Wait for the push-triggered Full platform regression on the resulting SHA. Use only the standard Render production release gate on the exact green branch tip with Jacob's production review and deployment authorization. For the new deployment set `SCOUT_P0_QUEUE_ENABLED=false` and remove `SCOUT_P0_QUEUE_AUTHORITY` together. Leave all other controls unchanged. Confirm the live revision, database-backed health, restricted role, retired maintenance, original 20 unknown holds and definitive mailbox restriction. No migration, privilege, scheduler or worker change is needed.

In the Render Shell for `pulseforge-api-migration`, compare the release with the approved merge SHA. The following steps are for a future authorized release. Stop on any mismatch.

```bash
cd /app
sha="$RENDER_GIT_COMMIT"
node scripts/database/check-runtime.cjs pulseforge_production "$sha"
node scripts/anchorScoutScorecard.js --days 7
```

### Explicit early closure of the bootstrap

Only use this option if Jacob authorizes retiring the outstanding observation days. Deploy with both execution controls disabled as above. Check the old grant against the original approval and pass its authority digest as `previous`. Run the read-only preview in the restricted Render Shell.

```bash
printf '{"previousAuthority":"%s"}' "$previous" |
  node scripts/scoutQueueSuccessor.cjs plan-close "$sha"
```

Check the tenant, program, prior release and authority, two assigned dates, preserved receipts, headroom, original expiry, unobserved days and cutoff. The two original Hunter reservations must reconcile with the two zero-yield outcomes. No pending, missing, uncertain or foreign claim is allowed. The database clock must be past the last recorded slot and before the next observation opens. Never abandon a missed day. A preview cannot pause the program.

Only after Jacob approves this closure digest, with recovery still disabled, run the following once. Use the same predecessor authority and release.

```bash
printf '{"previousAuthority":"%s"}' "$previous" |
  node scripts/scoutQueueSuccessor.cjs apply-close "$sha" "$approved_closure_digest"
```

A successful transaction pauses the old shadow and appends one `scout_queue_abbreviated` receipt with `completed:false`. A paused program cannot run. It supplies evidence only for intake and transition. Confirm the exact entry in `queueClosures` on the scorecard. If any response is lost, inspect the program and closure receipt read-only and do not repeat the command. Never insert placeholder observations. Retain each actual execution, debit and decision. The approved successor transaction revokes the paused program and creates a separate disabled shadow. Never restore the original grant.

Choose the first five-weekday schedule that still allows all admissions and activation before it opens. For December 21–25, 2026, assign the three approved subjects in order on December 21–23 and observe December 24–25 only. Closing the bootstrap does not grant intake, admission, spend or execution authority. Preserve $0.049 in prior reservations. At most three additional Hunter and three additional Bouncer requests at the verified prices cost $0.0945. Reconfirm contracts through the last close and check shared limits before activating. Any unavailable or changed original blocks that cohort. No substitution or catch-up.

### New ordinary prospects

Use this step only after an authorized release and separate permission for intake. Keep the approved targeting, facility research setting, manager allowlist, global pauses and disabled recovery unchanged. Require either the completed five-day predecessor or the original bootstrap’s verified, paused early closure. A research record, queue entry, prior membership, identity conflict or historical restriction cannot be converted by changing the packet. This step is unnecessary for already eligible ordinary queue rows.

Jacob signs in directly at `/scout/queue-admission` as the allowlisted Tenant 10 manager and selects **New ordinary prospect**. Prepare one private JSON file per business. The example is intentionally incomplete.

```json
{
  "tenantId": "10", "previousAuthority": "<closed authority digest>",
  "company": {
    "name": "<official name>", "domain": "<official domain>",
    "location": "<street, approved city, NH ZIP>",
    "description": "<first-party description of operations>", "vertical": "<approved classification>"
  },
  "pages": [{
    "sourceRecordId": "<capture ID>", "sourceUrl": "<canonical public HTTPS page>",
    "capturedAt": "<UTC timestamp>", "snapshotSha256": "<exact UTF-8 SHA-256>",
    "statements": ["<exact qualifying statement>", "<different exact qualifying statement>"]
  }],
  "contact": null
}
```

Include one to four first-party pages under the capture rules below. Use exact statements from the supported first-party extractors. The name, address and description must appear on the originals. Verify that the operating premises belong to the organization and the work fits the approved market. A district headquarters alone does not establish an eligible school site. Never claim purchasing authority from a title.

Leave `contact` null unless a first-party directory card explicitly associates one named person, an eligible role and a direct on-domain email. For that case supply an object containing `name`, `title`, `email` and the same four capture fields as a page, with a unique capture ID and no statements array. A retained resolution still needs verification at authorized execution.

Choose **Review packet**. Check the displayed business, original pages, statements, contact if present, release, mission and prior authority. The plan is read-only. **Confirm intake** requires a fresh password confirmation bound to this exact plan. The server replays the originals, repeats the checks and commits one ordinary queue row and its intake receipt together. Save the returned `review` object unchanged for the next manifest. No admission, credit, approval for outreach or execution is created.

If the response is uncertain, stop. Inspect the existing `scout_ordinary_intake` event in a read-only transaction by Tenant 10, program and `payload->>'planHash'`. Compare the queue digest and capture metadata before proceeding. Do not resubmit an uncertain intake. Check cumulative headroom before selecting the ordered cohort. Never fill a missing slot by changing a historical hold.


### Immutable mission and review manifest

Use one to five eligible ordinary rows under the original approved targeting. Exclude previously attempted, previously decided, research-only, duplicated, suppressed, quarantined and disqualified records. The historical supplement and the original venue hold cannot be reused. For each new private 16-hex subject key, obtain its exact queue digest with `node scripts/scoutQueueAdmission.cjs --subject "$key"`. Keep records private.

Prepare `window.json` with the following fields. This incomplete example illustrates the format only. List reviews in execution order. Each needs the real queue classification, UTC verification time and original public first-party capture metadata. Include every retained statement exactly once using the Paige statement hash. Require at least two distinct sourced statements including substantive buyer evidence. Retain exact UTF-8 bytes, capture time and actual source-record identity. Do not create evidence or infer authority from a title. Replay requires public HTTPS on the official domain with no redirects, credentials, query, fragment or alternate port and at most 256 KiB per page.

```json
{
  "previousAuthority": "<closed predecessor authority digest>",
  "start": "<future Eastern weekday YYYY-MM-DD>",
  "reviews": [{
    "key": "<subject key>", "queueHash": "<queue digest>",
    "classification": "<exact queue vertical>", "verifiedAt": "<UTC instant>",
    "pages": [{
      "sourceSystem": "company_website", "sourceRecordId": "<original record ID>",
      "sourceUrl": "<original first-party URL>", "capturedAt": "<UTC instant>",
      "snapshotSha256": "<capture SHA-256>", "statements": ["<statement digest>", "<statement digest>"]
    }]
  }]
}
```

Plan in a read-only transaction after normal expiration or the explicit bootstrap closure. Confirm the previous authority, ordered subjects, five weekdays, opening, expiration, request headroom, maximum micros and mission digest with Jacob. The dates use the database clock and America/New_York time zone. The program and mission commit to the reviewed release, targeting, predecessor proof, historical receipts, all row and capture digests and the order.

```bash
node scripts/scoutQueueSuccessor.cjs plan-window "$sha" < window.json
```

Only after Jacob approves this exact mission, use the returned digest and unchanged manifest once. The command atomically retires the previous shadow and creates a zero-send shadow. It gives no admission or execution authority. On a lost response inspect the current program and transition receipt before taking any other action.

```bash
node scripts/scoutQueueSuccessor.cjs apply-window "$sha" "$approved_digest" < window.json
```

### Candidate admission

Before day one opens, Jacob signs into `/scout/queue-admission` as the sole allowlisted Tenant 10 manager with Anchor Cleaning selected. Choose each subject from the immutable manifest, preview the originals, check the exact statements, classification, scope, operation, release and expiration. Confirm each matching plan with a fresh password confirmation. The server replays the sources at approval and binds the stored evidence, governed decision and one-use approval receipt. Stop on any discrepancy. No administrator grant or additional reviewer is needed.

Keep recovery disabled. Run the read-only planner with **all** approved keys in order, one argument per key. For a Bash array named `ordered_keys` use the following command.

```bash
node scripts/scoutQueueRecoveryPlan.cjs --select "${ordered_keys[@]}"
```

Require every subject to be eligible with the full ordered proposal. A changed, absent, expired or revoked admission blocks execution. Archive the returned binding and ordered slots for Jacob's separate execution authorization. A mission digest or individual admission cannot stand in for the execution binding.

## Separate activation decision

Use the existing approved immutable mission process. The shadow program must point to the approved Tenant 10 source. Bind its exact validated targeting hash. In `structuredMission.triggerEventResearchBudget`, require `authorized=true`, `limits.contactEnrichment={hunter:1,prospeo:0,bouncer:1}`, `limits.cycleUsd=0.40`, `limits.google_places={text_search:0,place_details:0}`, and `limits.serpQueries=0`. Preserve existing deferral rules. If the prior-cycle condition is unmet, stop. No discovery to satisfy it. Never edit the approved source in place.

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

After Jacob separately approves the exact proposal, set `SCOUT_P0_QUEUE_AUTHORITY` to the exact proposal fields plus the approved release, business-day start, reference, internal handoff and two verified quotes. This illustrative template is intentionally invalid. Copy the exact one to five digests from the approved proposal in order, without padding. No request arguments can select work.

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

Reconfirm both contracts through the fifth close. The exact supported upper bounds in USD micros are 24500 for Hunter domain search and 7000 for Bouncer verification. Use actual verified references. Subtract all previous queue reservations and provider counts across authorities. Respect the shared provider policies as well. A retained eligible contact needs no new Hunter request. No request allowance renews with a mission change. An OK operation with a reservation and no estimated amount does not establish the settled invoice cost.

Dates for pricing are UTC timestamps ending in Z. The activation switch is `SCOUT_P0_QUEUE_ENABLED=true`. The existing scheduler checks once per minute. Observe five business days including start, 17:00–17:15 America/New_York, exclusive end. For N approved rows, assign exactly one to each of the first N weekdays in order. No catch-up, substitutions or retries. Subsequent weekdays produce one observation-only receipt each, with no claims, reservations or provider work. At most one Hunter domain search and one Bouncer verification per day and five each total. Prospeo is zero. Each request is capped at $0.20, each day at $0.40 and all windows combined at $2.00. A shorter list can consume at most $0.40 per approved slot. No other providers, account refill, preparation or sends. Verified contact promotion, canonical qualification, clean inventory admission, internal receipt and outcome commit together. No outbound items or setter work are created.

## Verification and rollback

```bash
cd /app && DOTENV_CONFIG_QUIET=true node scripts/anchorScoutScorecard.js --days 7
```

Check `queueClosures` separately for abbreviated predecessors. Unobserved dates never contribute to completion, exhaustion or replenishment. Check `queueRecovery` for the exact release, one claim per assigned slot, provider counts, reservations and handoff. Unassigned days show `observation_only` with reason `no_scheduled_candidate`. They do not create replenishment cycles, deficit coverage or exhaustion evidence. A missing day is a gap. A single slot cannot independently demonstrate multiple successful cycles. Reconcile `replenishmentDaily`, clean growth and holds daily per #1072. Require multiple qualifying autonomous cycles with internal handoff or independently documented legitimate approved-scope exhaustion. A spent allowance, missing slot, zero yield or unresolved receipt cannot establish exhaustion.

Stop immediately for scope drift, duplicate work, control failure, unexpected activity, unknown outcome, stale claim or unexpected expenditure. Disable the queue switch and remove the authority together via protected configuration. Keep the mission and provider restrictions closed. Reconcile all open claims and reserved or uncertain debits without replay, deletion, refund assumptions or release. If code rollback is required, use the established protected rollback to the previously verified revision with the same restricted database role. Verify health, controls and the unchanged historical holds. No database rollback, grant extension or automatic restart of this window.
