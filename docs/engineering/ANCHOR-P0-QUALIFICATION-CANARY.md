# Anchor qualification-to-execution canary

Target: tenant 10, operator 33, program `outbound_76ed1369de56359cf12f014f`, frozen envelope `daily_b51c0d20fe5d8403be323b47f86f72f0`.

This procedure runs in the deployed Render application shell after this change is deployed. It never authorizes sending. Keep `ANCHOR_GOVERNED_OUTBOUND_ENABLED=false` and the program in `shadow` throughout review and supersession. Retain recovery retirement and the historical quarantine.

## Review current frozen candidate

```sh
cd /opt/render/project/src
node scripts/engineering/replacementCanaryReviewOrchestrator.cjs \
  --confirm-production \
  --program-id=outbound_76ed1369de56359cf12f014f \
  --envelope-id=daily_b51c0d20fe5d8403be323b47f86f72f0 \
  --review-current
```

Require `review.ok=false` for the rejected office-interiors candidate and `sendingAuthorized=false`. Confirm its latest decision is `reject` with hash `3c26ad2358aa47831ad49c9ba89d6f17356cefdbdb6e2becb81a6226b8439381`. A different result requires investigation before mutation.

The review uses the exact program and envelope IDs and checks prospect/company/email binding, latest qualification, sourced buyer evidence, Paige copy, fresh Bouncer evidence, and canonical sender resolution. A missing or deferred decision is not approval.

## Supersede only after operator approval

The frozen envelope cannot be edited in place: item snapshots and manifest hashes are bound to later execution approval. The canonical supersession function requires an unapproved frozen envelope with every item still pending and no attempted item. It preserves the rejected manifest and audit event.

```sh
node scripts/engineering/replacementCanaryReviewOrchestrator.cjs \
  --confirm-production \
  --program-id=outbound_76ed1369de56359cf12f014f \
  --envelope-id=daily_b51c0d20fe5d8403be323b47f86f72f0 \
  --supersede-current \
  --approval-ref=OPERATOR_APPROVAL_REFERENCE
```

Use the actual reviewed approval reference. The command verifies operator 33 and returns `sendingAuthorized=false`. Do not reuse a fabricated or generic approval reference.

## Qualify a replacement

The returned production inventory had zero latest `pursue` decisions. Inspect existing CRM evidence without creating a decision or claiming buyer intent:

```sh
psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 <<'SQL'
BEGIN READ ONLY;
SELECT c.id AS company_id,p.id AS prospect_id,c.name,
       to_jsonb(p)->>'job_title' AS job_title,
       to_jsonb(p)->'acquisition_metadata'->'evidence' AS evidence,
       to_jsonb(p)->'acquisition_metadata'->>'targetingRationale' AS rationale
FROM prospects p JOIN companies c ON c.id=p.company_id AND c.client_id=p.client_id
WHERE p.client_id=10 AND p.do_not_contact IS FALSE
  AND to_jsonb(p)->'acquisition_metadata'->'evidence' IS NOT NULL
ORDER BY p.icp_score DESC NULLS LAST,p.id LIMIT 100;
COMMIT;
SQL
```

These rows are leads for review, not qualified candidates. The governed daily mission must re-enter Scout, Max, Paige and Emmett. Max persists a `pursue` only when the candidate has substantive, sourced facility-buyer evidence and a supported rationale; freeze and dispatch independently recheck it. No candidate may be manually inserted into the envelope.

A superseded envelope permits a same-day replacement only if a **new canonical prepared mission** and qualified artifact revision are available. The existing ready daily mission can still carry the rejected candidate. Do not edit that mission, reset preparation, or force a same-day replacement. If the canonical path cannot produce a fresh revision, retry normal shadow preparation on the next New York business day within the grant window:

```sh
node scripts/anchorDailyOutbound.js poll
node scripts/anchorDailyOutbound.js tick --confirm bounded-anchor-execution
node scripts/anchorDailyOutbound.js status
```

Require exactly one new frozen envelope with one `pending` item, `qualificationDisposition=pursue`, a matching latest `qualificationRecordHash`, consistent candidate/company/prospect IDs, fresh email verification, canonical sender, safe Paige copy and zero provider attempts. If no such item exists, stop; another candidate or evidence review is required. Do not change daily or total caps.

Live-send activation requires separate operator approval of the exact recipient and message. No command in this procedure changes mode to `active`, turns on the outbound flag, or sends email.

## December 7 producer and authority checks

Max cycle `moc_10_ee3a692e4335cbee` reported 91 queue rows eligible *by enrichment age and vertical*, but `enrichmentConsidered=0`. Eligibility is not provider authority. The trigger-event ramp skips contact enrichment when the mission budget has all Hunter, Prospeo, and Bouncer caps at zero, or while `deferContactEnrichment` applies before a prior trigger-event cycle. Inspect the frozen mission budget before attributing the zero to a queue selector defect. Do not raise caps or reset attempt clocks as a canary repair.

`cleanInventory=1` is the legacy CRM contact inventory count before canonical facility-buyer qualification. The existing frozen pending item can account for `pendingPrepared=1`; neither counter establishes an executable qualified item. `netNewQualified=3` comes from three `retainedForResearch` rows, while `newQueueAdmissions=0`, `newPromotions=0`, `netNewCleanInventory=0`, and latest canonical pursue decisions were zero. Those three are evidence work, not qualified contacts. The three website investigations returned zero supported buyer evidence and zero classification admissions. Treat `evidence_progress` as process activity, not acquisition yield.

The Max refill planner requires an active-mode grant. A valid shadow grant may still prepare a frozen envelope through the daily tick. A shadow cycle now reports `shadow_refill_not_authorized` instead of the ambiguous `grant_inactive`; this is a reporting correction and grants no extra authority. The current pending item also already covers the one-item cap. Review and supersede the rejected envelope under the procedure above before seeking a replacement.

Read-only Render shell checks for exact budget and latest canonical decisions:

```sh
psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 <<'SQL'
BEGIN READ ONLY;
SELECT id, COALESCE(payload->'structuredMission'->'triggerEventResearchBudget',
                    payload->'triggerEventResearchBudget') AS trigger_event_research_budget
FROM acquisition_missions
WHERE tenant_id='10' AND id='mission_anchor_trigger_events_d4485c27a777a54f886d';
WITH latest AS (
  SELECT DISTINCT ON (candidate_id) candidate_id, prospect_id, company_id,
         disposition, record_hash, decided_at, record
  FROM acquisition_candidate_decisions
  WHERE tenant_id='10'
  ORDER BY candidate_id, decided_at DESC, id DESC
)
SELECT candidate_id, prospect_id, company_id, disposition, record_hash,
       decided_at, record->'evidence' AS evidence
FROM latest
WHERE disposition='pursue'
ORDER BY decided_at DESC;
COMMIT;
SQL
```

If the pursue query remains empty, the replacement is blocked. Inspect the 91 eligible queue rows through existing Scout diagnostics and continue only authorized research on CRM contacts with real facility-buyer evidence. A future cycle must show a canonical `pursue` decision tied to the same prospect and company, a verified contact, Paige copy, and one new pending frozen item. Zero provider sends in shadow mode remains mandatory.
