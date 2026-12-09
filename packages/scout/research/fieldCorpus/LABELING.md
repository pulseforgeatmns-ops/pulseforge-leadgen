# Field reference: independent AI-assisted labeling

Status: **unlabeled; no frozen reference; no paid calls authorized**.

The 24 original publisher snapshots and manifest remain fixed at SHA-256
`463bb0ea06054906229f2ffd38aa8e7397d14f268b000a8f254a1e5fd7b4fe0f`.
The `p`/`n` slot and source-search query are sampling metadata, never labels.
No Scout prediction, authored benchmark result, or implementation-specific
expected answer is included in the independent label prompt. The labeler sees
one immutable extracted source, its URL and hash, and the acquisition mission.
Its distinct model is `claude-haiku-4-5`, prompt `field-independent-label-v1`.

## Workflow

1. Review the separate labeler no-call preflight with
   `node scripts/scoutFieldLabeling.js --plan`. The 24-call worst-case
   reservation is `$0.91581`; the proposed hard cap is `$1.25`. The Scout
   Sonnet evaluation retains its separate `$2.75` cap and 24 calls. Neither
   paid run is authorized by this PR.
2. After **separate approval of the labeling budget**, run the guarded label
   command with the dedicated `SCOUT_LABEL_ANTHROPIC_API_KEY`, a fresh output
   path, `--confirm-paid --max-usd 1.25 --max-calls 24` and
   `--approved-manifest-sha256`. Every attempt is reserved before dispatch,
   settled on response or kept at full reservation if uncertain. Retries and
   automatic resume are disabled. The artifact records raw response, model,
   prompt version, source hash, confidence, usage, reservation and diagnostics.
3. For each proposal, inspect `evidenceIssues`. `verifyCase` checks the source
   hash, exact quotation membership, cited organization, facility and city,
   territory, date in a cited passage, and any claimed cleaning buyer evidence.
   It flags contradiction language and refuses qualified status when buyer or
   source support is missing. These checks make no model calls. Semantic
   relationships between passages still require explicit adjudication.
4. Fill `adjudication.template.json` separately from Scout output. Every
   case needs a resolution (`accept`, `correct`, `unresolved`), rationale,
   source hash and final label when corrected or unresolved. An unresolved
   decision must be held. Correct discrepancies only from source evidence;
   never fill a gap from another model's prediction. No favorable label is
   forced to satisfy a target balance.
5. Run `node scripts/scoutFieldLabeling.js --freeze --proposals PATH
   --adjudications PATH --out NEW_REFERENCE_PATH`. The freeze validates all
   24 cases again and writes an immutable `AI-adjudicated` reference with the
   proposal and adjudication hashes. Record the reference SHA-256 before
   Scout's separately approved evaluation. The evaluator requires that hash.

The reference reports the count of supported event pages and negative or
ambiguous controls. If it is below 12 of either, document the shortfall and
propose a separately collected, hash-frozen supplemental corpus. Do not
replace these 24 sources or manipulate labels. The Scout evaluator refuses an
unbalanced reference even though freeze preserves it for the shortfall record.

## Mission and evidence rules

The authorized cities are Manchester, Bedford, Londonderry, Hooksett,
Auburn, Goffstown, Nashua and Merrimack, NH. Relevant sectors are managed
schools/campuses, commercial property/offices, manufacturing/warehouses/
distribution, dealerships and restaurant front-of-house. Residential
brokerage, short-term rentals and kitchen exhaust work are excluded.
Supported triggers include opening/expansion, regulatory/compliance,
construction turnover/occupancy, custodial hiring shortage and active
janitorial purchasing/renewal.

Record event, organization, facility, city, date, source sufficiency, exact
quotes, related parties, operator/tenant/landlord/contractor/property-manager/
parent role, and cleaning purchasing responsibility. A facility operator is
not automatically the cleaning buyer. Cleaning bundled in a lease is a hold.
A supported event with unresolved purchasing responsibility remains an event
positive and a commercial hold. Qualified, hold, reject, duplicate and source
insufficiency are separate canonical dispositions. Duplicate requires actual
identity evidence, not a guess from the page.

The resulting reference is **AI-adjudicated**, never independently human
reviewed. No label or field performance result exists until the approved
labeling pass and adjudication complete.

## First-call served-model recovery

The first live labeling attempt spent `$0.005124` and was saved in
`/tmp/scout-field-labels.json` before the alias check aborted. Preserve that
file unchanged. A dated served model such as
`claude-haiku-4-5-20251001` is now accepted only when its date is valid and
the requested family is exactly `claude-haiku-4-5`.

Inspect the original artifact without a credential or provider call:

```sh
cd /app && node scripts/scoutFieldLabeling.js --inspect-recovery \
  --artifact /tmp/scout-field-labels.json
```

Inspection verifies the corpus/first-page hashes, request plan, one settled
attempt, zero uncertain attempts, the `$0.005124` charge against recorded
usage, model family, parseable response and source identity. It reports
evidence issues without treating the model label as truth. The saved p02
response is one fenced JSON object; its opening claim has `eventDate: null`.
The importer preserves that null and marks the row `needs_adjudication`.
It cannot be accepted into the frozen reference until source evidence
resolves the date or the case is held as unresolved. If inspection
fails, stop: the first response has not been proven reusable and this
continuation must not dispatch. Preserve the original artifact for loss
adjudication and plan a separately guarded run within the same remaining
authorization.

After the corrected code is available **and the inspect command reports
`recoverable: true`**, the bounded continuation is:

```sh
cd /app && test -n "${SCOUT_LABEL_ANTHROPIC_API_KEY:-}" && \
node scripts/scoutFieldLabeling.js --continue \
  --artifact /tmp/scout-field-labels.json \
  --approved-manifest-sha256 463bb0ea06054906229f2ffd38aa8e7397d14f268b000a8f254a1e5fd7b4fe0f \
  --max-usd 1.244876 --max-calls 23 --confirm-paid \
  --out /tmp/scout-field-labels-continued.json
```

This command is for review; it is not run by this PR. It creates a new file,
copies the validated first response, skips the first source, reserves and
dispatches at most 23 further calls with no retries or automatic resume.
The combined maximum remains `$1.25`. Repeating the command fails because
the new output path already exists. No command overwrites the original file.
