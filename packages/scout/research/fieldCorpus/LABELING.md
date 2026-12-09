# Field reference: independent AI-assisted labeling

Status: **24 Haiku responses captured; AI-adjudicated reference frozen** at
SHA-256 `8a1f333648b58422e0d964a5246976e0f830ffd072bc7fac2a1f8011acdeb01f`.
See `docs/scout-field-adjudication-004.md` for the case ledger and unresolved
field-acceptance gates. Scout's separate held-out evaluation has not run.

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
reviewed. Labeling and adjudication are complete; no held-out Scout field
performance result exists yet.

## First-call transcript recovery

The original `/tmp/scout-field-labels.json` was lost on Render redeployment.
Do not use the old container-local continuation command. The complete terminal
transcript contains two identical copies of the first artifact. The current
reconstruction and durable-storage procedure is documented in
`docs/scout-label-recovery-003.md`.

The response remains an unvalidated p02 proposal with `eventDate: null`,
unresolved cleaning purchaser and a canonical hold. The original `$0.005124`
charge leaves `$1.244876` and 23 calls under the same `$1.25` authorization.
The CLI refuses a fresh 24-call paid run on this corpus.
