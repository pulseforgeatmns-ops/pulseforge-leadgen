# SPEC-SCOUT-P0-FIELD-ADJUDICATION-004

This is an **AI-adjudicated** reference, not independent human review. The
review used the frozen publisher snapshots and the distinct Haiku labeler
output. It used no Scout predictions, authored benchmark answers, additional
model calls, live retrieval or production admission authority. The `p` and
`n` source IDs were treated as sampling slots, not answer labels.

## Immutable inputs and spending

- User's complete Termux archive SHA-256:
  `5de017ad3a1d4c1cc4b03c9828c84160ee04a96805e5ef7b167a6fb890d93ef7`.
- The exact `continued-labels.json` bytes from that archive are checked in as
  `packages/scout/research/fieldCorpus/adjudication/captured-haiku-labels.json`,
  SHA-256 `3f518df59aff9314db5a6f92f8d032b53e6d10776929ce4d7a623d6b43ed0ee7`.
  The captured model responses, p02 reconstruction, usage and reservation
  records were not edited.
- The original source manifest remains
  `463bb0ea06054906229f2ffd38aa8e7397d14f268b000a8f254a1e5fd7b4fe0f`.
  No source snapshot or retrieval metadata changed.
- The archive contains 24 unique source rows and reservation IDs. The 23
  continuation calls all settled, with zero uncertain outcomes or overruns.
  Continuation cost was `$0.131980`; p02 cost `$0.005124`; cumulative cost was
  `$0.137104` against the original `$1.25` ceiling.
- The adjudication ledger is
  `packages/scout/research/fieldCorpus/adjudication/adjudications.json`,
  SHA-256 `48d4b71a35bfc9d6d2e96ce6fd61d42988f7a32d6d8f14f3fc20a080d63a871b`.
  It retains each original proposal and verifier issue, the response hash,
  exact source quotations, corrected interpretation, final label and
  disposition. Corrected labels are separate from captured responses.
- The frozen reference is
  `packages/scout/research/fieldCorpus/adjudication/reference.json`,
  SHA-256 `8a1f333648b58422e0d964a5246976e0f830ffd072bc7fac2a1f8011acdeb01f`.

## Case decisions

The full ledger provides exact, unabridged source passages and the original
Haiku proposal for every row. The following summarizes the source-based
decision. **Supported** means an event is grounded; it does not authorize
prospect admission.

| Case | Source-based resolution | Final event / disposition |
| --- | --- | --- |
| p02 | Community center “is officially open Wednesday”; no exact date, operator or cleaning buyer. | Supported / hold |
| p04 | New Goffstown Aroma Joe’s is “owned and operated by longtime franchisees Rob and Tracy Hanson”; proposal's apostrophes and related quotes were not verbatim. | Supported / hold |
| p05 | QDOBA “officially opened Monday”; APR Islands Management owns and operates it. The proposed `2021-11-08` is unsupported by this snapshot. | Supported / hold, date null |
| p06 | Mesozoic is “ready to welcome the public for its soft opening this weekend”; exact date and buyer unknown. Flight Center is a former occupant, not a buyer. | Supported / hold |
| p08 | Campo Enoteca “has taken over that spot as of May, 2026”; no exact day or purchaser. | Supported / hold, date null |
| p10 | Afro Fusion Lounge “held its soft opening on Feb. 5, 2026”; Olive Grove Event Center is related host, not assumed buyer. | Supported / hold |
| n01 | Velcro is consolidating Manchester manufacturing into an existing Somersworth facility, with “no changes” yet; no target-area opening or turnover. | Irrelevant / reject |
| n02 | Vicor is acquiring a building in **Merrimack** and a separate property in **Hooksett** for planned fabs. These are two distinct, unoccupied expansion sites; the proposal's combined city is invalid. | Two supported planned-site observations / hold |
| n03 | Nongfu “abandoned efforts” for the Nashua bottling plant. | Unsupported local trigger / reject |
| n04 | DHS “will not move forward” with the Merrimack facility. | Unsupported trigger / reject |
| n06 | VCA hospital property sale and lease renewal; VCA is tenant and Hawthorne the buyer. This is not janitorial purchasing or an authorized opening. | Irrelevant / reject |
| n07 | IMS is explicitly “The tenant” taking a new lease at 12 Innovation Way; R.J. Kelly is landlord and Newmark broker. None is automatically the cleaning buyer. | Supported expansion / hold |
| n08 | Original label's source hash is wrong. The project converts the building into a “27-unit apartment complex”; Eastern Mechanical is a contractor, not the facility operator. | Residential control / reject |
| n09 | Manchester school board committee considered an actual custodial RFP on April 8, 2026. The board is the purchasing authority; Aramark is the current provider and recommended bidder. Final contract approval was pending. | Supported purchasing event / hold |
| n11 | Anheuser-Busch “will close” the Merrimack brewery. | Closure control / reject |
| n12 | Four proposals for school redevelopment favored multifamily housing; no selection or turnover and residential scope is excluded. | Residential planning control / reject |
| p03 | Hospital patient departure lounge opened, but healthcare is outside the authorized acquisition sectors. | Irrelevant / reject |
| p07 | Heav’nly Donuts is “getting ready to open” a Manchester location; no date or buyer established. | Supported announced opening / hold |
| p12 | Hospital retail pharmacy opened, but healthcare/pharmacy is outside the authorized sectors. | Irrelevant / reject |
| n05 | Hotel acquisition and planned improvements are real, but no active construction turnover or cleaning procurement is shown. | Ambiguous / hold |
| p01 | DEA federal laboratory opened; it is outside the target commercial sectors. | Irrelevant / reject |
| p09 | Infinity opened a remodeled Nashua FBO terminal; commercial-sector fit and purchaser are unresolved. | Supported opening / hold |
| n10 | EPA wastewater permit appeal concerns a public facility, with no authorized commercial cleaning trigger. | Irrelevant / reject |
| p11 | The magazine says its featured restaurants “opened over the past year.” Four cited establishments are in territory; Dover and Portsmouth entries are excluded. Mesozoic also appears in p06 and is not a new admission. | Supported multi-event page / hold |

There are **12 supported event pages and 12 negative or ambiguous controls**.
The source review produced that balance without using the original sampling
strata or Haiku's 21/3 split as labels. There are 16 page-level event mentions;
the repeated Mesozoic mention is not a second prospect. All 12 supported pages
remain held, 11 controls are rejected and one control is held as ambiguous.
No case is qualified or outreach-ready. The page-balance gate is met, so a
supplemental corpus is not required for that gate.

## Reference verifier and freeze procedure

`verifyCase` now accepts `eventDate: null` only for a supported **hold** with
`dateBasis: not_stated` and `sourceSufficient: false`. Any qualified label,
claimed exact date without a matching cited passage, or altered quote still
fails. The first-call recovery inspection retains its stricter historical
date diagnostic, so the original p02 evidence problem remains visible. No
Scout reading contract or production verifier changed.

From the repository root, check the input byte hash and freeze into a new
path. The ledger pins its own freeze timestamp, so identical inputs reproduce
the checked-in reference byte-for-byte:

```sh
printf '%s  %s\n' \
  3f518df59aff9314db5a6f92f8d032b53e6d10776929ce4d7a623d6b43ed0ee7 \
  packages/scout/research/fieldCorpus/adjudication/captured-haiku-labels.json | sha256sum -c -
node scripts/scoutFieldLabeling.js --freeze \
  --proposals packages/scout/research/fieldCorpus/adjudication/captured-haiku-labels.json \
  --adjudications packages/scout/research/fieldCorpus/adjudication/adjudications.json \
  --out /tmp/scout-field-reference-recheck.json
cmp packages/scout/research/fieldCorpus/adjudication/reference.json /tmp/scout-field-reference-recheck.json
sha256sum /tmp/scout-field-reference-recheck.json
```

The freeze verifies all final labels, exact source citations, the original
response hashes and issue records, the proposal file hash and case identity.
It records the balance; `loadReference` enforces the 12/12 gate. Freeze refuses
overwrite of the output path. An existing
`/tmp/scout-field-reference-recheck.json` must be removed or a fresh output
path selected; the checked-in reference is never overwritten.

## Remaining acceptance blockers

1. Scout's **fresh** held-out 24-page evaluation has not run. The reference
   was frozen without Scout predictions, and no field score or threshold pass
   is claimed. Its separate `$2.75` ceiling and 24-call preflight still need
   review and approval before any paid evaluation.
2. Only n09 has a source-identified cleaning purchasing body, and even that
   procurement was at recommendation stage. The reference has **zero qualified
   prospects**. It tests detection, attribution, holds and rejection; it
   cannot alone prove safe authority for new prospect admission. A separately
   collected and frozen buyer-confirmed corpus may be needed for that later
   decision, without changing these 24 sources or labels.
3. Unknown exact dates, uncertain sector fit and unknown cleaning purchasers
   remain explicit holds. Canonical qualification, identity, deduplication,
   territory and allocation remain required independently of this reference.

No paid calls, deployment, production grants, recurring research, outbound or
admission-authority promotion are part of this correction.
