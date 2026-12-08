# Scout Evidence Recovery 001: offline replay

The attached 41-reading live result is preserved byte-for-byte at
`packages/scout/research/eval/fixtures/scout-live-evaluation.json` (SHA-256
`381a2f8039ab73252576dbcdcf56a9d9dfc8f73b1a1854f39078da8fe038b45c`).
`node scripts/scoutEvidenceReaderReplay.js packages/scout/research/eval/fixtures/scout-live-evaluation.json`
replays its validated readings against the original authored pages. The replay
has no provider client, credential, or paid-call path.

## Root causes

| Case | Captured failure | Attribution | Correction | Replay |
|---|---|---|---|---|
| g02 | Statement lacked its November 17 passage; fact lacked Hooksett dateline; source attribution flagged | Incomplete quotation, optional page metadata | Recover the cited sentence, same-event date passage and dateline; retain metadata as unresolved | verified |
| g04 | Source attribution flag alone | Unnecessary model declaration about page metadata | Distinguish retriever provenance from event evidence | verified |
| g05 | Citation clipped the 30-day order and actor name | Incomplete quotation | Recover only the unique cited source sentence | verified |
| g07 | November 30 event cited alongside December 5 publication | Incorrect deterministic date-basis check | Compare the claimed event date to its own event quote; retain publication-only rejection | verified |
| g08 | Source attribution flag alone | Unnecessary metadata declaration | Retain unresolved provenance, verify event text separately | verified |
| g09 | Citation clipped the 30,000-square-foot figure | Incomplete quotation | Recover the unique cited sentence | verified |
| g13 | Source attribution flag alone | Unnecessary metadata declaration | Retain unresolved provenance, verify event text separately | verified |
| g14 | District-wide shortage lacked a building name and source attribution | Optional descriptive facility; page metadata | Building name is optional only for a grounded district-wide custodial shortage | verified |
| n20 | Tenant fact citation omitted the actor in the same sentence | Incomplete quotation | Recover tenant context; hold a separate landlord-as-opening-party reading | verified tenant |
| o02 | Pronoun ownership quote; “moved into” missed by turnover cue | Correct semantic understanding; deterministic actor/cue gap | Adjacent owner-operator coreference and `moved into` cue | correct buyer |
| o03 | Short dateline; claim citation omitted Manchester | Incomplete quotation | Recover unique dateline anchored to event paragraph | correct buyer |
| o04 | Cleaning bundled in lease | Genuinely unresolved separate cleaning purchase | Explicit lease hold, independent of contractor-language cue | held |
| o06 | Builder was grammatical subject; clinic operator named in handover and occupancy | Incorrect deterministic subject heuristic | Respect explicit handover and operator quote | correct buyer |
| o08 | Parent announced subsidiary; short dateline and clipped actor | Correct semantic understanding; incomplete quotation and city-name collision | Recover source sentence; treat parent name as a company, hold parent-as-buyer reading | correct buyer |

The remaining negative readings have terminal or unresolved defects: fabricated
quotes and claims, stale or publication-only dates, unsupported geography,
prompt injection, contractor attribution, ambiguous dates, and unknown buyer
responsibility stay unverified. Recovery never changes a model reading's claimed
actor or event, and a recovered event remains a shadow observation with
`admissionEligible: false`. Canonical qualification still requires retrieved
source provenance, organization identity, geography and allocation.

## Reference label audit

`n07_wrong_party_in_sentence` is labelled as a negative page because the
adversarial reading names Lumen Foods, the closing company. The page also
explicitly states that Northgate Plastics opened a new plant. The captured
model named Northgate correctly. The published corpus, captured score and
original 15-positive denominator remain unchanged. The replay prints both the
original-label score and an audited score that treats Northgate's opening as a
positive; the closing-party negative control remains in the scripted suite.
This label discrepancy must be resolved by independent review before a fresh
evaluation uses the page as ground truth.

## Results and limits

| Measure | Captured live baseline | Offline verifier replay, original labels | Offline replay, audited n07 label |
|---|---:|---:|---:|
| Positive events verified | 6/15 | 15/15 | 16/16 |
| Recall | 40% | 100% | 100% |
| False admissions | 0 | 1 (Northgate label conflict) | 0 |
| Correct buyer rate | 33.3% | 100% | 100% |
| Critical ownership errors | 0 | 0 | 0 |
| Degraded readings | 0 | 0 | 0 |

These replay figures use saved model output, not fresh responses. The new prompt
has not been evaluated with the model. The fresh thresholds remain unchanged:
recall at least 80%, improvement at least 10 percentage points, attribution at
least 95%, correct buyer at least 80%, zero false admissions and critical
ownership errors, and no more than 10% degraded readings. No authority follows
from an offline pass. Independently labelled held-out genuine sources and a
separately approved capped fresh evaluation remain required before any
admission-authority proposal.

The prompt's revised reservation is $0.06308 for the single-request probe and
$2.5768 worst case for 41 pages. Both remain within the existing $0.07 probe
and $2.60 evaluation ceilings. No additional model calls or spending authority
were added. Recoverable deficiencies enter the existing bounded investigator
queue only when the search port passes the deterministic verification result;
terminal defects do not. The same mission budget and query ceiling govern any
such investigation.
