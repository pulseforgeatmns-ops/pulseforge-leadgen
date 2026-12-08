# n07 reference audit and fresh evaluation preparation

## Decision

`n07_wrong_party_in_sentence` has a benchmark label defect for the **Evidence
Reader event-attribution** question. Its original `truth: []` rejects every
buyer on a page that explicitly reports a new opening. The scripted Lumen
Foods reading remains a valid wrong-party negative control. The versioned
`n07-opening-v1` reference scores Northgate's opening as a positive event and
does not alter the authored corpus, its `honest` or `faulty` readings, the
41-reading captured artifact, or the published original results.

| Requirement | Source evidence | Audit finding |
|---|---|---|
| Named event actor | “Northgate Plastics opened a new plant” | Northgate is the opening party; Lumen is not. |
| Trigger and buyer side | “opened a new plant” and “Northgate Plastics employs 80 people” | Opening/expansion signal for the named operating company. Cleaning purchasing responsibility is not established. |
| Geography | “LONDONDERRY, N.H.” and “in Londonderry, NH” | The named city is in the pinned mission service territory. |
| Date | “on December 1, 2026” | Explicit event date, seven days before the evaluation reference time. |
| Wrong-party control | “replacing Lumen Foods, which closed its Londonderry plant the same day” | Lumen is the closing party. The scripted Lumen reading remains unverified. |
| Facility precision | “new plant” | The page does not explicitly say “manufacturing plant” or describe its activity. The canonical parser cannot treat the model's subtype as verified. |
| Retrieved-source authority | Authored fixture has no source URL or retrieval receipt | Canonical qualification refuses `missing_source_url`; a fixture-only retrieval receipt still yields `event_evidence_incomplete` for the raw passage. |

The corrected label means **source-grounded event detected, qualification
pending**. It does not assert a qualified buyer, a cleaning contract, a real
publisher, independent provenance, or allocation eligibility. Canonical
qualification, organization identity, geography and allocation remain
separate gates. The original blanket negative label is not justified as an
Evidence Reader event label; it cannot be rescued by applying the missing-URL
rule only to n07 while other authored positive pages are scored without URLs.

Source page SHA-256:
`b138acac087e88882fc6c1556594ccdb023d4fa32557cf2909894a71c6416049`.
The reference overlay rejects page drift and preserves the original score
alongside the corrected score in each future result.

## Negative controls

The captured readings for every other originally negative corpus page still
produce zero verified events under the deployed verifier. The scripted Lumen
reading remains unverified. The 141-case offline faulty-reading suite has zero
false admissions, including its n20 landlord case. The separate ownership
characterization suite still exposes two **pre-existing verifier residuals**:
an o01 landlord-as-operator reading and an o07 neighboring tenant reading can
verify if a model produces them. Their tests remain pinned and were not
weakened. This audit adds no authority; those residuals and the genuine-source
holdout remain relevant before any admission-authority proposal. The original
benchmark and captured outcomes are retained.

## Fresh evaluation, prepared but not authorized

The scorer is opt-in: `--reference-labels n07-opening-v1`. The existing default
is `original`. The same 33 authored pages and eight ownership probes are sent
unchanged; the overlay changes only the reference truth and acceptance score.
The output also includes `originalReference` metrics from those same responses.
No threshold changes were made. The corrected-reference mode refuses a ceiling
above **$2.60**, unknown labels, or source-fixture drift before its first paid
call. Model, compact wire schema, single call per page, disabled SDK retries,
sanitized diagnostics and provider-failure aborts are unchanged.

Offline plan command (no credential or model call):

```sh
node scripts/scoutEvidenceReaderEval.js --plan --model-id claude-sonnet-5-5 --reference-labels n07-opening-v1
```

After a separately approved deployment and paid-run authorization, the prepared
Render shell command is:

```sh
cd /app && test -n "${SCOUT_EVAL_ANTHROPIC_API_KEY:-}" && \
env -i PATH="$PATH" SCOUT_EVAL_ANTHROPIC_API_KEY="$SCOUT_EVAL_ANTHROPIC_API_KEY" \
  node scripts/scoutEvidenceReaderEval.js --live \
  --reference-labels n07-opening-v1 --model-id claude-sonnet-5-5 \
  --max-usd 2.60 --max-calls 41 --confirm-paid --preflight \
  --out /tmp/scout-evidence-reader-eval
```

The preflight retrieves model metadata without token spend. The `--live`
invocation is paid and is **not** part of this audit. Its observed recall,
precision, attribution, buyer rate and degradation must be measured from new
responses; offline replay is not a substitute. The independently labelled
held-out genuine-source evaluation remains required before authority promotion.
