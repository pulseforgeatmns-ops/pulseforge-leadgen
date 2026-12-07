# SPEC-PENNY-GADS-009: Performance Diagnostic Intelligence

Status: scope approved with amendments 2026-12-07 (revision 2). Implementation has not started and needs a go-ahead on this revision.
Builds on GADS-005 (first-party outcomes), GADS-007 (deterministic diagnostics) and GADS-008 (attribution integrity).

## 1. Purpose
Penny should notice that an account has deteriorated, investigate the contributing
factors, say what it costs the business, and hand Max an evidence-backed
recommendation. Penny stays analytical and recommendation-only.

## 2. Boundaries
- Read-only. No Google Ads mutation (budget, bid, keyword, targeting, status, conversion action, billing). No conversion uploads. No synthetic production leads. No historical attribution backfill.
- No outbound changes. No new scheduling infrastructure. No unrelated agent changes. No credential-scope expansion without separate approval.
- No production deployment without approval. The P0 reliability freeze stays intact: Penny work is developed in isolation and must not alter Scout or Max production execution paths beyond the approved Max delivery contract (section 8).
- Tenant-scoped: the linked account comes from the tenant's own `ad_accounts` row.
- No analytical-path database writes. Persistence of findings across runs is out of scope, so "new vs unchanged" (section 8) is computed from a deterministic finding identity and the prior packet Max already holds, not from new tables.

## 3. What exists and what is missing
GADS-007 (`performanceDiagnosticEngine.js` and siblings) diagnoses one window: CTR, CPC, lead volume, search-term waste, lead quality. It cannot answer "what changed".

| Gap | Today |
|---|---|
| Period-over-period comparison with baselines | None |
| Impression decline decomposition (budget, rank, eligibility, demand) | None; impression share not collected |
| Keyword and ad serving, approval and eligibility status | Quality score only |
| Campaign and account serving status and reasons | Status enum only |
| Billing and account status | Not read |
| Conversion-tracking health | Not read |
| Change history | Not read |
| Impact in business terms | CPL and funnel only |

## 4. Evidence collectors (amendment 1)
New read-only collectors for: campaign and account serving status and reasons; ad group, ad and keyword serving, approval and eligibility; impression share and lost share (budget, rank); conversion-action status and last-received; change history; billing setup and account status.

Every source, and every field within it, is reported with exactly one availability state:

| State | Meaning |
|---|---|
| `available` | Read succeeded within the freshness bound |
| `unavailable` | Read failed or returned nothing it should have (error, timeout, empty where data is expected) |
| `forbidden` | The existing credential's scope does not permit the read |
| `unsupported` | The provider API does not expose it |
| `stale` | Read succeeded but is older than the freshness bound for that source; value shown with its age, not used as current |

Rules:
- **Missing evidence is never health.** Absence of a billing warning, a disapproval or a limitation is not evidence of healthy billing or serving; the source must be `available` for "no problem observed" to be stated, and then only as OBSERVED within the read time.
- Billing and status queries use the existing credentials only. A `forbidden` result is reported and the operator is asked for the state manually; scope is never widened here.
- Queries pass the existing read-only GAQL guard and an exact-resource allowlist, with structural tests that no mutate endpoint is reachable.

## 5. Baselines (amendment 2)
Two baselines, both always shown:
1. **Prior equivalent period.** Same duration, aligned by weekday where practical (e.g. 28 days ending on the same weekday), in the Google Ads account time zone.
2. **Eight-week trailing median** of equal-length sub-periods.

Normalization and disclosure:
- Partial periods (today, a window cut by activation or pause) are never compared against complete ones. They are normalized per active day, or excluded, and the comparison states which.
- Campaign activation dates bound the usable baseline; days before activation are not zero-activity days.
- Material configuration changes (from change history) split the baseline; the comparison reports pre- and post-change segments separately and marks the baseline `changed_regime`.
- Seasonality is disclosed. Where history is too short to estimate it, the finding says "seasonality not assessable" and confidence is capped.
- Insufficient historical coverage yields `baseline_insufficient` and the finding is reported on the evidence that exists, never silently dropped.

## 6. Significance, materiality and sufficiency (amendment 3)
No universal threshold. Each diagnostic declares its own rule, and every finding reports four separate judgements:

| Dimension | Question |
|---|---|
| Statistical confidence | Is the change distinguishable from noise for this metric and volume? |
| Operational significance | Does it change what the account can do (serving, reach, eligibility)? |
| Economic impact | What does it cost, as a range, with assumptions? |
| Evidence sufficiency | Is there enough evidence to support the verdict, and what is missing? |

- **Hard operational failures bypass volume thresholds**: billing suspension or hold, disapproval, serving interruption, campaign or account ineligibility, and verified tracking failure. They are findings on a single observation.
- **Small accounts stay diagnosable.** Where conversion volume cannot support conventional significance, Penny uses exact or interval methods on the counts that exist, reports operational and mechanism evidence (eligibility, serving, intake), and states "statistically inconclusive" rather than staying silent.
- The earlier 20% change and 100-impression figures survive only as **configurable defaults for traffic-volume diagnostics** (impressions, clicks). They never suppress hard failures or other metric classes.

## 7. Diagnostic intelligence (amendments 5, 6, 7)
**Scope (amendment 5).** The whole linked account: account-level conditions, enabled campaigns, and historical campaign activity. The enabled residential campaign (24371561008) is the primary active-performance investigation. Paused campaign 24296911098 is shown as historical context only; being paused is never itself a deterioration finding and its numbers are excluded from active-campaign baselines.

**Reasoning discipline (amendment 6).**
- OBSERVED, DERIVED and INFERRED stay separate. A supported hypothesis does not establish causality.
- Multiple contributing causes and competing explanations are allowed and listed, not forced into one.
- Each hypothesis ends as `supported`, `contradicted`, `not_testable` or `inconclusive`, with the evidence that decided it and the **additional evidence that would resolve uncertainty**.
- Each recommendation states the **subsequent observations that would validate it and those that would contradict it**.

**First case: Anchor (amendment 7).** Investigate the relationships among: advertising spend; serving eligibility; impression volume and share; click volume; first-party website intake (GADS-008 capture, intake rows); Google-reported conversions; lead quality where observable; billing and account changes; and campaign and configuration changes. Reported symptoms are an impression decline, keyword eligibility limitations, a billing warning and no recent conversions.
- These are hypotheses to test. They may share a cause or be independent.
- Promotional credit expiration is **not assumed**; it is one testable hypothesis among others (billing, eligibility, budget, rank, demand, tracking, intake).
- A conversion gap with a clicks gap is a traffic problem; with healthy clicks it is tracking, intake or lead quality. Penny separates them using first-party intake counts, not Google's conversion count alone.

## 8. Max delivery (amendment 4)
Both modes, recommendation-only:
- **Daily brief.** Surfaces material changes, unresolved risks, new findings and changed recommendations. Unchanged findings are shown as "unchanged since <date>", not as new discoveries; newness comes from a deterministic finding identity compared with the previous packet in the brief.
- **On-demand.** Max can ask for a deeper investigation of one finding by identity.

Each recommendation packet (`penny_diagnostic_packet_v1`, additive, `penny_acquisition_object_v1` untouched) contains:
1. Finding identity and version
2. Affected account and campaigns
3. Evidence and provenance (with availability state per source)
4. Hypothesis verdict(s)
5. Confidence and limitations (the four judgements, section 6)
6. Estimated economic impact, where quantifiable (range and assumptions; otherwise "not quantifiable")
7. Recommended action
8. Required operator approval (always required; `recommendation_only: true`)
9. Verification criteria (validating and contradicting observations)

No autonomous advertising change is authorized. Max presents packets without altering evidence classes.

## 9. Plan by pull request
1. Canonical entrypoint mapping and evidence collectors with availability states, read-only structural tests.
2. Baseline engine and metric-specific significance, materiality and sufficiency rules, including the hard-failure bypass.
3. Hypothesis catalog, whole-account scope handling, Anchor case fixture (synthetic, labelled as fixture).
4. Impact quantifier and recommendation packet with finding identity and versioning.
5. Max delivery (daily brief and on-demand) and the "What changed" workspace section.
6. Operator-run, read-only production verification script (structured PASS/FAIL/UNVERIFIED, as in GADS-008).

## 10. Acceptance (amendment 8)
Component and fixture tests are necessary, not sufficient.

Final acceptance requires the complete capability to run through **Penny's canonical production execution entrypoint**, end to end: evidence collection, detection, investigation, quantification, recommendation generation and Max delivery. PR 1 must pin that chain from the code (the starting points are `pennyAgent.run` via `POST /cron/penny-daily` and `POST /api/run/penny`, the workspace loader behind `GET /api/v1/penny/acquisition-workspace`, and the path by which Max reaches Penny through the acquisition-mission execution router) and name it here before PR 2. A packet produced by an isolated harness does not count as operational integration.

Behavioural criteria:
- With billing suppressing serving, billing is named a supported contributing cause and dependent symptoms are listed; without it, it is not.
- With healthy clicks and no conversions, the gap is attributed to tracking or intake, not traffic.
- A hard failure on a tiny account is reported without any volume threshold; a small account with sparse conversions still gets a diagnosis with disclosed inconclusiveness.
- Missing, forbidden, unsupported and stale sources are surfaced and never read as healthy.
- The paused campaign produces no deterioration finding and does not enter active baselines.
- Unchanged findings are not re-announced as new.
- Every finding cites evidence ids and an evidence class; every recommendation has validating and contradicting observations.
- Structural tests: no mutation paths, tenant isolation, no outbound, `recommendation_only` on every packet.
- Production: the operator script reproduces the Anchor case from live read-only data through the canonical entrypoint, and verdicts are reviewed against the Google Ads UI.

## 11. Not in scope
Any advertising change; conversion uploads; synthetic production leads; historical attribution backfill; new scheduling infrastructure; unrelated agent changes; outbound changes; external alerting; cross-tenant benchmarking; persistence of findings; and the wording change for `claim_not_found_in_linked_account`, which is tracked separately.
