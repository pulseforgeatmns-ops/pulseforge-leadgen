# SPEC-PENNY-GADS-009: Performance Diagnostic Intelligence (PROPOSAL, not approved)

Status: proposed 2026-12-07 for approval. No implementation has started.
Builds on GADS-005 (first-party outcomes), GADS-007 (deterministic diagnostics) and GADS-008 (attribution integrity).

## 1. Purpose
Penny should notice that an account has deteriorated, investigate the contributing
factors, say what it costs the business, and hand Max an evidence-backed
recommendation. Penny stays analytical and recommendation-only.

## 2. Boundaries (inherited, unchanged)
- Read-only: no Google Ads mutation, no budget, bid, keyword, targeting, status,
  conversion-action or billing change. No outbound. No database writes from the analytical path.
- Tenant-scoped; the linked account comes from the tenant's own `ad_accounts` row.
- Every claim carries its evidence class: OBSERVED / DERIVED / INFERRED. Unknown stays unknown; "no data" is never "no problem".
- Max receives a recommendation packet. Max cannot execute it through Penny. Any action remains a separate operator decision.

## 3. What exists and what is missing
GADS-007 (`performanceDiagnosticEngine.js` and siblings) diagnoses one window: CTR, CPC, lead volume, search-term waste, lead quality. It cannot answer "what changed". Gaps for the initial case:

| Gap | Today |
|---|---|
| Period-over-period comparison with a baseline | None |
| Impression decline decomposition (budget, rank, eligibility, demand, schedule) | None; impression share fields are not collected |
| Keyword and ad eligibility / serving status | Quality score only; no serving status, approval status or limited-eligibility reasons |
| Campaign serving status and reasons | Status enum only |
| Billing and payment state | Not read |
| Conversion tracking health (action status, recent last-conversion) | Not read; only counted conversions |
| Change history (what an operator changed and when) | Not read |
| Impact in business terms | CPL and funnel exist; no "cost of the deterioration" |

## 4. Initial diagnostic case: Anchor Cleaning (account 4171164743, campaign 24371561008)
The case is framed as **hypotheses to test, not conclusions**. The reported symptoms are an impression decline, keyword eligibility limitations, a billing warning, and no recent conversions. These may share a cause (for example a billing problem suppressing serving) or be independent. Penny must not assume either.

| Symptom | Candidate causes Penny tests | Evidence it would read |
|---|---|---|
| Impression decline | Serving suppressed by billing; keywords not eligible; budget-limited; rank-limited; lower demand or seasonality; schedule or geo change; ad disapproval; an operator change | `metrics.impressions` daily series, impression share and lost-share by budget and rank, campaign primary status and reasons, change history |
| Keyword eligibility limits | Low search volume; policy or approval status; limited by bid or quality | Keyword serving status and approval status, search volume status, quality info, per-keyword impressions |
| Billing warning | Payment failure, expired card, budget or invoice hold, suspended billing setup | Billing setup and account status (if the credential's scope can read them), campaign primary-status reasons that cite billing |
| No recent conversions | Fewer clicks (volume); tracking broken (tag or action status); lead intake broken (site form); attribution break; real demand drop | Clicks vs. conversions timing, conversion-action status and last-received time, first-party intake counts from `agent_actions` / prospects, GADS-008 capture fields |

Key discipline: a conversion gap with a clicks gap is a traffic problem; with healthy clicks it is tracking, intake or lead quality. Penny separates them using first-party intake counts, not Google's conversion count alone.

## 5. Capabilities
1. **Detect.** Compare a recent window with a baseline (prior equal period and a trailing median), account-timezone aligned, sample-size disciplined. Emit deterioration findings with magnitude, interval and confidence. Flat or noisy changes below a significance floor are not findings.
2. **Investigate.** Run a fixed hypothesis catalog (section 4 pattern) against collected evidence. Each hypothesis ends as supported / contradicted / not testable, with the evidence that decided it, and what would be needed if not testable.
3. **Quantify.** Estimate the impact against a stated counterfactual (baseline rate), in impressions, clicks, expected leads, and, using GADS-005 economics, lead value. Always a range with assumptions listed; no point estimates from thin data. Where evidence cannot support a number, say so.
4. **Recommend.** Prioritized, evidence-cited recommendations with the decision owner, the reversible first step, the expected effect, and the risk of acting wrongly. Each is labelled recommendation-only.
5. **Deliver.** A versioned recommendation packet (`penny_diagnostic_packet_v1`) that Max can read, with provenance and freshness, and which Max presents without altering the evidence classes.

## 6. Design
- New collector module for read-only serving-state evidence (campaign primary status and reasons, ad group and keyword serving and approval status, impression share and lost share, conversion-action status and last-received, change history, billing and account status). Each source reports `available | unavailable | forbidden (scope)`, never silently empty. All queries pass the existing read-only GAQL guard and an exact-resource allowlist; billing sources are added only if the existing read-only credential can read them, otherwise they are reported unavailable and the operator is asked for the billing state manually.
- Comparison engine: pure functions over two windows, no I/O, fixture-testable.
- Hypothesis catalog: data-defined rules (id, required evidence, decision logic, contradiction conditions), deterministic. Optional model narration only after the deterministic result exists, and rejected if it adds claims not in the evidence.
- Impact quantifier: pure, interval-valued, uses the GADS-005 economics read model for lead value and marks missing inputs.
- Packet builder: extends the existing `googleAdsOperatorBrief` / recommendations output, `penny_acquisition_object_v1` untouched (additive new object).
- Workspace: a "What changed" section on `/penny/acquisition`, rendered from the packet.
- No new tables. If history across runs is wanted (trend of findings), that is a later, separately approved migration.

## 7. Plan by pull request
1. Evidence collectors and availability reporting, with fixture tests and a read-only structural test (no mutate endpoints reachable).
2. Comparison and detection engine, plus baseline logic and significance floors.
3. Hypothesis catalog and the Anchor case fixture (synthetic data shaped like the reported symptoms, labelled as fixture).
4. Impact quantifier and recommendation packet.
5. Max delivery contract and workspace section.
6. Operator-run production verification script (read-only, structured PASS/FAIL/UNVERIFIED as in GADS-008).

## 8. Acceptance
- On a fixture where billing suppresses serving, Penny names billing as the supported primary cause and lists the dependent symptoms; on a fixture where it does not, Penny does not.
- On a fixture with healthy clicks and no conversions, the conversion gap is attributed to tracking or intake, not traffic.
- Every finding cites evidence ids; no finding without an evidence class; unknown sources surfaced.
- Impact figures are ranges with assumptions; missing inputs yield "not quantifiable", not zero.
- Structural tests: no mutation paths, tenant isolation, no outbound, packet carries `recommendation_only`.
- Production: the operator script reproduces the Anchor case from live read-only data, and each hypothesis verdict is reviewed against the Google Ads UI.

## 9. Decisions needed from you
1. Billing: may the collector try the read-only billing and account-status queries with the existing credential, reporting `forbidden` if the scope is insufficient? Otherwise the billing state is entered manually by you.
2. Baseline: prior equal period plus 8-week trailing median, or a different rule?
3. Significance floor: default is no finding below 20% change or under 100 impressions in the baseline window. Adjust?
4. Should the packet reach Max automatically on each daily brief, or on request only?
5. Scope of the first case: the enabled residential campaign only, or the whole account including the paused campaign 24296911098?

## 10. Not in scope
Any advertising change, conversion-upload, alerting to external channels, budget or bid advice that Penny would execute, cross-tenant benchmarking, persistence of findings, and the wording change for `claim_not_found_in_linked_account` (tracked separately, small).
