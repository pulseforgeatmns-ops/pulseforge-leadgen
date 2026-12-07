# SPEC-PENNY-GADS-009: Performance Diagnostic Intelligence

Status: scope approved with amendments 2026-12-07. Revision 3 (PR 1): three corrections (causal language, finding continuity, execution-path map) and the evidence-collector contract. PR 1 is authorized; PR 2 is not.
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
- No analytical-path database writes. Penny is stateless across runs. Finding continuity (section 8.1) is computed from history that Max supplies as read-only input, and when no usable history exists continuity is reported as `unknown`. This revision adds no tables.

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
- **No causal verdict from click and conversion counts alone.** Healthy clicks with zero or few conversions open an investigation; they never close one. Penny tests each of these as a separate hypothesis and lets the evidence decide:
  - *conversion tracking*: action status and configuration, last-received evidence where the provider exposes it, a gap between Google-reported and first-party counts;
  - *lead intake*: first-party intake rows, form or endpoint errors, GADS-008 capture fields on arriving visits;
  - *traffic quality*: search terms, device, geography, bounce or engagement evidence where observable;
  - *offer and landing-page relevance*: message match, landing-page changes (change history), lead quality where observable;
  - *statistical variance*: with small click counts, zero conversions can be expected; Penny reports the interval for the observed count and says "inconclusive" when that is what it is.
  A verdict of "tracking failure" or "intake failure" requires direct evidence of that failure (for example a disabled action, a failing endpoint, or first-party leads that Google did not record). The same pattern may fit several hypotheses; Penny lists them as competing explanations and names the evidence that would separate them. A traffic-volume conclusion likewise needs the traffic evidence (impressions, share, eligibility), not merely the absence of conversions.

## 8. Max delivery (amendment 4)
Both modes, recommendation-only:
- **Daily brief.** Surfaces material changes, unresolved risks, new findings and changed recommendations. A finding is shown as repeated, rather than new, only when Max's own history establishes that (section 8.1). Where history is unavailable it is shown with continuity `unknown`, never as new and never as "unchanged since" a date Penny cannot support.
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

### 8.1 Finding continuity and first-observed dates
A deterministic finding identity says **which** finding this is. It does not say **how long** it has been true. Continuity is therefore a separate, explicit judgement.

**Identity and version.** `findingKey` = tenant + account + scope (account / campaign / ad group / keyword) + detector id + subject id + condition class. `findingVersion` changes when the evidence basis or verdict changes. Neither carries a date.

**Custodian.** Max, not Penny, keeps first-observed dates. Penny stays stateless and performs no analytical-path writes. After Max delivers a packet, Max records one history record per `findingKey` in its own state:
- `firstObservedAt`: the earliest evaluation in which Penny reported this finding. Immutable once recorded. Labelled "first observed by Penny", never "began on".
- `lastObservedAt`, `observationCount`, `lastVersion`, `lastStatus`.
- `evaluations`: a bounded list of evaluation timestamps for the detector, **including runs in which the finding was absent or its source was unavailable**. Without these, a gap cannot be told from continuity.
- `coverageSince`: the first time Max evaluated this detector for the tenant.

**Request contract.** For each run Max passes the relevant history records to Penny as read-only input. Penny returns, per finding, `continuity` and echoes the history it used. Penny never reads or writes history itself.

**Continuity states.**

| State | Established only when |
|---|---|
| `new` | History covers the preceding evaluation(s) for this detector, every one was a successful evaluation, and the finding was absent from them |
| `continuing` | The finding was reported in every successful evaluation from `firstObservedAt` to now, with no missed or failed evaluation between |
| `recurred` | The finding was reported, then absent in at least one successful evaluation, then reported again |
| `resolved` | Absent in the latest successful evaluation after earlier observation, with the finding's source `available` |
| `unknown` | History is missing, expired, unreadable or failed validation; `coverageSince` is later than the period in question; any evaluation between observations is missing; or the source for the finding was `unavailable`, `forbidden`, `unsupported` or `stale` in some run |

**Rules.**
1. A missing run is not an absence of the finding. A run where the finding's source could not be read is a gap, not a resolution.
2. If prior history is unavailable, continuity is `unknown`. Penny and Max never invent an "unchanged since" date, and never present `unknown` as `new`.
3. A duration is stated only as "observed at every evaluation since <firstObservedAt>" when state is `continuing`. Otherwise no duration is stated.
4. An onset taken from the evidence itself (for example a change-history timestamp or the date a field first showed a value) is reported separately as `onsetEvidence` with its provenance. It is never merged into `firstObservedAt`.
5. A changed `findingVersion` on a continuing finding is reported as "continuing, changed", with what changed.
6. History is validated on use (tenant, key shape, monotonic timestamps). A record that fails validation is ignored and continuity is `unknown`.

**Where Max can hold it today (verified in PR 1; nothing is changed by this PR).**
- `ConversationLedger` (`packages/max/context`): session-scoped, flag-gated (`MAX_CONVERSATION_LEDGER`), with an expiry, and a strict schema whose referent and evidence kinds do not include findings. It cannot carry first-observed dates today without a Max-side schema change. It is not a durable cross-session store.
- `livingCommandBrief` / `commandDeckOperatorBrief`: stateless. They rebuild the Google Ads section on every brief.
- The existing audit pathway: `agent_log` rows (`agent_name='penny'`) and `agent_actions` rows are durable, tenant-scoped and written by the delivery layer, not by analysis. A delivery-side record of each packet's finding digests there would give Max a durable history that the analytical path can read without writing.

PR 5 must pick the store (recommended: delivery-side records in the existing audit tables, read-only to Penny), and that choice needs separate approval because it touches Max's delivery layer. Until then continuity is `unknown`.

## 9. Plan by pull request
1. **(in review)** Execution-path mapping (section 12), evidence collectors with source- and field-level availability, freshness and provenance contracts, tenant isolation and structural read-only enforcement (section 13).
2. Baseline engine and metric-specific significance, materiality and sufficiency rules, including the hard-failure bypass.
3. Hypothesis catalog, whole-account scope handling, Anchor case fixture (synthetic, labelled as fixture).
4. Impact quantifier and recommendation packet with finding identity and versioning.
5. Max delivery (daily brief and on-demand) and the "What changed" workspace section.
6. Operator-run, read-only production verification script (structured PASS/FAIL/UNVERIFIED, as in GADS-008).

## 10. Acceptance (amendment 8)
Component and fixture tests are necessary, not sufficient.

Final acceptance requires the complete capability to run through **Penny's canonical production execution entrypoint**, end to end: evidence collection, detection, investigation, quantification, recommendation generation and Max delivery. The chain is pinned in section 12 (daily and manual: `pennyAgent.run`; read and Max access: the workspace loader and its object contract; no standalone agent). The production acceptance run must go through those entrypoints. A packet produced by an isolated harness does not count as operational integration.

Behavioural criteria:
- With billing suppressing serving, billing is named a supported contributing cause and dependent symptoms are listed; without it, it is not.
- With healthy clicks and no conversions, Penny opens an investigation across tracking, intake, traffic quality, offer relevance and statistical variance. It issues no categorical cause unless direct evidence supports it, lists competing explanations, and names the evidence that would separate them. A small-sample fixture must return an inconclusive-variance verdict, not a cause.
- A hard failure on a tiny account is reported without any volume threshold; a small account with sparse conversions still gets a diagnosis with disclosed inconclusiveness.
- Missing, forbidden, unsupported and stale sources are surfaced and never read as healthy.
- The paused campaign produces no deterioration finding and does not enter active baselines.
- Unchanged findings are not re-announced as new.
- Every finding cites evidence ids and an evidence class; every recommendation has validating and contradicting observations.
- Structural tests: no mutation paths, tenant isolation, no outbound, `recommendation_only` on every packet.
- Production: the operator script reproduces the Anchor case from live read-only data through the canonical entrypoint, and verdicts are reviewed against the Google Ads UI.

## 11. Not in scope
Any advertising change; conversion uploads; synthetic production leads; historical attribution backfill; new scheduling infrastructure; unrelated agent changes; outbound changes; external alerting; cross-tenant benchmarking; persistence of findings; and the wording change for `claim_not_found_in_linked_account`, which is tracked separately.

## 12. Execution-path map (pinned in PR 1)

Traced from the code on `migration/render-current-main` at `d3aebe5`. There is one Penny package, `packages/penny-paid-acquisition`, and no second implementation.

| Path | Trigger | Chain | Gate | Writes today |
|---|---|---|---|---|
| Daily | `POST/GET /cron/penny-daily` (`routes/cron.js` `handlePennyDailyReviewCron`); `.github/workflows/penny-anchor-daily.yml` is `workflow_dispatch` only, its schedule is paused | `pennyAgent.run` → `resolveAdAccountsForClient` → `fetchPlatformEvidence` → `googleAds.readGoogleAdsEvidence` → `googleAdsReportData` → `buildGoogleAdsDailyReport` → `saveReport` | `CRON_SECRET`, `isAgentEnabledForClient(client,'penny')` | `pending_comments` (`ads_report`, awaiting approval) and `agent_log` |
| Manual (dashboard) | `POST /api/run/penny` (`routes/api.js` agent map `penny: '../pennyAgent'`); also `npm run penny:daily` | Same `pennyAgent.run` | session auth, `isAgentEnabledForClient` | Same |
| Workspace read (UI and Max-readable JSON) | `GET /penny/acquisition`, `GET /api/v1/penny/acquisition-workspace` (`routes/pennyAcquisitionWorkspace.js`) | `loadPennyAcquisitionWorkspace` → `loadFirstPartyAcquisitionBundle` + `defaultLoadPlatform` (`resolveAdAccountsForClientReadOnly`, `googleAdsGate2Evidence`) → `buildFirstPartyAcquisitionReadModel` → `penny_acquisition_object_v1` objects, read through `selectPennyAcquisitionObjects` | session auth and role | None (READ ONLY) |
| Max opening brief | Command Deck brief build | `buildOperatorBrief` / `buildLivingCommandBrief` → `loadGoogleAdsOperatorBriefSection` → `assessGoogleAdsReadiness` + `readGoogleAdsEvidence` | tenant brief eligibility | None |
| Max-initiated (mission) | AMO operator approval | `AmoOperatorApproval` → `runPennyForAmoMission` → `collectPaidPlatformEvidence` + first-party attribution loader → `runPennyPaidAcquisition` (viability recommendation) | AMO approvals, TME, canonical execution router | Mission state through TME only |

**Shared implementation boundary.** All five paths use the same package, the same tenant-scoped account resolution (`accountResolution.js`) and the same Google Ads adapters (`adapters/googleAds.js`, `adapters/googleAdsGate2Evidence.js`). They differ in gate, output and writes.

**Findings that shape PR 2 to PR 5.**
1. The daily and manual paths are one function (`pennyAgent.run`). It is the only path with the per-agent dispatch gate and the audit log. Its existing writes (approval queue, `agent_log`) belong to the legacy reporting step and must not be extended by diagnostics.
2. The workspace loader is the only read-only path with a versioned object contract and the one the documented Max access (`selectPennyAcquisitionObjects` or the JSON API) uses. No in-repo Max code calls it yet; Max-side consumption is therefore not demonstrated today.
3. The Max-initiated path is mission-bound paid-acquisition **viability**, not performance diagnosis. It is the wrong place for diagnostics.
4. No existing Max intent asks Penny a performance question. An on-demand path (section 8) does not exist and needs a new read-only route in PR 5, which touches Max and needs separate approval.

**Canonical integration point (proposed, no code in PR 1).** One package-level function, `runPennyDiagnostics({ tenantId, pool, window, now, history })`, composing the PR 1 evidence collector with the existing first-party bundle. It is called, not duplicated, by the existing surfaces: `pennyAgent.run` for the daily and manual path, the workspace loader for the read path (as an additive object; the v1 contract is unchanged) and, in PR 5, Max's daily brief and on-demand path. There is no standalone diagnostic agent, cron route or scheduler.

## 13. Evidence collectors (PR 1)

Library only: `diagnosticEvidenceContract.js`, `diagnosticEvidenceSources.js`, `diagnosticEvidenceCollector.js`, exported from the package index and consumed by nothing in production yet. Contract name `penny_diagnostic_evidence_v1`.

- **States**, at source and field level: `available`, `unavailable`, `forbidden`, `unsupported`, `stale`. A source with mixed fields stays `available` and is flagged `partial`.
- **Freshness**: every source carries `retrievedAt`, age and a bound (state and metrics 6 h, change history 24 h, operator statements 7 d). A bundle re-evaluated later becomes `stale`; stale never supports "no problem".
- **Provenance**: system, API version, resource, customer id, tenant id, window, query fingerprint, retrieval time. Evidence class `OBSERVED`; an operator's off-platform statement is `OPERATOR_ASSERTED`, separate, and never substitutes for an API field.
- **Never infer health**: `canAssertNoProblem(bundle, sourceId, fields)` is the only sanctioned way to say "no problem observed". It refuses unnamed, non-available, stale, truncated and silent sources. Billing and account budget are marked `silentOnProblems`: the Ads API reports the billing-setup lifecycle, not payments-profile warnings, card declines or promotional-credit balance or expiry, which are declared `unsupported`.
- **Read-only**: the transport admits only the OAuth token refresh and `googleAds:search` with a single SELECT over an allow-listed resource; anything else is refused before forwarding and counted. The database is touched only through the existing READ ONLY account resolver.
- **Tenant isolation**: the account comes only from the tenant's own `ad_accounts` row; foreign rows, several accounts or a customer-id mismatch produce unavailable evidence with no read or no retained rows.
- **No credential expansion**: the existing refresh token and scope are used as is. Whether the billing and change-history reads are permitted for that credential is not known until a production read; a refusal is reported as `forbidden`, not worked around.
- **Not exposed (declared, not guessed)**: conversion tag recording status and last-received time are not requested because no field for them is known; this is re-checked in the PR 6 production verification.
