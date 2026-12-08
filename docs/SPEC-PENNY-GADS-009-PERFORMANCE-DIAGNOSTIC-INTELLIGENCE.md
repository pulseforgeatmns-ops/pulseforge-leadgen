# SPEC-PENNY-GADS-009: Performance Diagnostic Intelligence

Status: scope approved with amendments 2026-12-07. PR 1 was merged after operator acceptance of the live collector run on 2026-12-08. PR 2 (baseline and significance computation) is authorized for development; its merge and deployment require separate authorization.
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

**History required (verified, PR 1 corrective pass).** For a window of `L` days let `shift = 7·ceil(L/7)` (weekday-aligned). The prior equivalent period needs `L + shift` days of daily history; the eight-week trailing median needs `L + 8·shift`. Examples: L=7 → 14 / 63; L=14 → 28 / 126; L=28 → 56 / 252; L=30 → 65 / 310. **An 84-day series is therefore sufficient only for windows of 7 days or fewer**; every window of 8 days or more needs more (`requiredHistoryDays` in the contract, tested for L=8..400). The collector sizes the daily series from the resolved window (capped at 730 days) and reports `historyCoverage`: required days per method, collected days, whether each method is satisfied, whether the cap limited it, and the earliest observed row date (labelled as not proof of an activation date, since days without activity have no rows). When coverage is short the diagnostic layer must report `baseline_insufficient` for the affected method rather than compute it.

**PR 2 computation (pure library, no production caller).** `buildDiagnosticBaselines` consumes the PR 1 tenant- and identity-verified bundle for one campaign. It requires the canonical bundle contract, matching verified account identity and the Google Ads account reporting zone; a fallback zone cannot establish comparable account-local days. It keeps `historyCoverage` request depth and `daily_metrics.windowCoverage`/daily rows separate. Every current and baseline period requires a requested interval, an available non-truncated source and field, unique campaign-day rows, and an observed row or separately verified zero-day evidence for **each** expected day. A missing row is unknown; a verified zero conflicting with a nonzero row makes the period insufficient. The earliest row is never used as an activation date. An independently verified activation date can bound periods; any period crossing before it is insufficient. Without such evidence, activation stays unknown. Paused, removed or unverified-active campaigns receive no deterioration comparison.

For a window ending today in the account reporting zone, PR 2 excludes today from daily comparisons and recalculates the equivalent-length, weekday-aligned prior period and eight historical periods. PR 1 has daily aggregates only: it cannot compare today's elapsed hours with equivalent elapsed hours in a historical day. `equivalentElapsedTime=unavailable_from_daily_rows` is explicit; the partial day is never compared with a complete historical day. A one-day window ending today has no complete-day comparison. The trailing median is descriptive; its eight-period median is not treated as an independent count sample for a count-ratio significance test.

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

**PR 2 judgment contract.** Each metric comparison returns separate `statisticalConfidence`, `operationalSignificance`, `economicImpact` and `evidenceSufficiency`. The disjoint, equal-duration prior count comparison uses a labelled screening interval for count ratios, with low volume reported as inconclusive; the trailing median is a reference, not a p-value. Spend is not treated as a count. The traffic defaults are metric-specific (impressions 20%/100, clicks 20%/30) and configurable; conversions and spend have no universal materiality threshold. Business impact is `not_quantifiable` until validated unit economics is available. Unsupported billing warnings and conversion-tag health are surfaced in `evidenceLimits` and cannot produce healthy or hard-failure verdicts. Direct observed account suspension, campaign ineligibility or ad disapproval bypass statistical volume requirements and still carry all four judgments. PR 2 makes no causal diagnosis.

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

**PR 5 precondition (corrective pass).** The separation of analytical computation from delivery-side persistence is accepted in principle; no persistence is implemented in PR 1 and continuity stays `unknown` until the contract is approved. Before any store is chosen, PR 5 must establish, with evidence from the schema and existing writers, whether the audit tables (`agent_log`, `agent_actions`, `touchpoints`) are semantically appropriate for this record, durable (retention, no purge or truncation paths), tenant-isolated (`client_id` enforced on write and read), and able to represent **successful, absent and failed** evaluations, including "source unavailable" gaps, without abusing action or execution records (an `agent_actions` row implies an operator-actionable item; a finding digest or a negative evaluation is not one). If they are not, PR 5 proposes a dedicated, minimal delivery-side table instead, as a separately approved migration.

## 9. Plan by pull request
1. **(in review)** Execution-path mapping (section 12), evidence collectors with source- and field-level availability, freshness and provenance contracts, tenant isolation and structural read-only enforcement (section 13).
2. **(in development)** Baseline and metric-specific significance, materiality and sufficiency computation, including the hard-failure bypass. Library only; merge and deployment require separate authorization.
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

**Order of operations (corrective pass).** tenant → explicit-window shape validation (`INVALID_WINDOW`, before any I/O, nothing repaired or swapped) → account resolver → ownership vetting → credentials/token → **account identity read** → tenant time zone (read-only, GADS-008 loader) → reporting zone → window → history depth → sources → identity cross-check → freshness. Identity and the reporting zone are established before any window is built or source read.

- **States**, at source and field level: `available`, `unavailable`, `forbidden`, `unsupported`, `stale`. A source with mixed fields stays `available` and is flagged `partial`.
- **Account-local time.** The collector contains no calendar code. It calls GADS-008's `resolveReportingTimeZone` (Google Ads account zone → tenant zone → UTC; invalid names skipped) and `resolveWindow`, so "today", the default window and the day boundaries match the acquisition read model, including DST days. The bundle records the zone, its source, both candidate zones and any disagreement; a fallback zone, a window ending on a partial day and windowed sources that are not account-local are each a named limitation. A window ending after "today" in the reporting zone is rejected.
- **A successful query does not establish a field.** Google Ads JSON omits default-valued protobuf fields. Each field has a kind: counters (`0`), booleans (`false`) and repeated fields (`[]`) default on omission and are flagged per row (`_omitted`); nullable shares, quality score, enums, text, ids, money-micros and timestamps become `null` (unknown, never zero). Every field carries coverage (rows returned / omitted / total). A field never returned for any row is `unavailable` (`never_returned_by_provider`). `canAssertNoProblem` refuses unless the field is returned for every row (non-default kinds) and a repeated field's status companion was returned.
- **Empty-result semantics per source** (`emptyResultMeaning`): `entities_absent` (keywords, ad groups, ads, conversion actions: an empty list is not health), `no_activity_in_window` (metrics series: absence of rows is not an observed zero), `none_in_retained_window` (change history, ~30-day retention: an empty result is an observation within the window), `not_evidence` (billing, budget). Only the observation kinds can support a "none found" statement.
- **Freshness**: every source carries `retrievedAt`, age and a bound (state and metrics 6 h, change history 24 h, operator statements 7 d). A bundle re-evaluated later becomes `stale`; stale never supports "no problem".
- **Provenance**: system, API version, resource, customer id, tenant id, window (with zone and zone source), query fingerprint, retrieval time. Evidence class `OBSERVED`; an operator's off-platform statement is `OPERATOR_ASSERTED`, separate, and never substitutes for an API field.
- **Never infer health**: `canAssertNoProblem(bundle, sourceId, fields)` is the only sanctioned way to say "no problem observed". It refuses unnamed fields, non-available, stale, truncated, silent, incompletely covered and empty-not-evidence sources. Billing and account budget are `silentOnProblems`: the Ads API reports the billing-setup lifecycle, not payments-profile warnings, card declines or promotional-credit balance or expiry, which are declared `unsupported`.
- **Read-only**: the transport admits only the OAuth token refresh and `googleAds:search` with a single SELECT over an allow-listed resource, within a request budget (default 80); anything else is refused before forwarding and counted. The database is touched only through the existing READ ONLY account resolver and tenant-zone loader.
- **Identity and tenant isolation (mandatory, including `sourceIds` subsets).** Every resolver row must carry a `client_id` equal to the tenant: a missing, blank or foreign value (including one row among several) refuses the whole collection (`TENANT_OWNERSHIP_UNVERIFIED`) before any Google call. Identity (`customer.id`) is read before anything else and must be exactly one row matching the linked account; unavailable, forbidden, missing, ambiguous or mismatched identity stops collection with no window and no retained rows. Non-Google, inactive and malformed account rows are ignored and listed in `rejectedAccounts`.
- **Provider errors are not flattened.** Failure kinds: `unsupported_field`, `unsupported_resource` (state `unsupported`); `incompatible_query` and `query_rejected` (our query, state `unavailable`); `forbidden`, `developer_token`; `account_not_enabled`, `account_suspended` (operational: stop collection, recorded in `operationalSignals`, never reported as credential scope); `authentication`, `rate_limited`, `provider_error`, `read_failed`. Sanitized provider error codes and a redacted, bounded message are kept. Fields are removed and retried only when the provider names an unrecognized field, at most four per source, and every removal and attempt is recorded in `fieldRemovals` / `attempts`; permission, account and incompatible-combination errors never trigger a retry.
- **No credential expansion**: the existing refresh token and scope are used as is. Whether the billing and change-history reads are permitted for that credential is not known until a production read; a refusal is reported as `forbidden`, not worked around.
- **Not exposed (declared, not guessed)**: conversion tag recording status and last-received time, change-event user identity, payment method status, decline warnings and promotional-credit balance/expiry are declared `unsupported` and never requested.

## 14. Live collector verification (operator-run, before PR 2)

Offline tests use a fake transport, so actual GAQL compatibility with the live API is unproven. Before PR 2 the operator runs a bounded, read-only verification against the linked Anchor account (`scripts/penny-gads-009/render-shell-heredoc.sh`: one quoted heredoc, `node - --confirm-production <<'PENNY_GADS_009_EOF'`, that embeds the not-yet-deployed collector modules and loads only the already-deployed GADS-008 adapters, account resolver and read model from the app directory; no checkout, deployment or extra dependency). It never prints credentials, keyword text, user identities or customer names; it uses the existing deployed credentials, makes no database writes (the SQL guard rejects anything but SELECT/WITH in a READ ONLY transaction), at most ~35 Google Ads search requests (budget 40) and reports PASS / FAIL / INFO / UNVERIFIED per check: identity established, reporting zone and its source, per-source state and row counts, observed field removals with provider codes (the real capability matrix), operational signals, history coverage versus the required depth, and a request audit showing zero rejected and zero non-search requests. Its output decides which declared sources PR 2 may rely on.

**Row cap and truncation.** The verification cap (`--max-rows`, default 200, 50–2000) is a hard bound on every source, including the daily series whose own default is larger. A source that reaches it is `truncated`: the bundle carries `truncation` (source, cap, affected fields, effect) and `source_truncated:<id>` limitations, `canAssertNoProblem` refuses every field of it, and a truncated daily series sets `historyCoverage.truncated` and leaves both baseline methods unsatisfied (`history_truncated_baselines_not_established`). The script prints these as `INCOMPLETE`, states that nothing supports a healthy-state conclusion for the truncated sources, and ends `RESULT: INCOMPLETE` rather than "verified".

### 14.1 Observed production capability (operator run, 2026-12-08)

The operator ran the commit-pinned verification script from `5b5c0691219317c668718cf259fa44628c13ea33` in the Render Shell and accepted PR 1 live collector verification. This is an observation of the linked Anchor account with the deployed GADS-008 adapters, **not** a claim that every declared field is available or that GADS-009 end-to-end diagnostics are accepted. Account identity and tenant ownership passed. The Google Ads account reporting zone was `America/New_York`. The requested 14-day window was 2026-11-25 through 2026-12-08.

| Source | Observed state | Rows | Field-level or interpretation limit |
|---|---|---:|---|
| `account_status` | `available`, partial | 1 | `trackingUrlTemplate` `unavailable` (`never_returned_by_provider`). |
| `campaign_serving` | `available`, partial | 2 | `startDate` and `endDate` `unsupported` (`provider_rejected_field`); the query removed them. Campaign activation dates remain unknown without independent evidence. |
| `ad_group_serving` | `available` | 3 | No field limit reported by this run. |
| `ad_policy_status` | `available` | 4 | No field limit reported by this run. |
| `keyword_serving` | `available` | 61 | No field limit reported by this run. |
| `impression_share` | `available` | 2 | Empty-result class `no_activity_in_window`; no empty result occurred. |
| `daily_metrics` | `available` | 66 | Empty-result class `no_activity_in_window`; the last reporting day was partial. |
| `conversion_actions` | `available`, partial | 3 | `tagStatus` and `lastConversionReceivedAt` `unsupported` (no known requested field). Their absence cannot prove healthy tracking. |
| `conversion_activity` | `available` | 0 | `no_activity_in_window` for this query, **not** proof of healthy conversion tracking or a confirmed zero in every missing daily/campaign bin. |
| `change_history` | `available`, partial | 67 | `userEmail` deliberately `unsupported` and not collected as personal data; history is limited to the retained provider window. |
| `billing_status` | `available`, partial | 1 | Payment-method status, decline warnings and promotional-credit balance/expiry `unsupported` by the Ads API; `emptyResultMeaning=not_evidence`. Do not infer healthy billing. |
| `account_budget` | `available`, partial | 1 | `adjustedSpendingLimitMicros` `unavailable` (`never_returned_by_provider`); `emptyResultMeaning=not_evidence`. |

The run reported no operational account failure **among the signals it could observe**, no source truncated at the 200-row cap, and the limitation `window_ends_on_a_partial_day`. It requested 126 days of history starting 2026-08-05: the collector reported the 28-day prior-period and 126-day eight-week-median *request-depth* requirements satisfied. The earliest returned daily row was **2026-09-29**. Requested coverage and observed rows are separate facts: this run cannot establish continuous activity back to August 5, campaign activation dates, or confirmed zero activity in absent bins. PR 2 must use only an independently established active period and evidence-supported zero bins, and otherwise report `baseline_insufficient` or an unknown onset. Partial-day comparisons require equivalent elapsed time or exclusion.

The request audit was one token refresh, 14 Google Ads searches, zero rejected requests and zero mutations. The SQL guard observed eight read-only statements and zero refusals. The script ended `RESULT: collector verified`. This validates bounded, read-only collection and the observed capability matrix; it does not close GADS-008 paid-lead acceptance or GADS-009 production acceptance. PR 2 was separately authorized for development and must treat the unavailable and unsupported billing/tracking fields above as missing evidence, never as healthy-state evidence.
