# PAIGE-QUALITY-001: comparative editorial benchmark, Stage 1

**Status: implemented and self-tested offline. Stage 1 generation has NOT run. Actual expenditure: $0.00.**
No model API has been called. Anthropic is excluded and refused in code.

## 1. Blockers (specific)

| # | Blocker | Evidence | Needed to clear |
|---|---|---|---|
| B1 | **PAIGE-P0-002 archive not accessible.** `/workspace/paige-audit/work/paige-p0-002-review.tar.gz` does not exist here (no `/workspace`; no attached computer folders; no PAIGE-P0-002/003 session in the account's session list). Integrity (expected SHA-256 `4c161c46...1cdbf1`) was therefore **not verified** and the fixtures were **not reconciled**. No fixture was substituted. | `node scripts/paigeBenchmark.js --verify-archive` exits 1 with `archive_not_found` | Place the archive in this environment, then run section 2 |
| B2 | No benchmark API keys; account model access, availability and pricing unverified | preflight checks `credentials_present_and_isolated`, `account_model_access`, `pricing_attested_current` fail | Section 4 and 5 |
| B3 | Operator-feedback decision not made | preflight `operator_feedback_decided` fails | Section 6 |

Current fixtures were authored from your category list, not recovered from P0-002. **Until B1 clears they must be treated as a stand-in for the original ones.** Their hashes are frozen, but a Stage 1 run on them would not be continuous with P0-002.

## 2. Archive continuity (runs the moment the archive is present)

```
node scripts/paigeBenchmark.js --verify-archive [--archive <path>] --extract-to <new empty dir>
node scripts/paigeBenchmark.js --reconcile-manifest <extracted original fixture manifest>.json
```
`--verify-archive` checks the SHA-256, rejects unsafe member paths, counts held-out members, and extracts with no ownership and **without any held-out member**. `--reconcile-manifest` reports ids and categories only in the original, only in the current set, and identical ids; held-out entries are counted and never listed. Differences are reported, not auto-resolved. Both fail with a named blocker (`archive_not_found`, `archive_hash_mismatch`, `archive_unreadable`, `archive_has_unsafe_paths`) and never fall back. The 12 held-out fixtures remain unreachable: the development loader is limited to `dev` and `governance` and exports no generic directory loader (tested).

## 3. Cohorts, exact identifiers, availability and pricing

`packages/paige-benchmark/config/cohorts.stage1.json`, used exactly as specified, never substituted:

| Cohort | Provider | API identifier |
|---|---|---|
| google_gemini_3_1_flash_lite | Google | `gemini-3.1-flash-lite` |
| google_gemini_3_8_flash | Google | `gemini-3.8-flash` |
| google_gemini_3_1_pro_preview | Google | `gemini-3.1-pro-preview` |
| openai_gpt_6_1_terra | OpenAI | `gpt-6.1-terra` |
| openai_gpt_6_2_sol | OpenAI | `gpt-6.2-sol` |

**Not verified.** Verification is an account-specific listing read (`GET /v1beta/models/<id>` and `GET /v1/models/<id>`) that needs your keys; preflight does it and fails that cohort if the id is absent. A public web search this session was partial and conflicting, so **none of it is entered in the pricing attestation**: [Gemini pricing page](https://ai.google.dev/gemini-api/docs/pricing) (flash-lite listed at $0.25 in / $1.50 out per million; no usable figure found for gemini-3.8-flash; gemini-3.1-pro-preview figures conflicted across sources), [OpenAI pricing page](https://developers.openai.com/api/docs/pricing) (third-party pages quote gpt-6.1-terra at $1/$5 and the OpenAI table lists gpt-6.2-sol at $2/$10, with an unlabelled second gpt-6.2-sol tier and an OpenAI help-center note that Terra/Sol may be limited to ChatGPT Work and Codex rather than the API). Treat those as leads only. Enter pricing in `config/pricing.attestation.json` per cohort (exact model id, per-million input and output rates, https source, verifier, date within 7 days of the run); long-context or tiered rates must be entered at the higher tier or the plan refuses.

## 4. Secure credential configuration

Never paste a key into chat, a file in the repository, or a Render production variable. Use the benchmark environment's Network secrets (stored host-scoped and injected by the egress proxy; the process never holds the real key):

1. In the cloud environment settings (environment menu in the session title bar, then Edit), under **Network secrets**, add a bearer credential for `generativelanguage.googleapis.com` (header `x-goog-api-key`, no prefix) and one for `api.openai.com` (Authorization: Bearer). Saving a secret also allows that host.
2. Add two plain environment variables with **dummy** values so the adapters start: `PAIGE_BENCH_GOOGLE_API_KEY=proxy-managed`, `PAIGE_BENCH_OPENAI_API_KEY=proxy-managed`. These names are benchmark-only; the adapter layer refuses `GEMINI_API_KEY`, `OPENAI_API_KEY` and `ANTHROPIC_API_KEY`.
3. Use keys scoped to a dedicated benchmark project with a provider-side budget at or below your ceiling, so a bug cannot exceed the approved spend even outside the in-process meter.
4. Start a new session; run `node scripts/paigeBenchmark.js --preflight` (read-only listing reads, no generation). Rotate the keys after Stage 1.

## 5. Categories and production-path status

The original nine are preserved. Each fixture records whether Paige has a production path for it (with file evidence), and the review package prints that status. **Unsupported paths are benchmarked as writing quality only and are not presented as existing Paige capabilities.**

| Category | Paige production path |
|---|---|
| cold_acquisition | supported (outbound COLD lifecycle copy; client-scoped to Anchor and Babrun) |
| trigger_event_outreach | **unsupported in Paige** (trigger-event research is Scout's; no Paige path accepts a trigger event) |
| relationship_development | **unsupported in Paige** (no nurture path; only a hold reason exists) |
| follow_up | supported (lifecycle stages; client-scoped) |
| executive_linkedin | supported (`linkedin_personal`) |
| organic_social | supported (facebook_page, google_business, organic planner) |
| paid_advertising | **unsupported in Paige** (paid acquisition is Penny's; no Paige ad-copy path) |
| customer_communication | **unsupported in Paige** (`PaigeCustomerCopy` is prospect-facing outbound only) |
| long_form_content | supported (blog) |

For unsupported categories, the `pipeline` condition tests Paige's editorial standards on a task Paige does not perform today, which is a decision input for building the path, not evidence the path works.

## 6. Operator feedback

The real condition uses **no synthetic feedback**. Feedback enters only as an operator-approved export (`PAIGE_BENCH_OPERATOR_FEEDBACK_FILE`: JSON array of strings or `{note}`; items flagged `synthetic` are refused). Its SHA-256 is bound into the plan hash and every record. If you decide to run without it, set `PAIGE_BENCH_OPERATOR_FEEDBACK=none` and the section is omitted and the runs say so; with neither set, preflight fails. Synthetic text exists only in `tests/syntheticFeedback.js`, and a test asserts it appears in no production module.

## 7. Request accounting

Limits unchanged: 270 requests, 1,620,000 input tokens, 1,105,920 output tokens, $11 stage, $22 program (Stage 2 needs separate approval and is unreachable).

| Quantity | Count | Derivation |
|---|---|---|
| case/model combinations | **45** | 9 categories x 5 cohorts (the original count) |
| conditions | 2 | `native` (neutral writer instruction) and `pipeline` (same brief plus Paige's editorial context, one call) |
| experimental units | **90** | 45 x 2 |
| requests per unit | 3 | first draft, evaluator critique, one revision |
| requests | **270** | 90 x 3, exactly the ceiling |
| independent first drafts | **90** | one per unit; no draft depends on any other |
| critiques | 90 | each reads its own unit's draft |
| revisions | **90** | **dependent**: each is derived from its own first draft plus its critique |
| blind samples | **180** | 90 first drafts + 90 revisions |

So the 180 samples are **not** 180 independent writing samples: 90 are independent drafts and 90 are revisions of them. The review package keeps them apart (Part A independent first drafts, Part B revisions, shuffled separately; a revision is never shown beside its source). Writing-quality comparison between models should rest on Part A; Part B measures how much each model's critique-and-revise loop adds. Asserted by `tests/corrections.test.js`.

**No automatic retries or regeneration.** The plan consumes the whole ceiling, so none is possible. A failed request is appended as a `failure` record (step, error, HTTP status) and listed in `stage1-summary.json` under `failures`, with `partial` units and `unattemptedUnits` if the meter halts the run. Initial drafts are persisted before any evaluation, and kept whatever the gates or evaluator say. Nothing is replaced when a request fails; the unit is simply incomplete and reported as such.

## 8. Design recap

Fail-closed meter (in-process; reserves worst case before each send; refuses at any cap; unpriced requests refused; failed calls keep their reservation; reservation overrun halts), frozen fixtures and prompts (`fixtures/FROZEN.json`), hard gates mirroring Paige's deterministic rules (drift-tested), model scores recorded as advisory only, winners computed from human ratings only, one Stage 1 run per run directory, no path to Stage 2, no import of any production persistence, outbound, publication or routing (static scan and import tests).

## 9. Exact steps to begin real Stage 1 generation

1. Provide the P0-002 archive in this environment; run section 2; resolve any fixture differences with you; re-freeze with `--freeze` if fixtures change (hashes change, visibly).
2. Configure credentials per section 4; start a new session.
3. Enter attested pricing per section 3.
4. Decide operator feedback per section 6.
5. `node scripts/paigeBenchmark.js --preflight --out <dir>`: every check must pass (it also verifies each exact model id on your account and that the plan, costed at your pricing, fits 270 requests / the token caps / $11).
6. Review the plan hash and worst-case cost in `preflight.json`.
7. `node scripts/paigeBenchmark.js --run-stage1 --run-dir <dir> --preflight-file <dir>/preflight.json --confirm <planHash>`.
8. `--review-package --run-dir <dir>`; give reviewers only `review-package.md` and `review-sheet.csv`; keep the unblinding key separate; `--aggregate` ranks from human ratings only.

Limits to weigh: the cohort model critiques its own draft; reasoning models bill thinking tokens as output and may truncate at the output ceilings (recorded and gated, not hidden); mock-provider tests prove the machinery, not provider behavior.
