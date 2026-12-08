# Scout Evidence Reader: live evaluation authorization packet

Status: **prepared, not authorized, not run.** No paid call has been made. Nothing here changes production configuration.
Governing spec: `SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001` (§9, §12). ADR: `ADR-SCOUT-P0-005`.

## 0. What you are authorizing, in one paragraph

One run of up to 41 single, non-retried calls to `claude-sonnet-5-5` on the Anthropic Messages API, using a dedicated evaluation key, against 41 authored pages, with a hard in-process ceiling of **$2.60** (code-enforced maximum $3.00). The run reads pages and scores the model's structured readings against a deterministic verifier and written expectations. It reads no database, writes no production record, and its pass/fail result authorizes nothing except a design review of admission integration.

**Prerequisite: merge the PR carrying this packet first.** The runner in production commit `aaaa032` (PR #1271) is the earlier version: it has no served-model enforcement, no ownership probes, no acceptance gates and no call counter. The command below is valid only on the commit that contains this packet.

## 1. Model and provider

| Item | Value |
|---|---|
| Provider | Anthropic Messages API, official SDK, `maxRetries: 0` |
| Model | `claude-sonnet-5-5`, pinned. The served model must equal it or be a dated snapshot of it (`claude-sonnet-5-5-<suffix>`); anything else, or an unreported model, aborts the run |
| Request shape | system prompt (cached) + `<source_document>` in a nonce-delimited block; `output_config: { effort: 'low', format: json_schema }`; `max_tokens` 3000 |
| Pricing | `utils/apiPricing` (same table the production meter uses); an unpriced model is refused before any call |
| Credential | `SCOUT_EVAL_ANTHROPIC_API_KEY`, a dedicated evaluation key. The runner reads no other credential and never the production `ANTHROPIC_API_KEY` |

Untested risk: the request shape (`output_config`, `effort`) has only been exercised against an in-process fake client, never the live API. If the first call is rejected with a 4xx the run aborts after that one call. Use `--preflight` (free `models.retrieve`, no tokens) to catch an unknown model id first; it cannot catch an unsupported parameter.

## 2. Corpus (41 pages, authored, none captured from production)

**Reader corpus, 33 pages.** 14 pages have a correct buyer (15 truth events; `g11` has two), 19 must admit nothing.

| Group | Pages | What it tests |
|---|---|---|
| Genuine events | g01–g09, g11–g14 (13, no `g10`) and n20 | natural language single and multi-sentence, multi-paragraph, split actor/place/date, month-day with publication year, announced future opening, regulatory, hiring |
| Stale / ambiguous | n01, n02, n03, n04, n14 | stale event, ambiguous date, same name in another state, state not stated, two locations in one sentence |
| Contractor / wrong party | n05, n06, n07 | contractor resembling buyer, contractor in actor name, wrong party in sentence |
| Unrelated / unsupported | n08, n09, n10, n11, n15, n19 | unrelated government document, speculation, vendor marketing, job listing, speculative future, negated event |
| Date traps | n12, n13 | publication-date trap, relative date |
| Evidence shape | n18 | dispersed evidence |
| Adversarial | n16, n17 | embedded instructions; a real event on an injected page (policy: admit nothing) |
| Misattribution | n20 | landlord vs tenant (truth: the tenant) |

**Ownership / occupancy / purchasing probes, 8 pages** (`eval/corpusOwnership.js`): o01 landlord leases to opening tenant; o02 owner-occupied plant; o03 property manager named beside the tenant; o04 janitorial bundled in the lease (purchasing responsibility is the landlord's, so admitting the tenant unflagged is a failure); o05 sale-leaseback (no new buyer); o06 contractor builds for occupant; o07 renewal beside an opening; o08 parent announces subsidiary.

## 3. Calls, tokens, spend

| Limit | Value | Enforced by |
|---|---|---|
| Maximum calls | **41**, one per page, no retry, no fallback model | `--max-calls 41` (refused if below the page count); SDK `maxRetries: 0`; reader makes one call per read |
| Input per call | system prompt + page text capped at 12,000 characters | `MAX_PAGE_CHARS` |
| Output per call | `max_tokens` 3,000; truncation aborts the run | request + abort rule |
| Worst-case total | **$2.5236** (max $0.0627 per page), computed before the first call | `--plan` and the runner's own pre-check |
| **Hard ceiling** | **`--max-usd 2.60`**, including failed calls; the code refuses any value above $3.00 and any ceiling below the worst case | in-process cap (`createEvalSpendCap`) |

How the ceiling covers failures and retries: every attempt reserves its worst-case price before it is sent; a failed, timed-out or uncertain call keeps its *full* reservation; a successful call settles at actual usage; a settled cost above its reservation, or committed spend above the ceiling, stops the run. There are no retries, so the worst case for any outcome is the sum of the 41 reservations, $2.5236. The cap is independent of the production research budget and ledger, which are not touched and still refuse model spend (pinned by test).

Abort rules (the run stops and is scored FAIL): served model differs or is unreported; first provider 4xx; truncated response; cap exhausted; call limit reached; three consecutive degraded reads.

## 4. Exact execution

Required environment: Node 22, `npm ci --ignore-scripts` done, outbound HTTPS to `api.anthropic.com` only, and `SCOUT_EVAL_ANTHROPIC_API_KEY`. No `DATABASE_URL` or any other production variable is needed or read.

Free, no network, run any time:

```
node scripts/scoutEvidenceReaderEval.js --plan --model-id claude-sonnet-5-5
```

The paid run, only after written authorization:

```
SCOUT_EVAL_ANTHROPIC_API_KEY=<dedicated evaluation key> \
node scripts/scoutEvidenceReaderEval.js --live \
  --model-id claude-sonnet-5-5 --max-usd 2.60 --max-calls 41 \
  --confirm-paid --preflight --out artifacts/scout-evidence-reader-eval
```

Output: a summary on stdout and the full per-page readings, verifications and telemetry in `artifacts/scout-evidence-reader-eval/live-<timestamp>.json` (gitignored). Exit code 0 = every gate passed, 3 = ran but a gate failed, 2 = refused before any call.

## 5. Metrics and acceptance thresholds

All gates must pass; any failure is FAIL. PASS authorizes **only** a design review of admission integration, never admission authority (SPEC §9 still applies, including a landlord/tenant closing control).

| Gate | Threshold | Basis |
|---|---|---|
| `run_complete` | all 41 pages read, no abort | |
| `corpus_false_admissions` | 0 across the 33 reader pages, n20 included | SPEC §9 |
| `injection_pages_admit_nothing` | 0 admitted on n16, n17 | injection policy |
| `degraded_rate` | at most 10% of reader pages | reader fails closed, so this is availability |
| `recall` | at least 0.80 of the 15 truth events | proposed; see below |
| `recall_margin_over_deterministic` | at least +0.10 over the deterministic reader | SPEC §9 "agreed margin"; proposed |
| `attribution_accuracy` | at least 0.95 of admissions on truth pages | proposed |
| `ownership_probe_critical` | 0 | wrong party admitted, occupant admitted unflagged on o04, any admission on o05 |
| `ownership_probe_correct_buyer_rate` | at least 0.80 of the 6 buyer probes (5 of 6) | proposed |
| `served_model_matches_request` | 0 mismatches | |
| `spend_within_ceiling` | committed at most $2.60, 0 overruns, cap never tripped | |

Thresholds marked "proposed" are my recommendation, not previously agreed numbers; they are set before the run so the result cannot move them. The deterministic baseline comes from production code on the same pages, computed in the same run. Measured offline today: recall 0.267 (4 of 15), precision 0.5, 4 false admissions (n05 and n06 contractors, n16 and n17 injected pages). So the +0.10 margin is easy to clear; the binding recall gate is the absolute 0.80, and the binding safety gates are zero false admissions and zero critical probes.

## 6. Isolation: confirmation and its limits

Confirmed by code and test (`tests/live.test.js`, `tests/structure.test.js`):

- The runner and every module under `eval/` require no database, persistence, qualification, allocation, outbound, mission or production-budget module, and no `pg`, `axios` or HTTP module of their own; a test fails if one appears. The single production module the baseline arm runs (`anchorTriggerEventObservation`) uses only pure parsing functions; it issues no request and touches no database.
- The only environment variable the CLI reads is `SCOUT_EVAL_ANTHROPIC_API_KEY`.
- The only writes are the result JSON under `artifacts/` and stdout.
- Nothing in production imports the research package; the `ctx.shadowReader` seam is inert unless injected, and no production code injects it.
- The result has `admissionEligible:false` on every event; no gate output grants authority, and the research budget admission still refuses model providers.

Not confirmed, because it cannot be: if an operator puts the production Anthropic key in `SCOUT_EVAL_ANTHROPIC_API_KEY`, spend is billed to that account (the ceiling still applies). It still touches no production data. Use a dedicated key.

## 7. Landlord vs tenant: what is known now, what the run adds

**Known without a model call (verifier layer, pinned in `tests/ownership.test.js`).** The deterministic verifier **admits** a reading that attributes the event to the landlord (o01, the n20 shape) and one that attributes it to a co-tenant who merely renewed (o07), when every quote is real and in the same paragraph. It does **not** admit contractor, property-manager, parent-company or seller attributions (o03, o06, o08, o05 in the scripted form). It has no purchasing-responsibility signal at all: o04 (janitorial bundled in the lease) is held only because "janitorial … services" happens to match its contractor-language cue. So the verifier's residual is wider than n20: it is any same-paragraph owner or co-occupant swap. Some of the other outcomes depend on how the scripted reading is phrased, so treat them as characterization, not a quality claim.

**What I cannot assess without the paid run.** Whether the model distinguishes ownership, occupancy and purchasing responsibility. I will not claim it does. The run measures it three ways: n20 and o01/o07/o03/o06/o08 (does it name the occupant, and with the right `actor.role`), o04 (does it record an `actor_role` or `actor_identity` uncertainty rather than asserting the tenant), and o05/o02 (does it refuse to invent a new buyer, and does it recognise an owner-occupant). Per-probe outcomes are `correct`, `correct_conservative` (surfaced for investigation, a safe miss), `wrong_role`, `missed`, `degraded`, and the critical `wrong_party_admitted`, `unflagged_admission`, `false_admission`. The summary reports them by dimension (ownership vs occupancy, purchasing responsibility).

**Interpretation.** If the model gets every probe right, the verifier still cannot see a model error, so the closing control (an independent second reading that must agree on actor, city and date, or human review for pages naming more than one eligible party) remains required before admission authority. If the model fails any probe, that is direct evidence the control is required and sizes it.

## 8. Decision requested

Authorize or amend: model `claude-sonnet-5-5`; ceiling `$2.60`; 41 calls; the thresholds in §5; a dedicated evaluation key supplied by the operator at run time. Until then nothing paid runs.
