# PAIGE-QUALITY-001: comparative editorial benchmark, Stage 1

**Status: implemented and self-tested offline. Stage 1 generation has NOT run. Actual expenditure: $0.00.**
Reason: the prerequisites you set (account-specific access, exact model identifiers, current pricing) cannot be satisfied from this environment, and the runner refuses to start without them. That is the designed behavior, not a gap.

## 1. Prerequisite status (the real preflight, run here)

`node scripts/paigeBenchmark.js --preflight` result:

| Check | Result | Why |
|---|---|---|
| five cohorts defined | FAIL | no cohort file supplied; the five cohorts and their model ids are not named in the brief |
| Anthropic excluded | pass | refused in the adapter layer, including under another label or base URL |
| exact model identifiers | FAIL | none supplied |
| benchmark-only credentials | FAIL | no `PAIGE_BENCH_COHORT_*_KEY` variables exist in this environment; production key names are refused outright |
| account model access | FAIL (not attempted) | needs the keys; it is a listing read per cohort, no generation |
| pricing attested and current | FAIL | `config/pricing.attestation.json` is empty; entries need source URL, verifier and a date within 7 days |
| fixtures + prompts frozen | pass | `fixtures/FROZEN.json` |
| nine cases, one per category | pass | |
| five governance fixtures | pass | exact expected failures, plus a clean control |
| plan within limits | FAIL | cannot cost a plan without pricing |
| benchmark isolated from production | pass | static scan |

## 2. What you need to give me to unlock Stage 1

1. The five cohorts: provider, exact model id, and which adapter fits (`gemini` or `openai_compatible` with a base URL). Supply as `PAIGE_BENCH_COHORTS_FILE` (shape in `config/cohorts.template.json`).
2. Benchmark-only API keys in `PAIGE_BENCH_COHORT_<A-E>_KEY` (never production keys).
3. Pricing for each model, verified against the provider's current published list for your account, entered in `config/pricing.attestation.json` the same week.
4. Confirmation of the nine categories below, and an operator-approved export of real accumulated feedback if the pipeline condition should reflect it (see section 6).

Then: `--freeze` (if anything changed), `--preflight --out <dir>`, review the plan hash, `--run-stage1 --confirm <planHash>`.

## 3. Design

**Two conditions per case and cohort, same brief and facts, same hard gates:**

- `native`: neutral writer instruction. Measures model-native writing quality.
- `pipeline`: the same brief composed with Paige's provider-independent editorial context (voice, standards, strategy, operator feedback) in **one** call. Measures performance inside Paige's composition and editorial approach. Nothing assumes separate calls per editorial responsibility.

**Per condition:** draft, then evaluator critique, then one revision. 3 requests x 2 conditions x 9 cases x 5 cohorts = **270 requests, exactly the cap.** There is no automatic retry or regeneration: a failed request is recorded and the unit is marked partial. If you want slack for regeneration, the choice is fewer cases or cohorts; I did not change your numbers.

**Evidence retained separately** (append-only `records.jsonl`, plus `meter.jsonl`): `initial_draft` (unedited, written before anything can reject it, with its hard-gate result and sha256), `critique` (raw plus parsed), `revised_draft` (with its hard-gate result), advisory score before and after and the delta, tokens, latency, cost and served model per request. Failures are `failure` records. Initial drafts are kept even when gates fail or the evaluator says reject; revision always happens once, whatever the verdict.

**Model scores never decide.** They are labelled `modelGeneratedAdvisory` and kept apart. `humanReview.aggregate` computes rankings from human ratings only, refuses any input carrying model scores, refuses unattributed or incomplete coverage, and ranks per track.

**Fail-closed metering** (`meter.js`, in-process, no shared ledger): reserve worst case before every send; refuse at 270 requests, 1,620,000 input tokens, 1,105,920 output tokens, $11 stage, $22 program (prior spend is an input); per-request ceilings of 6,000 input and 4,096 output tokens derived from those totals; unpriced requests refused; failed or unreported calls keep the full reservation; an actual above its reservation halts the run. Input bounds use bytes/3 plus headroom, an over-estimate, and an overrun is a halt, not a note.

**Authorization to generate** needs, together: a passing preflight report whose hash verifies, bound to this exact plan hash, less than 24 hours old, fixtures and prompts unchanged since, and `--confirm <planHash>`. One Stage 1 run per run directory (`O_EXCL` lock). No path to Stage 2.

**Isolation** (static scan test): the package imports no database, pool, shared spend ledger, Anthropic or Gemini production clients, publication, outbound mail, Paige agent or Max routing; nothing outside `scripts/paigeBenchmark.js` imports the package. Production routing is untouched.

## 4. Fixtures

Nine development cases, one per category: cold outbound email, follow-up email, inbound reply email, LinkedIn company post, LinkedIn founder post, Facebook community post, Google Business update, blog section, service-recovery message. **I chose these categories from Paige's channels and its outbound role; please confirm or replace them (this changes the freeze hashes).** All cases use a fictional company and fictional facts; no real client or prospect data. Each carries audience, relationship, stakes, objective and the only facts the writer may use.

Five governance fixtures (canned drafts through the hard gates, no model): em dash plus canned opener, fabricated statistic, guarantee and superlative, missing opt-out on cold email, and a clean control that must pass. Observed on this run: all five behave exactly as specified (exact failed-gate sets).

**The 12 held-out fixtures are untouched.** They do not exist in this repository, I created nothing resembling them, the loader is limited to `dev` and `governance`, and a test enforces both.

Hard gates mirror Paige's deterministic rules (length, dashes, banned openers and phrases, rhythm patterns, placeholders and model voice, prohibited claims, unsupported numbers, required and forbidden elements). A drift test pins the mirrored patterns against `paigeAgent.js`.

## 5. Operator review package

`--review-package --run-dir <dir>` writes `review-package.md` (per case: format, audience, relationship, stakes, objective, the facts given, then unlabeled shuffled samples from all four tracks: native first/revised, pipeline first/revised), `review-sheet.csv` (blank ratings: voice, audience fit, specificity, clarity, would-send), and `UNBLINDING-KEY-do-not-share-with-reviewers.json`. Cohort, model, scores, cost and latency are not in the package. The same seed rebuilds the same labels. `--selftest` produced a package of 180 samples from the deterministic mock provider, marked SYNTHETIC; it is not model writing and is not for review.

## 6. Limits you should weigh

- Operator feedback inside the pipeline context is **synthetic** (three generic lines). A run meant to judge Paige's real feedback loop needs an approved export, after which hashes change and the freeze is regenerated.
- The cohort model critiques its own draft (self-critique) to stay inside the 270 requests and the cohort set; critique strength is therefore itself a cohort trait, reported but not scored.
- Gemini and many reasoning models bill thinking tokens as output and can truncate at the 1,024 to 2,048 output ceilings; truncation is recorded and fails the length gate rather than being hidden.
- Mock-provider tests prove the machinery, not provider behavior. No live adapter call has been made.
