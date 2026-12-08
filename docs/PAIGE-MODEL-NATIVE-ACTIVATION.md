# Isolated model-native Stage 1 activation

This first experiment uses nine synthetic development briefs and five model cohorts: **45 unedited drafts** for blinded human comparison. The previously proposed 180 blinded samples are not part of this run. Evaluator calls and revisions require a separate authorization and budget decision. The first run alone produces a complete side-by-side package with the task context, all drafts, hard-gate fields and editorial score fields. The Paige pipeline track remains separately blocked. No production database, sender, publisher or social account is imported by this runner. Anthropic is excluded.

## Frozen inputs

- Source fixture manifest SHA-256: `452bf803506a049c0ce48a292dd5c8f178b4ba5d8231b4e46fd4d2fd92b68ffc`.
- Nine-case native freeze SHA-256: `37e71460ecb17a6ae17608f67d6c8407b5c8b73bc35facc1cca953b9a8532a95`.
- Native prompt SHA-256: `7d54d6ed11d5c9bf643d975ad579dc46152d0b7161ca93315c8e423c4a810b27`.
- The twelve held-out fixtures are not selected for this track.

## Remaining account prerequisites

1. Create a dedicated Google AI Studio project/API key and a dedicated OpenAI API project/key for this synthetic benchmark. Do not reuse production keys or grant database, email, social or publishing access. Set and verify available provider-side spending controls for each benchmark account/project, and record their configured values. The local Stage 1 budget is $11 and the entire development authorization is $22; provider-side controls are an independent safeguard.
2. On the day of execution, confirm each of the five exact API identifiers and the corresponding text input/output prices in the Google and OpenAI account consoles or official pricing pages. Copy `stage1-pricing-attestation.example.json` to the ignored `stage1-pricing-attestation.local.json`; record the date, reviewer, source URLs, account caps and verified per-million-token rates. The runner rejects absent, expired or mismatched attestation. Promotional Gemini rates must be checked again after December 31, 2026.
3. In a clean local shell, enter only `PAIGE_BENCHMARK_GEMINI_API_KEY` and `PAIGE_BENCHMARK_OPENAI_API_KEY` using hidden input. Never paste keys into chat, commit them, or set them in Render production. `node benchmarks/paige/model-native-stage1.js` performs no generation; it checks the frozen hashes and GETs provider model lists using those dedicated credentials. Its `ready: true` report is required before generation.
4. Confirm that the shell has no production `DATABASE_URL`, Brevo, Buffer, Facebook or other publication capability variables. Check that `benchmarks/paige/runs/` does not already contain a prior ledger or capture needing reconciliation.
5. Run `node benchmarks/paige/model-native-stage1.js --run` only after the shared preflight reports ready. Its durable local ledger reserves before transport and applies ceilings of 270 requests, 1.62 million input tokens, 1,105,920 output tokens and $11 for Stage 1; the cumulative development limit is $22. This first run makes only 45 requests. Reservations are conservative local estimates, **not an absolute provider billing guarantee**. Reconcile the provider invoices and usage before authorizing any further stage. Unknown provider outcomes stop the run.
6. After the run, use `node benchmarks/paige/build-blinded-review.js`. It needs only the 45 captured drafts; it makes no editorial model request. Keep its `blind-key.json` restricted until human review is recorded. Reviewers compare raw unedited drafts first; factual integrity and governance remain separate hard gates. Cost, latency and reliability are reviewed separately from writing quality.

## Exact credential and access check

From the repository root, use a local shell that has no production service environment loaded. Obtain the two dedicated keys from their provider consoles. In that shell, enter them without echoing them or saving them to a file:

```bash
cd /path/to/pulseforge-leadgen
umask 077
read -r -s -p 'Dedicated Google benchmark API key: ' PAIGE_BENCHMARK_GEMINI_API_KEY; printf '\n'
export PAIGE_BENCHMARK_GEMINI_API_KEY
read -r -s -p 'Dedicated OpenAI benchmark API key: ' PAIGE_BENCHMARK_OPENAI_API_KEY; printf '\n'
export PAIGE_BENCHMARK_OPENAI_API_KEY
node benchmarks/paige/stage1-preflight.js
```

The preflight and runner use the same readiness gate. The preflight uses model-list GET requests, not generation. Its `accountAccess` must list all three frozen Gemini identifiers and both frozen OpenAI identifiers. An initial `pricing_attestation_missing` blocker is expected. Record current per-million input and output token rates, prior development expenditure, and the actual provider-side controls in a local copy of `benchmarks/paige/stage1-pricing-attestation.example.json` named `benchmarks/paige/stage1-pricing-attestation.local.json`. Rerun the preflight and require `modelNativeBlockers` to be empty. Then run `node benchmarks/paige/model-native-stage1.js` and require `ready: true`. Model-list access does not prove a generation request will succeed or that a returned model will match; the runner checks returned identity during its bounded run. If any identifier, price, quota, credential or isolation check differs, stop and revise the reviewed plan before a paid request. Unset both keys after the session.

No Stage 2 transition is automatic. The model-list GET establishes advertised account access, while the first bounded generation response confirms actual generation permission and returned model identity.
