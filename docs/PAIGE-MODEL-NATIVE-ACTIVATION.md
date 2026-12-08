# Isolated model-native Stage 1 activation

This track uses nine synthetic development briefs and five model cohorts. It makes 45 initial draft requests, with no evaluator or regeneration requests. The Paige pipeline track remains separately blocked. No production database, sender, publisher or social account is imported by this runner. Anthropic is excluded.

## Frozen inputs

- Source fixture manifest SHA-256: `452bf803506a049c0ce48a292dd5c8f178b4ba5d8231b4e46fd4d2fd92b68ffc`.
- Nine-case native freeze SHA-256: `37e71460ecb17a6ae17608f67d6c8407b5c8b73bc35facc1cca953b9a8532a95`.
- Native prompt SHA-256: `7d54d6ed11d5c9bf643d975ad579dc46152d0b7161ca93315c8e423c4a810b27`.
- The twelve held-out fixtures are not selected for this track.

## Remaining account prerequisites

1. Create a dedicated Google AI Studio project/API key and a dedicated OpenAI API project/key for this synthetic benchmark. Do not reuse production keys or grant database, email, social or publishing access. Apply provider-side spend controls no higher than $11 for Stage 1 and $22 for the total development program.
2. On the day of execution, confirm each of the five exact API identifiers and the corresponding text input/output prices in the Google and OpenAI account consoles or official pricing pages. Copy `stage1-pricing-attestation.example.json` to the ignored `stage1-pricing-attestation.local.json`; record the date, reviewer, source URLs, account caps and verified per-million-token rates. The runner rejects absent, expired or mismatched attestation. Promotional Gemini rates must be checked again after December 31, 2026.
3. In a clean local shell, enter only `PAIGE_BENCHMARK_GEMINI_API_KEY` and `PAIGE_BENCHMARK_OPENAI_API_KEY` using hidden input. Never paste keys into chat, commit them, or set them in Render production. `node benchmarks/paige/model-native-stage1.js` performs no generation; it checks the frozen hashes and GETs provider model lists using those dedicated credentials. Its `ready: true` report is required before generation.
4. Confirm that the shell has no production `DATABASE_URL`, Brevo, Buffer, Facebook or other publication capability variables. Check that `benchmarks/paige/runs/` does not already contain a prior ledger or capture needing reconciliation.
5. Run `node benchmarks/paige/model-native-stage1.js --run` only after all prior checks pass. Its durable ledger reserves each request before transport and enforces 270 requests, 1.62 million input tokens, 1,105,920 output tokens and $11 as hard Stage 1 ceilings; the cumulative development ceiling is $22. The native run uses 45 requests within those ceilings and stops on unknown provider outcomes.
6. After the run, use `node benchmarks/paige/build-blinded-review.js`. Keep its `blind-key.json` restricted until human review is recorded. Reviewers compare raw unedited drafts first; factual integrity and governance remain separate hard gates. Cost, latency and reliability are reviewed separately from writing quality.

No Stage 2 transition is automatic. The model-list GET establishes advertised account access, while the first bounded generation response confirms actual generation permission and returned model identity.
