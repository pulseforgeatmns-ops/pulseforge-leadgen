# Evidence Reader request compatibility probe

The first live evaluation at commit `4d87d095` stopped after one HTTP 400. Its
artifact retained `http_400` but discarded the Anthropic error body and request
ID, so the precise rejected field cannot be recovered from that artifact.
Model preflight proved that the ID was visible to the dedicated key; it did not
validate a Messages request.

The request uses `@anthropic-ai/sdk` 0.90.0 `messages.create` with
`claude-sonnet-5-5`, `max_tokens: 3000`, a cached text system block, one user
message containing the bounded page, and `output_config` containing `effort:
low` and the unchanged `READING_OUTPUT_SCHEMA` as `format: {type: json_schema,
schema}`. The installed SDK accepts and serializes this shape in a mocked
transport test. The schema passes the documented explicit keyword and union
limits, though provider grammar compilation or account-specific support cannot
be proven offline. No schema or acceptance threshold was loosened.

The new `--probe` path sends the same first corpus request, at most once, with
SDK retries disabled. It requires the dedicated evaluation credential and
`--confirm-paid`, refuses a ceiling above $0.07, and reserves the entire
$0.062804 worst-case request before dispatch. Failed and uncertain attempts keep
their full reservation. It reports only status, bounded provider error type and
message, request ID, and spend state. It does not grant full evaluation
acceptance. The command is prepared but must not be run without separate paid
call approval:

```sh
SCOUT_EVAL_ANTHROPIC_API_KEY=<dedicated evaluation key> \
node scripts/scoutEvidenceReaderEval.js --probe \
  --model-id claude-sonnet-5-5 --max-usd 0.07 --max-calls 1 \
  --confirm-paid --preflight --out artifacts/scout-evidence-reader-eval
```

If Anthropic rejects this probe, use the recorded `providerError.message` and
`providerError.requestId` to make the smallest request-compatible correction.
Only then consider a separately authorized full 41-page evaluation.
