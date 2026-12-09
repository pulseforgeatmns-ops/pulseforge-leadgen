# Paige Sol writer and Editorial Intelligence V2

This change is review-only. It does not deploy, set Render variables, publish content, send outreach, or authorize paid generation during development.

## Routing and coverage

Paige's public-facing social drafts, including LinkedIn Page/Personal, Facebook, Google Business Profile, and blog, pass through `createDraft` or `createLinkedInDraft` in `paigeAgent.js`. Governed first-touch outreach passes through `composeGovernedOutreach` in `services/paigeGovernedOutreachComposer.js`. All three calls append the same `utils/paigeWriting.js` editorial layer while retaining their existing channel, client, evidence, and output-format instructions. The social evaluator retains its separately configured model and does not receive this writing layer. No separate canonical Paige customer-update composer exists in this repository; this change does not invent one.

The OpenAI route is selected only for Paige writer requests naming `gpt-6.2-sol` or `gpt-6.1-terra`; `gpt-6.1-terra` remains an explicit alternative. Other agents continue using their existing provider selection. The adapter uses the Responses API with `store:false`, no tools, no automatic retries, and an explicit output cap. A non-completed response, unexpected returned model, or empty public text fails closed. It does not send or publish.

## Activation and rollback

The default Paige writer remains `claude-opus-5-5` until a separate production review authorizes routing. `PAIGE_SOL_WRITER_ENABLED` must be exactly `true` before a configured Sol or Terra writer request can reach OpenAI. The flag defaults off. Production activation requires the operator to verify the OpenAI key, model access, provider spend policy, expected cost, and a dry-run draft under the existing approval gates before setting:

```text
PAIGE_WRITER_MODEL=gpt-6.2-sol
PAIGE_SOL_WRITER_ENABLED=true
```

Do not change `PAIGE_EVALUATOR_MODEL` for this rollout. `LLM_PROVIDER_PAIGE` still governs non-OpenAI Paige calls; the explicit Paige writer model selects the OpenAI route. No other specialist variables change.

To roll back, set `PAIGE_SOL_WRITER_ENABLED=false` first, then restore the prior `PAIGE_WRITER_MODEL` value. Any pending Sol request then fails closed; there is no automatic Terra or other-model fallback. Keep normal human approval, evidence checks, and outbound/publication gates in force. Review saved draft artifacts before resuming generation under the prior model.

## Verification and limits

Focused offline tests cover model isolation, activation gating before construction, request shape, returned-model checks, the shared editorial layer in social and governed outreach, and the existing governance suite. These tests do not establish that the writing is better; the completed human comparison informs the editorial instructions, and human review remains required for future drafts. The layer asks Paige to preserve purpose, offer recipient value, distinguish facts from possibilities, keep customer ownership, and avoid formulaic structure. It does not require fixed openings or paragraph counts.

The OpenAI adapter uses `reserveApiCall` and `settleApiCall` in the shared `api_usage_events` ledger. The provider allowlist migration adds `openai` without seeding a policy. Reservation requires an existing tenant in `clients`, a current operator-managed OpenAI policy with daily and monthly USD limits, and approved model pricing. Limits count each tenant's reservations and settled usage separately. A failed transport, unknown response, missing usage, or model mismatch keeps the reservation open for operator reconciliation; there is no retry or automatic fallback. Settlement uses the provider's input and output tokens and the approved standard text rates. Cached input is conservatively priced at the full input rate.

Before a separate activation decision, the operator must verify current model pricing and explicitly set `PAIGE_OPENAI_PRICING_APPROVED_MODELS` to the approved exact model name(s), create a bounded `openai` policy through the existing policy interface, and verify tenant identity and the OpenAI credential. The code rates are the benchmark's 2026-12-09 standard text estimates: Sol $2 input / $10 output and Terra $1 input / $5 output per million tokens. This PR does not approve those rates for production or activate the route.
