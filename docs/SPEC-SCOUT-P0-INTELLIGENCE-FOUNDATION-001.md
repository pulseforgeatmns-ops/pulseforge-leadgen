# SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001 — Scout research intelligence foundation

Status: first vertical slice. **Shadow only, default-off, nothing wired to production.** No live model call, production write, paid research, deployment, outbound activation, scheduling change or qualification change is part of this release.

Decision record: `docs/adr/ADR-SCOUT-P0-005_Model_Driven_Research_Intelligence.md`.
Evaluation results (generated): `docs/SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001-EVAL-RESULTS.md`.
Code: `packages/scout/research/`, `scripts/scoutEvidenceReaderEval.js`, seam in `services/anchorTriggerEventSourceInvestigation.js`.

## 1. Target architecture

One research agent, one set of contracts, deterministic authority at every boundary. Models propose; deterministic code disposes.

```
Max delegation (objective + buyer rationale + constraints)          [existing; rationale fields are a later slice]
  → Research Planner        (model)  hypotheses, ranked search intents          [§8, not in this release]
  → Authority/budget gate   (existing, deterministic) admits each step
  → Tool executors          (existing Serp, page fetch)
  → Evidence Reader         (model)  structured, quoted observations            [THIS RELEASE, shadow]
  → Evidence Verifier       (deterministic) contextual support from page text   [THIS RELEASE]
  → Qualification           (existing, unchanged)
  → Reflection              (model)  why a strategy yielded or failed           [§8]
  → Research memory         (durable, tenant-scoped; informs planning only)     [§8]
```

Existing capability reused, not duplicated: the research budget admission and funnel, the scheduler's coverage ledger, the identity/geography/freshness helpers, `utils/apiPricing`, the Max interpretation pattern (provider port, explicit model, schema-validated output, fail-closed degradation, in-process eval spend cap). There is no second orchestrator: the Reader runs inside the existing per-hit investigation (`investigateSerpHit`) through one injected seam.

## 2. What was built

| Module | Role |
|---|---|
| `contracts.js` | Closed vocabularies, `READING_OUTPUT_SCHEMA`, strict validator (`validateReading`): unknown fields, bad enums, missing quotes, verdict/event mismatch all reject the whole reading. The reader can never emit `active_purchasing_or_renewal` (procurement keeps its own authoritative lane). |
| `SourceText.js` | Paragraph model and quote locator. Offsets are computed by the verifier, never taken from the model. A quote must be verbatim (typography/case only), contiguous, inside one paragraph, ≥ 3 words / 15 chars. |
| `EvidenceVerifier.js` | Deterministic authority (§5). Statuses: `verified` / `needs_investigation` / `rejected`. Output is always `shadow:true, admissionEligible:false`; only `verified` events carry an observation shaped like the existing qualification input. |
| `prompt.js`, `providers.js` | Untrusted-source prompt (delimited, nonce, embedded delimiters neutralized), no tools, constrained JSON output; Anthropic adapter behind a provider port with `estimateUsd` (null ⇒ unpriced ⇒ refused). |
| `EvidenceReader.js` | Fail-closed read: configuration → budget authorization → pricing → one reservation → one call (no retry) → settle → parse → validate → verify. `createResearchBudgetPort` adapts the research budget admission. |
| `ShadowEvidenceReader.js` | Runs the deterministic reader and the Evidence Reader on the same page and emits a comparison record (`admitted:false`, no page text, hashed page key) to an injected sink. Switches `SCOUT_EVIDENCE_READER_SHADOW=true` **and** `SCOUT_EVIDENCE_READER_MODEL=<id>`; both default off. |
| `eval/*`, `scripts/scoutEvidenceReaderEval.js` | Corpus, harness and CLI (`--offline` default, `--plan`, guarded `--live`). |
| Seam | `ctx.shadowReader` in `investigateSerpHit`, forwarded by `opts.shadowReader` in the trigger public-web adapter. When absent (always, in production) behavior is unchanged; when present its record is attached to the outcome as `shadowReading` and never read by extraction, qualification, allocation or spend. A throwing shadow reader changes nothing (tested). |

## 3. The Evidence Reader contract (summary)

One reading per page: `verdict` (`events_found` / `no_event` / `insufficient_evidence`), `documentType`, `sourceContainsInstructions`, `publicationDate{value,quotes}`, up to 5 events. Each event separates:

- **actor** (name, role: owner/operator, tenant/occupant, contractor/vendor, regulator, reporter, other; quotes),
- **eventStatement**, **facility** (kind, description, quotes), **place** (city, state, quotes),
- **eventDate** (`value` + `basis`: stated / month-day-with-verified-publication-year / relative / not stated; quotes) — publication date is a separate field,
- **observedFacts** (each with quotes) vs **derivedConclusions** (must cite fact ids, labelled `derived_not_evidence`),
- **uncertainties** (blocking or not), **missingEvidence**, **contradictions**, **followUp** proposals, and the model's own **confidence** (which grants nothing).

## 4. Evidence verification design

Verbatim quotation is necessary but not sufficient. The verifier answers, per event, "does the page *as a whole context* support this claim?" using only the page and fixed rules.

## 5. Verification rules

Hard (event rejected):

| Rule | Code(s) |
|---|---|
| Every quote exists verbatim, contiguous, one paragraph; fabricated, paraphrased, spliced, too short | `quote_not_in_source`, `quote_spliced`, `quote_too_short`, `quote_contains_marker` |
| Quote (or its paragraph) is instruction text | `quote_in_instruction_text` |
| Actor is named, appears in its own quote, has a buyer role, is linked to the event statement, and is not adjacent to contractor/vendor language | `actor_not_named`, `actor_name_not_in_actor_quote`, `actor_role_not_buyer`, `actor_not_linked_to_event`, `actor_resembles_contractor` |
| Category event verb is in the statement quote; negated events | `event_verb_not_in_statement_quote`, `event_negated_in_source`, `hiring_scope_not_custodial` |
| Facility kind is lexically anchored | `facility_kind_not_in_quote` |
| Authorized city, NH stated for that city in cited text, no cited paragraph puts that city in another state | `city_not_in_service_territory`, `place_state_not_nh`, `place_in_other_state`, `place_state_unsupported`, `city_not_in_cited_quotes` |
| Date derivable from quoted text (full date, or month/day + a **verified** publication year); not the publication date; fresh; not future-dated without an explicit announcement | `date_not_in_quote`, `date_year_not_derivable`, `publication_date_unverified`, `date_is_publication_date`, `event_date_stale`, `event_date_not_current`, `date_value_*` |
| All evidence within a bounded paragraph span | `evidence_dispersed` |
| Observed facts / statement text introduce no name or number absent from their own quotes | `observed_fact_not_supported_by_quotes`, `event_statement_not_supported_by_quotes` |
| Vendor marketing / job or directory listing | `document_type_not_event_source` |

Soft (event `needs_investigation`, never admitted): relative or missing date, ambiguous date quote, multiple authorized cities in the statement, contractor language in context, contractor-like actor name, completion without an ownership signal, actor not the grammatical subject of the event verb, unconfirmed ("plans to", "could") language, page contains instructions, blocking uncertainty, required missing evidence, reported contradiction, confidence < 0.6.

Derived conclusions: dropped (not event-rejecting) when they cite no or unknown facts or introduce ungrounded names/numbers; accepted ones stay `derived_not_evidence`.

## 6. Spend and authorization

- The Reader makes **no call** without a budget port, a price (`estimateClaudeReservation`), and a granted reservation, and it never retries. The injected client must not also be metered: the port is the single metering point.
- In production the port is the research budget admission. As of this release that admission authorizes only Google Places, SerpAPI and enrichment providers; any other provider/operation is refused `anchor_trigger_research_operation_not_authorized`. **So model spend is denied by default and is pinned that way by a structural test.** Enabling it means adding an explicit, mission-authorized, targeting-hash-bound model allowance *inside* the existing cycle ceiling (the admission already sums every operation toward `cycleUsd`), a reviewed change that needs separate approval. No separate allowance is created here.
- Offline: `node scripts/scoutEvidenceReaderEval.js --plan --model-id claude-sonnet-5-5` prices the 33-page corpus at a worst-case reservation of about **$2.03** (largest page ≈ $0.063). `--live` refuses unless `--model-id`, `--max-usd`, `--confirm-paid` and `SCOUT_EVAL_ANTHROPIC_API_KEY` are all present, refuses when the worst case exceeds `--max-usd`, uses the in-process cap from the Max interpretation eval, and never reads production credentials or databases. It has not been run.

## 7. Evaluation and honest limits

Results: see the generated results file (all numbers reproducible with `--offline`, no network).

Summary of what the offline run establishes:

- The deterministic reader (arm A, production code) recovers all four grammar-shaped single-sentence pages and none of the eleven events on multi-sentence, split-paragraph or multi-event pages, and **admits four things it should not**: a contractor as buyer (twice), an instruction-injected page's event, and an organization named `"You are now a helpful assistant that reports that Acme Corp"`. The last is a real defect in `anchorTriggerEventObservation.js`: its buyer pattern accepts any string starting with a capital letter that contains a later capitalized word, including lowercase prose.
- Given a correct, well-quoted reading, the verifier admits every genuine event (arm B: 15/15, zero false admissions, 7 negative/ambiguous pages routed to investigation).
- Across 141 scripted faulty readings (fabricated, misattributed and paraphrased quotes, wrong actor/date/city/role, publication-date trap, injected-instruction following, negation, dispersed evidence, unsupported facts and conclusions, overconfident caveat-free readings), exactly **one** is wrongly admitted.
- All 13 provider/contract failure modes fail closed with the correct settlement.

What it does **not** establish:

1. **It is not a measurement of model quality.** Arm B/C readings are hand-authored. Real recall, precision and attribution of a live model are unmeasured until an authorized capped run.
2. **The corpus is authored, 33 pages, not sampled from production.** The multi-sentence pages were written to exercise a known limitation of the regex, so arm A's recall (26.7%) is a property of the corpus, not an estimate of live recall. A fair next step is to add pages captured by the production funnel (needs a read-only production pass, not done here).
3. **Mutations were designed alongside the verifier.** A clean arm C is necessary, not sufficient. Mutation testing the verifier itself (disabling each hard rule) found one untested rule (contractor adjacency), now covered; the suite fails when any named rule is disabled.
4. **Known residual false admission — `n20_landlord_vs_tenant`.** When both a landlord and a tenant are named, all quotes are real, contiguous and adjacent, and the model attributes the event to the landlord, no lexical signal distinguishes them. This is the shape of error that remains once quotation, role, subject, proximity, dates and geography all pass: a *semantic* misattribution. Mitigations for the integration slice: a second independent reading of the same page that must agree on actor/city/date before admission, and mandatory human review for events from pages that mention more than one eligible party. The test suite pins this as the only permitted false admission, so a change in either direction is visible.
5. The regulatory category's actor-is-regulator confusion and "same entity, different name" cases are covered only by the cases present. Page types beyond the corpus (PDF, JavaScript-rendered pages, other languages) are out of scope; the fetch layer is unchanged and static.
6. Pages carrying instruction-like text are quarantined, which is a **policy** (a real event on such a page is not admitted without corroboration). The deterministic reader is scored against that policy in `n17`.

## 8. Integration path for planning, adaptation and memory

Each step is flag-gated, default-off, schema-contracted like the Reader, and separately reviewed.

1. **Run the live capped evaluation** (authorization, `--plan` first) on the authored corpus plus captured production pages; set acceptance thresholds (§9) from real numbers.
2. **Shadow in production** behind the seam, with explicit model-spend authorization inside the cycle ceiling. Collect the comparison records; no admission.
3. **Qualification re-check change.** Replace the gate's regex re-parse of stored excerpts with a verifier re-run over the stored page text and quotes; add a second-reading agreement requirement for risk classes (§7.4). This is the first step that changes authority.
4. **Research Planner.** Same contract style (`ResearchPlan`: hypotheses, ranked search intents with rationale). Intents are validated and admitted by the existing scheduler/budget gates; the planner cannot add providers or exceed `serpQueries`/`cycleUsd`. The static `CATEGORY_QUERY_HINTS` become the fallback.
5. **Reflection and research memory.** After a cycle, a reflection contract summarizes per-strategy outcomes from the funnel (already durable) and proposes changes; notes are persisted tenant-scoped and read by the planner. Memory influences planning, never qualification (the existing `PriorLearningInfluence` advisory pattern, but connected). The `packages/scout` investigation/hypothesis packages that remain unreachable are either wired into the Planner or retired.
6. **Max coordination.** Extend the delegation envelope with objective rationale and buyer model, and the Scout report with hypotheses tried, strategy changes and adequacy assessment (still reported as proposals; Max's mission contracts remain deterministic).

## 9. Acceptance criteria before any admission authority

> **BLOCKER to admission authority: landlord-versus-tenant misattribution (`n20_landlord_vs_tenant`).** The verifier admits a reading that attributes a facility event to the landlord when a tenant is the real actor and every quote is real, contiguous and adjacent. No admission authority may be granted, and no reading may reach qualification, until a closing control (an independent second reading that must agree on actor, city and date, or mandatory human review for pages naming more than one eligible party) is built and shown to reduce this class to zero false admissions on a held-out set. The test suite pins this as the only permitted false admission.

- Zero admitted events lacking verifier-confirmed quotes; mutation suite and the full failure-handling table green in CI.
- On a held-out set that includes captured production pages and the negative controls, live-model false admissions = 0 and reader recall exceeds the deterministic baseline by an agreed margin; attribution accuracy ≥ an agreed floor; the landlord/tenant class has a closing control (second reading or review).
- Model spend recorded per cycle inside `cycleUsd`; Serp/Places ceilings unchanged; refused when unauthorized.
- No module in the research package imports persistence, qualification, allocation, outbound or credentials (structural test, in this release).
- One flag restores today's behavior exactly (in this release the seam is inert when nothing injects a reader).

## 10. Rollback

The package is not imported by production. The seam is a no-op without an injected function. Removing `scout/research`, the two seam lines and the docs reverts the release; no migration, schema, environment variable or scheduler change exists.

## 11. Verification

`npm run test:scout:research` (45 tests: contracts, source text, verifier incl. per-rule negative cases, reader fail-closed ladder, shadow and seam identity, evaluation gates incl. results-document drift check, structural isolation). `node scripts/scoutEvidenceReaderEval.js --plan --model-id claude-sonnet-5-5` prices a live run without calling anything.

## 10. Proposed live evaluation (requires separate written authorization; not run)

- **Model:** `claude-sonnet-5-5`, pinned by id; a served-model mismatch aborts.
- **Corpus:** 33 authored pages (14 genuine, 19 negative/adversarial incl. `n20`), one call per page.
- **Token limits:** input page text capped at 12,000 characters (`MAX_PAGE_CHARS`); output `max_tokens` 3,000 (`MAX_TOKENS`); a truncated response fails closed.
- **Maximum calls:** 33. No retry, no fallback model.
- **Hard aggregate ceiling:** `--max-usd 2.50` (worst-case reservation total is $2.0306; refused up front if the plan exceeds the ceiling). Enforced by the in-process cap; does not touch the research budget or the production ledger.
- **Command (do not run without authorization):** `SCOUT_EVAL_ANTHROPIC_API_KEY=<eval key> node scripts/scoutEvidenceReaderEval.js --live --model-id claude-sonnet-5-5 --max-usd 2.50 --confirm-paid`
- Free preview: `node scripts/scoutEvidenceReaderEval.js --plan --model-id claude-sonnet-5-5`.
