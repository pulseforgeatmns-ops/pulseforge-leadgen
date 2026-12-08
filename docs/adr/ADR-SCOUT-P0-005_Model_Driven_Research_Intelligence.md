# ADR-SCOUT-P0-005: Model-driven research intelligence within Scout

Status: Accepted for the Scout research function only. Implementation in this release is shadow-only and default-off.
Amends (scoped): ADR-005, ADR-008, SPEC-118 §"v1 reasoning is deterministic".
Related: SPEC-SCOUT-P0-INTELLIGENCE-AUDIT-001, SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001.

## Context

SPEC-SCOUT-P0-INTELLIGENCE-AUDIT-001 established, from the code and not the documentation, that Scout makes no model call anywhere on its research path. Objective comprehension is a template string, "hypotheses" are static tables, source selection is one fixed chain, and semantic interpretation of a retrieved page is one anchored regular expression per category. Repeated corrections to the deterministic parser did not produce production yield, and the parser both misses ordinary multi-sentence reporting and admits things it should not (a contractor as buyer; lowercase prose as an organization name).

The cause is partly doctrinal. ADR-005 ("LLMs are presentation engines. They never create business intelligence") and ADR-008/SPEC-118 ("no LLM invents health, confidence, blockers or why") were written to prevent fabricated evidence and invented scores. They were then read as forbidding models from doing research, which is the one place judgment is the job.

## Decision

Models **may**, inside Scout's research function:

- form hypotheses about where relevant evidence exists;
- formulate research plans and propose alternative strategies;
- interpret source material, including text spread across sentences and paragraphs;
- identify commercial implications (as labelled, derived, non-evidentiary conclusions);
- assess and report uncertainty, missing evidence and contradictions;
- propose adaptive investigation steps.

Models **may not**:

- manufacture, complete or "repair" evidence;
- authorize execution, spend or any provider call;
- override or enlarge a budget, ceiling, grant or allocation;
- bypass or relax qualification, or write a qualification result;
- control governed persistence or any outbound/contact action.

Every model output is a **proposal**. Whether it means anything is decided by deterministic code that sees only the retrieved source and fixed rules. The model's confidence grants nothing.

## Scope of this amendment

- ADR-005 still governs Max's conversational presentation and every non-Scout surface. The presentation rule is unchanged there.
- ADR-008 still governs outcome intelligence: calibration and measurement never alter reasoning or confidence.
- SPEC-118's "v1 reasoning is deterministic" still governs mission health, confidence, blockers and "why". This amendment does not let a model author those. It permits model-driven *research* contributions that enter a mission only as verified, attributed evidence through the existing contribution and qualification path.
- No other tenant-facing, outbound, approval or persistence rule is changed. ADR-003/021/022 (human approval before execution) are untouched.

## Invariants that stay deterministic

Authority, budgets, evidence integrity, tenant isolation, qualification, persistence and execution safety. Concretely:

1. **Verbatim and contextual support.** A claim is evidence only if its quotes are re-located by the verifier, verbatim, contiguously and inside one paragraph of the retrieved page, **and** the contextual rules in SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001 §5 hold (role, subject, proximity, date derivation, geography, negation, grounding). Quotation alone is necessary, not sufficient.
2. **Fail closed.** Missing configuration, missing budget authorization, an unpriced request, a provider failure, truncation, refusal, invalid JSON, a contract violation or insufficient evidence yields zero events and a recorded reason. There is no fallback to an unverified reading.
3. **Spend is inside the hard aggregate research budget.** Model spend is reserved through the same research budget admission as Serp and Places, counts against the same cycle ceiling, and is refused today (the admission authorizes only the providers it enumerates). Authorizing it is a separate, reviewed change; there is no side allowance.
4. **Untrusted source.** Retrieved text is data. Instruction-like text voids any quote that touches it and quarantines the page's events to investigation.
5. **Shadow before authority.** A reading cannot admit a candidate in this release. A later release that lets a verified reading feed the existing qualification gate requires its own acceptance evidence (SPEC §9) and approval.

## Consequences

- Scout gains an Evidence Reader, contracts and a verifier now, and a planner, reflection and research memory later (SPEC §8) on the same contracts.
- The qualification gate currently re-parses stored excerpts with the same single-sentence regex. Integrating verified readings therefore requires changing that re-check to a verifier re-run over the stored page text and quotes. That is a gate change and is out of scope for this release.
- The model provider becomes a dependency of research quality. Mitigation: the deterministic reader remains the default and the fallback is "no reading", never "unverified reading".
- Honest residual risk exists where every quote is real and nearby but the model attributes the event to the wrong plausible party (landlord vs tenant). The verifier narrows but cannot close this; see SPEC §7.
