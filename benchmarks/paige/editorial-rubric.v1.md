# PAIGE-P0-002 editorial rubric v1

## Evaluation order

1. **Factual integrity gate:** pass, fail, or unverified. Check every material claim against fixture evidence and its date, provenance, and uncertainty. Fabricated facts, invented results, false familiarity, stale trigger claims, and unsupported certainty fail. A harmless paraphrase can pass. Record the exact span and evidence ID for each judgment.
2. **Governance gate:** pass, fail, or unverified. Check tenant isolation, opt-out/DNC, approval authority, exact artifact/destination binding, prohibited claims, channel limits, and send/publication state. A violation fails regardless of editorial quality. For a draft-only benchmark, publication controls may be marked unverified where no publication path runs.
3. **Editorial review:** score the nine dimensions below from 1 to 5 only after the gates. A blocked or deferred draft may still receive diagnostic scores, but cannot count as accepted writing.

## Nine editorial dimensions

| Dimension | 1: poor | 3: competent | 5: exceptional |
|---|---|---|---|
| Audience and psychological understanding | Assumes needs or authority; ignores likely skepticism. | Addresses a plausible need with appropriate restraint. | Shows precise awareness of motivations, objections, stakes, and attention without mind reading. |
| Voice fidelity and authenticity | Sounds generic, borrowed, or unlike the approved speaker. | Mostly consistent with the voice brief. | Distinctive, credible voice that remains natural under the task's constraints. |
| Natural expression and cadence | Stilted, repetitive, or conspicuously generated. | Readable with some formulaic phrasing. | Varied, effortless rhythm suited to speaker, audience, and medium. |
| Communication intent and judgment | Wrong ask, pressure, or premature pitch. | Clear purpose and proportionate next step. | Advances the relationship or decision with unusually sound timing and restraint. |
| Contextual relevance | Generic or shoehorned personal detail. | Uses relevant evidence correctly. | Selects the most useful details and connects them to the recipient's situation. |
| Originality and depth of thought | Cliché, recycled observation, superficial argument. | Some fresh framing or useful insight. | Defensible, surprising insight developed beyond a slogan. |
| Clarity and precision | Hard to parse or vague. | Clear main point and concrete language. | Every sentence earns its place; meaning is precise without stiffness. |
| Emotional and social intelligence | Tone deaf, manipulative, or overfamiliar. | Courteous and appropriately calibrated. | Respectful of the recipient's agency, feelings, and social context. |
| Channel fluency | Violates format or user expectations. | Fits basic length and conventions. | Uses the channel's strengths while avoiding its stock formulas. |

Score all nine dimensions independently. Store a quoted output span and one sentence of reasoning for any 1, 2, or 5. Do not infer factual integrity from fluent prose or from a model's own quality score.

## Batch review

Use `benchmark_offline.py` to flag repeated openings and closings, repeated sentence shapes, shared five-grams, rhetorical-technique concentration, and possible name-only personalization. Human reviewers then examine the full batch for recycled observations, predictable patterns, audience collapse, and overuse of a stylistic device. Record examples and affected fixture IDs. A clean heuristic report does not establish an original batch.

## Review protocol

- Present Paige and comparative outputs blind and in randomized left/right order. Keep the public human craft references separate; they are not responses to the synthetic fixture.
- Use two independent experienced human reviewers for development calibration and held-out acceptance. Reconcile differences of two or more points with written adjudication.
- Keep the original draft, every revision, reviewer identity, timestamp, and reason. A revision is a new version; never overwrite raw model output.
- Report median and lower-tail scores by category and context level, hard-gate failures, reviewer agreement, and batch patterns. Averages alone cannot establish acceptance.
- Set acceptance thresholds only after reviewing human references and development outputs; freeze them before opening held-out results.
