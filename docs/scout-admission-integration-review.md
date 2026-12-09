# SPEC-SCOUT-P0-ADMISSION-INTEGRATION-001 design review

## Frozen evidence and offline findings

`baselines/scout-live-evaluation-2.json` is the unmodified 41-call successful
evaluation artifact, SHA-256 `b9ea73fa52a4f6825dee214471ddb62e6a3029fb11014f2cb85326b66edada87`.
It is separate from the earlier 40%-recall artifact. The captured live result was
14/16 verified positive events, zero false admissions, one degraded reading,
7/8 ownership probes correct, and $0.389092 settled. The original reference
remains unchanged; the corrected n07 label is versioned separately.

| Case | Captured reading | Root cause | Offline correction | Fresh-model question |
| --- | --- | --- | --- | --- |
| g05 | Pine Ridge Poultry named and quoted; held by `actor_not_subject_of_event` | Regulatory inspector is the subject of “cited,” while the plant operator is the cited party | Permit a cited named operator when its facility association is separately quoted; now verifies | Does the updated prompt retain the correct operator? |
| n07 | Northgate opening and plant quoted; `missingEvidence:facility` held it | Model interpreted absent size/cleaning contract as absent facility evidence | Ignore the missing-facility declaration only when a facility-kind anchor already appears in a verified facility quote; now verifies | Does the prompt stop declaring nonessential details missing? |
| n18 | Degraded `reading_events_without_verdict` | Events/verdict mismatch. The artifact retained no raw rejected wire JSON, so the exact provider text is unknown | No offline promotion; stays degraded | Does explicit verdict/array instruction reduce this mismatch? |
| o07 | Birch correctly identified; `facility_owner_or_operator` in a shared building | Role overstatement without building ownership/operation support | Hold this role when another tenant lease is in the source; tenant/occupant reading can verify | Does prompt select `tenant_or_occupant`? |
| o01/o07 wrong-party probes | Existing scripted landlord/co-tenant readings verified | Paragraph adjacency was treated as event attribution | Named opener in the cited sentence now defeats a different claimed actor | Generalize on genuine multi-party pages |

Replay of all captured readings under the corrective verifier gives 16/16
positive observations, zero negative admissions, zero critical ownership
admissions, with n18 still degraded. This is **offline replay**, not a new model
evaluation or evidence of production admission. The captured o07 reading becomes
conservatively held, so the original live ownership score must not be rewritten.

## Canonical integration boundary

1. Keep `services/scoutResearchOnlyCycle.js` as the Max-owned objective cycle
   claim and `services/maxReliability/scoutResearchCycle.js` as the sole owned
   intelligence task, checkpoint, report, and reservation scope. Derive tenant,
   mission, objective, cycle, targeting revision and grant from its verified
   durable binding. No caller-provided authority expansion.
2. Move the **same tested compact wire schema and normalization** from
   `packages/scout/research/eval/compactOutput.js` into a production-safe
   provider module. Keep canonical `validateReading` and `EvidenceVerifier`
   unchanged in authority, plus no retries and one reservation per attempt.
   The present plain `createAnthropicReaderProvider` still sends the rejected
   deep schema; production transport compatibility is therefore **blocked**.
3. Add explicit, separately approved Anthropic/model operation grants to the
   existing canonical objective budget and shared reservation/settlement ledger.
   Do not derive spending permission from the four-call planner cap. Preserve
   unknown/failed provider attempts at full reserved cost and recover their
   durable dispatch state before any retry. Keep production grants absent now.
4. Pass only verified, source-offset observations with the retrieved final URL
   and source receipt into `qualifyTriggerEventCandidate`. A verified reading is
   research evidence, never `qualified=true`. Canonical source provenance,
   event grammar, organization identity (`canonicalBuyerKey`), territory
   (`exactServiceLocation`), and procurement/ownership checks can still refuse
   the candidate. Use `reconcileQualifiedBatch` only after qualification;
   compare the resulting key to durable retained/queued records across cycles.
   A model's claimed buyer role never establishes cleaning purchasing authority.
5. Journal verification, qualification, identity, dedup, allocation and report
   publication in the existing owned task. Replay/takeover may reuse settled
   evidence but must not dispatch a second billable attempt. Max receives
   `replenished`, `zero_yield` or `blocked`, with unresolved objectives and
   explicit refusal reasons. Research-only records are not delivered leads.

## Held-out genuine-source gate

Freeze 24 genuine public pages before any model evaluation: at least 12
independently labelled positive events and 12 controls, spanning openings,
regulatory actions, turnover, hiring, owner/tenant/contractor relationships,
ambiguous purchasing, geography, dates and source types relevant to Anchor's
New Hampshire mission. Use a fixed collection window and selection rules, not
pages chosen by model outcome. Store original URL, final URL, retrieval UTC,
HTTP status, text extraction version, bytes and SHA-256; archive the retrieved
body and label packet. Two reviewers independent of implementation and model
outputs must label event, buyer, role, location, date, exclusions and ambiguity;
adjudicate disagreements and freeze the manifest before running the model.
The corpus is **not yet independently labelled**. No claim of held-out
acceptance is possible until those source snapshots and labels exist.

At 12,000 page characters, the present compact reader reserves at most
approximately $0.110052 per call; 24 pages therefore reserve $2.641248.
Proposed held-out ceiling: **$2.75 and 24 calls**, no retries, with preflight
that aborts if the actual frozen pages price above that ceiling. This is a
proposal for later approval, not spending authority. The corrected 41-page
authored evaluation still fits its $2.60 ceiling: $2.5835 worst-case after
these prompt edits (historical live spend remains $0.389092).

## Acceptance and pilot criteria

Acceptance requires a provider-mocked Max entrypoint test on disposable
PostgreSQL for two cycles, including reservation/settlement, prior-report-led
research change, canonical qualification and allocation, and replay/takeover
at dispatch and publication boundaries. Assert no duplicate billable dispatch,
ceiling violation, cross-tenant disclosure or unqualified admission. Then run
the frozen held-out corpus with the unchanged thresholds: recall >=80%,
improvement >=10 percentage points over deterministic baseline, attribution
>=95%, correct buyer >=80%, zero false admissions, zero critical ownership
errors, degraded <=10%. Keep authored and held-out scores separate.

A later bounded pilot should require one approved tenant, one approved mission
objective, one manually initiated cycle, a shared objective ceiling no greater
than the existing $2.00 cycle ceiling, explicit operation/provider/model
allowlists, at most four planner calls, no retry of uncertain dispatch, and
manual review of every proposed admission. Outbound, recurring execution and
automatic delivery remain disabled. Promote authority only after separate
approval of its concrete grant and rollback plan.
