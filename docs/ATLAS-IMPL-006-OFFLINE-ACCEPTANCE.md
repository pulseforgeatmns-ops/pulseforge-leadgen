# ATLAS-IMPL-006 offline operator acceptance map

This is a test-only integration of Atlas sections into the existing Max mission panel composition. `public/acquisition-missions.html`, live routes, permissions, registry, router, and production configuration do not load the new component. The trusted context and contact-summary resolver in tests are fakes. Production server authorization and real-operator usability remain unverified.

## Contract coverage

The repository has no standalone PLAN-009 G-ID artifact. This map uses the accepted domain order in the supplied PLAN-009/010 requirements; it does not rename those requirements.

| ID | Acceptance focus | Offline evidence | Activation gap |
|---|---|---|---|
| G-01 | Max owns mission and transitions | Phase 1 journal/evaluation tests; Phase 6 last durable state | Current Max P0 clearance |
| G-02 | Atlas intelligence is evidence-backed | Phase 2 qualification and freshness tests; opportunity inspector | Bounded live source policy |
| G-03 | Scout contact provenance and route kind | Phase 4 contact tests; Phase 6 safe summary | Production protected-read policy |
| G-04 | Paige owns copy and dispositions | Phase 3 exact draft/review tests; Phase 6 article and pitch previews | Production Paige adapter |
| G-05 | Emmett preparation is not send | Phase 4 halt and zero-send tests; dated Phase 6 inspector | Isolated production preparation proof |
| G-06 | Rex metrics and unknown handling | Phase 5 metric tests; Phase 6 dated outcome view | Authorized organic/referral source |
| G-07 | Immutable refs and approval binding | Phase 1/3/4 persistence tests; Phase 6 exact-ref read | Current store and role acceptance |
| G-08 | Tenant and permission isolation | Phase 1–5 scope tests; Phase 6 denied read/decision | Server role mapping and redaction review |
| G-09 | Living Workspace comprehension | Phase 6 panel, keyboard, narrow-screen tests | Real-operator sessions and full accessibility audit |
| G-10 | Approval separated from external execution | Phase 3/4 package tests; Phase 6 injected decision only | No external adapter authorization |
| G-11 | Durable recovery and replay | Phase 1 journal, Phase 2–5 replay; Phase 6 last-event view | Current P0 recovery evidence |
| G-12 | Advisory learning and attribution limits | Phase 5 learning tests; Phase 6 advisory view | Authorized measurement definitions |
| G-13 | Traceability and prohibited effects | Phase 1–5 exact references; Phase 6 audit links and denied browser requests | Production audit and effect monitoring |

## Consolidated PLAN-009 scenarios

`V` = mission viewer with mission/evidence read. `M` = trusted manager fixture with separate approval and protected contact-detail permissions. Every fixture runs offline, uses same-tenant fake records unless rejection is the subject, has no provider connection, and denies publisher, queue, send, and spend effects. “Contract” refers to the accepted Phase 1–5 Atlas test suite; “UI” refers to `atlasWorkspaceAdapter.test.js` or `atlasMissionPanelBrowser.test.js`. A missing cited record, incorrect status, permission leak, or external effect is a failure in every row.

| # | Initial records; role | Interaction | Expected visible state | Authoritative record / specific failure | Coverage |
|---:|---|---|---|---|---|
| 1 | Qualified organic opportunity and dated evidence; V | Open opportunity | Reasons, priority and reliability separate | Opportunity version and evidence; fail if priority suggests verification | Contract + UI |
| 2 | Rejected organic opportunity; V | Open rejected history | Rejection and reasons remain | Rejected qualification; fail if hidden | Contract + UI |
| 3 | Missing intent evidence; V | Open needs review | Missing claim and Max review action | Needs-review qualification; fail if shown ready | Contract + UI |
| 4 | Paige v1 and Atlas review bound to v1; V | Open draft/review | Exact version and findings | Draft and review refs; fail on mismatch | Contract + UI |
| 5 | Material Paige v2; V | Compare versions | Body change and fresh-review requirement | Both drafts and Max decision; fail if old review appears current | Contract + UI |
| 6 | Paige disputes blocker; V | Inspect finding | Unresolved, with Paige rationale | Review and disposition; fail if disagreement clears blocker | Contract + UI |
| 7 | Ready publication package; M | Approve exact digest | Approved for handoff; not published | Approval decision; fail on publisher call | Contract + UI |
| 8 | Article changed after approval; M | Reopen package | Historical, invalidated, action disabled | Package/invalidation event; fail if current | Contract + UI |
| 9 | Legitimate editorial publication; V | Open placement | Topical and editorial rationale | Qualification and source evidence; fail if contact implied | Contract + UI |
| 10 | Purchased-link evidence; V | Open rejected placement | Rejected with payment reason | Qualification; fail if eligible for Scout | Contract + UI |
| 11 | Verified named editor; M | Inspect Scout | Identity, role, affiliation and route separately | Scout version; fail if route implies send permission | Contract + UI |
| 12 | Official route without person; V | Inspect Scout | Official route; no invented editor | Scout discriminated result; fail if named identity appears | Contract + UI |
| 13 | Conflicted or stale contact; V | Inspect contact | Stale/conflicted and blocked | Scout evidence; fail if verified-current | Contract + UI |
| 14 | Contact authorization absent; M | Review outreach | Authorization blocker | Max policy record; fail if approve enabled | Contract + UI |
| 15 | Paige pitch and exact version; M | Open pitch | Subject, body, CTA and owner Paige | Pitch ref; fail if Emmett copy substituted | Contract + UI |
| 16 | Prepared item and assessment; M | Open Emmett | Dated preparation, no send authority | Item/assessment; fail if labeled sent | Contract + UI |
| 17 | Pause/Emergency assessment; M | Review package | Blocked approval | Assessment; fail if action enabled | Contract + UI |
| 18 | Ready outreach package; M | Approve exact digest | Internal handoff only | Decision event; fail on queue/send | Contract + UI |
| 19 | Recipient changes; M | Reopen prior package | Historical invalidation | Package dependency; fail if old approval current | Contract + UI |
| 20 | Foreign tenant artifact; M | Open artifact | Safe unavailable state | Tenant scope rejection; fail on data disclosure | Contract + UI |
| 21 | Protected contact; V | Open Scout/timeline/search | Safe summary, route absent even in serialized payload | Protected-read denial; fail on route leak | Contract + UI |
| 22 | Draft v1/v2 and immutable history; V | Open/compare | Both independent versions | Version records; fail if v1 replaced | Contract + UI |
| 23 | Duplicate delegation; M | Retry same input | Same result/ref, no new completion | Journal/result receipt; fail on duplicate | Contract |
| 24 | Interrupted delegation; V | Open mission | Last durable event only | Mission journal; fail if completed inferred | Contract + UI |
| 25 | Reported publication, no check; V | Open verification | Source reported, no independent verdict | Claim record; fail if live asserted | Contract + UI |
| 26 | Accessible page, indexing evidence absent; V | Open page | Indexing unknown | Claim checks; fail if HTTP 200 shown indexed | Contract + UI |
| 27 | Link verified then removed; V | Open dated history | Earlier and later checks remain | Two link observations; fail if current asserted from old check | Contract + UI |
| 28 | Unknown traffic and measured zero; V | Open Rex | Distinct labels | Rex metric records; fail if unknown becomes zero | Contract + UI |
| 29 | Incompatible periods/attribution; V | Compare outcomes | No direct trend | Comparability result; fail on percent change | Contract + UI |
| 30 | Traffic rise without causal proof; M | Open learning | Unsupported causation rejected | Learning validation; fail if causal claim displayed | Contract |
| 31 | Evidence-backed recommendation; M | Review learning | Advisory only; no mutation | Learning artifact/Max evaluation; fail on strategy change | Contract + UI |
| 32 | Narrow screen and keyboard-only; V | Navigate inspector and versions | Sequential view, focus, readable controls | UI test output; fail on trap, overflow or hidden status | UI |
| 33 | Mixed mission history; V | Inspect each status | Dated ref and last durable event | Same-tenant event/artifact; fail on untraceable claim | Contract + UI |

The browser suite is automated interaction evidence, not a real-operator comprehension result or a production accessibility certification. Contact-detail policy, production route mapping, live source permission, and current P0 acceptance must be proven separately before activation.
