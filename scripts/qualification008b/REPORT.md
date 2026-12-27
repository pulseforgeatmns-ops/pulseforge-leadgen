# 008B · Acceptance report

**Operator acceptance fails. Hold 008C.** The existing suite passes, but a successful navigation receipt can accompany a blank or covered result. These findings are on the frozen application. No corrective implementation was attempted.

[Walkthrough with original captures](WALKTHROUGH.md) · [Workflow times and actions](TIMINGS.md) · [Machine-readable journey matrix](evidence/matrix.json) · [Named regressions](evidence/regression.json) · [All attempts](evidence/attempts.json) · [Reproduction](README.md)

## Ranked blockers

1. **B-01 · Focus leaves no working area.** Log in, choose Acquisition, select Robin Pine and open Max. Ask “Reveal the selected record in Focus.” Next reveal pinned Details in Explore and ask “Follow related company in Focus.” Both Focus commands return the correct canonical target, a matching `surface_rendered` event and a completion message. Neither shows its record. Direct Focus has the same result. [Prospect](evidence/1-1440/10-focus.jpg) · [Visible Explore control](evidence/1-1440/11-reveal.jpg) · [Company](evidence/1-1440/12-follow.jpg) · [Manual Focus](evidence/1-1440/13b-manual-focus.jpg).

   In all sizes, the canonical layer computes to grid, its clipped work area is 0 px tall and the Details border box is 2 px tall. The title has text and its own positive rectangle. It fails hit testing. See `answers[].geometry` and `manual`. The Focus grid selector in [living-command.css](../../public/command-deck/living-command.css#L174) takes precedence over [the field flex rule](../../public/command-deck/workspace-field.css#L1323). [paintGeometry](../../public/command-deck/workspace-field.js#L202) sizes the panel from that area. The measurements establish the collapse. A CSS correction was outside scope.
2. **B-02 · Covered Details still receives a success acknowledgement.** Pin Robin in Details and Lee in Investigation. Move Details right with the grip, resize left, minimize Investigation and restore it via its tab. Lock the layout. Choose the clinic objective and say “Reveal pinned Details in Explore.” The breadcrumb switches to Robin. The Objectives lens has no visible prospect card. Investigation remains on Lee above the entire Details body. Activating the Details tab while locked leaves it covered. [Locked](evidence/1-900/15-locked-reveal.jpg) · [After unlock and Details tab](evidence/1-900/15b-unlocked.jpg).

   A 4 CSS pixel sampling grid found 0 exposed body points out of 11,431 desktop, 7,991 laptop and 4,224 tablet per round. In [workspace-field.js](../../public/command-deck/workspace-field.js#L154) tab focus shares the geometry lock check. The restored Investigation has the higher stacking order. The floating Details surface is outside the [docked panel calculation](../../public/command-deck/workspace-geometry.js#L40). Unlocking and focusing Details recovers its body. On tablet, the previous internal scroll position can still hide its heading.

Both cases reach [canonicalNavigationVisible](../../public/command-deck/spatial-deck.js#L1451). That check accepts positive rectangles with visible styles without establishing that an ancestor clips nothing or that another panel leaves the target exposed. [The conversation](../../public/command-deck/command-deck.js#L5016) announces completion on receipt match. This explains how the unchanged regressions can pass while actual people would see no requested record. The regression gate for a future correction should include target identity, clipping and foreground exposure, with the existing generation checks intact.

## Journey and decisions

Two consecutive rounds ran in order at 1440 × 900, 1180 × 820 and 900 × 700. All six reached cleanup. Each returned 1 after recording five failed assertions across the two blockers. Three assertions cover the two conversational Focus requests and manual Focus. Two cover the same obstructed locked reveal by center hit test and body sampling. Each lane has 32 original captures and 24 completed Max turns, plus two held responses. No skip, cancellation or TODO. Timings are observations under local load.

|Required area|Result|Evidence|
|---|---|---|
|Spatial experience|FAIL|Automatic field, direct company and back, keys, move, resize, lock, independent pins, minimize and restore worked. B-01 and B-02 prevent visible access.|
|Max collaboration|FAIL overall|The live conversation stays coherent, but acknowledges invisible results.|
|Business information accuracy|PASS for sampled facts|SQL, authenticated deck, cached tenant keys, Max and brief agree. Direction text was verified at HTTP level only.|
|Conversational investigation|PASS|Stored state, missing execution state, pinned comparison and source IDs resolve independently. Ambiguous pin prompts for clarification.|
|Conversational navigation|FAIL|30 events matched action fields. 12 exposed the requested result. 12 Focus and 6 locked acknowledgements failed exposure.|
|Interruption and return|PASS for established persistence|The working record and layout remain resumable. Conversation and Investigation pin have shorter lifetimes.|
|Tenant isolation|PASS in exercised paths|No foreign model, stale turn, receipt, panel or queue data restored after either switch.|
|Restricted runtime|PASS|Independent owner preparation, existing runtime policy, restart, physical row and sequence checks, rights, audit and cleanup.|
|End-to-end operator experience|NO-GO|Both failures repeat across all six databases.|
|Eligibility for consolidated release qualification|NO-GO|008C was not run. Requalify after separately scoped fixes.|

## Business truth and collaboration

|Checkpoint|Independent expectation and actual result|
|---|---|
|Juniper Commercial Cleaning, client 1|Two warm prospects, including Robin Pine at Orchard Medical Plaza. Active objective Expand clinic cleaning, acquisition mission Map clinic facilities, one separate planning mission, two campaigns, three knowledge nodes, approved intelligence, two pending items and two recommendations. Content urgent, Acquisition normal. The inherited fixture also projects a platform objective. The test chooses the business objective by exact ID.|
|Marble Private Lending, client 10|Robin Stone at Dune Capital Partners, Lee Stone, Assess bridge lending demand, Map bridge borrowers, one planning mission, one campaign, one knowledge node, approved intelligence, zero pending and one recommendation. Acquisition elevated. Both businesses use shared-1 with different knowledge bodies. Global prospect UUIDs remain distinct. The mismatched client recommendation stays out.|
|Initial Max|With no selected record the reviewed version-1 greeting names the SQL objective. The daily brief reports the two warm contacts and two pending items. Ads and legacy outcomes remain unavailable.|
|Owner changes|Pending 2 → 3 → 2. The last resolved item is LinkedIn. Knowledge 3 → 4 on the next Max request. Prepare the clinic checklist changes to Check hospital access. The model retains Check evening coverage. Robin becomes Rory and loses the company reference. The next answer uses Rory before field refresh. A follow request refuses the missing company without an event. Refresh removes the link.|
|Source interruption|The owner temporarily renames pending_comments.status. Command Deck and Max record 42703 and display unavailable. Restoring the column restores the same two-item count. Legacy content_outcomes remains absent with 42P01. No proxy outcome or empty count substitutes for it.|
|Business switch|Return the held Juniper answer after Marble renders. On return to Juniper deliver an empty HTTP 503 for the held Marble question. Both leave the destination thread empty and preserve selection and event count. Each fresh deck cache names the current business and strips company payloads.|

### Max turn index per lane

The ordered `answers` in each [lane record](evidence/1-1440.json) include exact text, source system and canonical references, session ordinal, action and event identity, generations and observed result. The conversation ID is compared in memory and omitted from exports.

|Turns|Evidence and result|
|---|---|
|1–5|Selected objective, missing information, pinned Details, comparison with pinned Investigation and ambiguous pin. operator_objectives names the active objective, prospect_workspace distinguishes Robin from Lee. Missing execution_state stays explicit.|
|6–7|Paraphrase probes. “Could you open the one I was just looking at?” reached generic Blueprint reasoning. “Tell me about the selected record” used the grounded investigator. Neither navigated.|
|8–11|Focus Robin failed exposure. Pinned Robin in Explore rendered correctly. Related Orchard in Focus failed exposure despite the correct anchor. Spatial mode rendered correctly.|
|12–13|Approval count two. Locked reveal acknowledged without a visible target.|
|14–19|New queue count, refreshed prospect, refused follow, resolved queue, outage and restoration. Same conversation throughout.|
|20–21|Marble selection and zero pending. The separate direct company path opens Dune Capital Partners.|
|22–24|Rory after switching back, two pending after restart and Rory after fresh authentication.|

### Resume contract

|Interruption|Selection, layout and pins|Max and business evidence|
|---|---|---|
|Close and reopen within the same business|Same working panel state|Identical thread and session. Input regains focus.|
|Juniper → Marble → Juniper|Marble starts unselected. Juniper restores Explore, Rory, floating geometry, Layout Lock and pinned Details. Investigation resumes following selection.|Each switch clears Max. A fresh open uses the selected prospect or the business objective if unselected.|
|Clients page and return, refresh, application restart|Same saved selection, geometry, lock and Details pin. Investigation remains unpinned.|Same authenticated cookie. Remount starts with an empty thread. New Max opening reads the preserved current record.|
|Expired session, reauthentication, logout and login|Login required. Same operator and tenant recover the saved browser preferences.|Fresh authentication, empty thread and correct current evidence. No claim of cross-device persistence.|

### Usability observations

The tablet packs the controls into two rows. The business selector and peripheral domain captions truncate. Objective cards can extend beyond the visible field. Long canonical identifiers make comparisons dense and the newest portion of a response may require scrolling back to the cited subject. The side brief also needs internal scrolling at smaller sizes. The gold Max control stays discoverable. The Details grip and resize keys work, but unlocking to change panel foreground adds friction. Content shows an accurate count, while clicking its field node did not expose the refreshed recommendation title in this pinned arrangement. No renderer was invoked to supply a missing view. These observations carry no additional release failures.

## Restricted evidence and attribution

Node 22.24.0, Chromium 156.0.8078.79, PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5), 370 installed offline packages with versions and integrity metadata matching the lockfile, no missing required packages, and loopback. Two consecutive rounds each used three independent owner-prepared databases. The launcher verified the detached commit and tree before and after each lane. The six owner receipt digests differ. Workers, research scheduling and transports stayed disabled. Font stylesheet requests were aborted before network delivery.

Each lane started twice with six successful phases plus the completion marker. Four live pool probes verified current and session role pulseforge_runtime, no schema creation, unchanged policy and zero provider attempts. Each probe obtained SQLSTATE 42501 from all ten protected tables. Across all lanes there were 12 successful startups, 240 protected denials, 11,094 traced statements and zero runtime DDL. Eight 42P01 reads per lane were for the missing legacy outcome relation. Two 42703 failures per lane occurred during the approval-column interruption. No other runtime SQL failures appeared.

|Per database|Attributed effect|
|---|---|
|Startup|One clients update during initial startup. No physical change on restart.|
|Login and session|Three users updates across three authentications. Session command tags include 17 insert or upsert effects, 272 updates and one delete. These are affected-row totals, not distinct sessions. Owner expiration is separate.|
|First load|Eight discovery profile rows on first load. Four domain priorities per business.|
|Operator context|One version-1 initial context and one event per business, matching transaction ID and timestamp, null predecessor, no transient brief. No further pair changes.|
|Fixture owner|Synthetic initial state, additional pending item and its sequence advance, one resolution, direction change, knowledge insert, prospect rename and unlink. Temporary column rename and restore. Test session expiry only.|
|Read-only workflow|26 checkpoints over 232 public tables excluding session. Sorted content plus xmin fingerprints, table deltas, separate sequence comparisons and SQL command tags show no unauthorized effects. Nine outbound, provider, learning and touchpoint tables stay empty.|
|Teardown|Both application children stopped, Chromium exited, pools closed, PostgreSQL stopped, cluster removed, port lock released. No residual locks.|

## Attempt ledger

- The first unchanged 008A run had unit 0, briefing 0, context 0 and restricted 1. S control failed before cluster creation because a local Node shim defaulted to an absent temporary directory (ENOENT). Correcting only that external path allowed the complete profile to finish with four zero exits, validation exit 0, 353/353 tests and all 22 named inventories and multiplicities equal to 008A. No skips, cancellations or TODO. Both runs observed all eight controlled 57014 cancellations. The historical timing observation stays open.
- Diagnostics d1 through d5 returned 1, 0, 0, 1 and 1. D1 had an unfinished test file and no cluster. D2 covered arrival and selection. D3 extended through manipulation. D4 read inactive options in the authorized selector and attempted the return link before shell readiness. The field-only disclosure check plus separate selected-option comparison and real link readiness resolve those harness issues. D5 found the obstruction. Its provisional sample index also pointed at the first hidden card. The measured body itself had zero exposed points. The complete profiles identify the body by name.
- Initial six-lane run `accept` returned 1 in every lane. It confirmed the locked obstruction and incorrectly expected the business objective in three selected-record greetings per lane. [OpeningStateBuilder](../../packages/max/workspace/OpeningStateBuilder.js#L35) prioritizes the selected record. The final qualification checks the exact updated name, source, state and missing relationship on those openings. It retains the objective check on both unselected arrivals. No inherited assertion was modified.
- Final six-lane run `final` returned 1 in every lane, launcher 1 and external review 1. It independently measured the manual and conversational Focus failures and the locked reveal. Both profiles were collected in separate directories, with some concurrent local execution. Timings are descriptive. The final two rounds ran serially without retries. All attempts and cleanup statuses are retained in [the ledger](evidence/attempts.json).

## Identities and scope

|Source|Commit|Tree|
|---|---|---|
|008A parent and sole application under test|cba0bb9d1cdf7c746203cc7306f77b6d3ca39456|fd88095810e685d495ed9bb8be456b1ab73df333|
|007Z ancestor|d7d147040dc14c1d8b4d46c055c6a7459b84a801|c63f29e6d28062bffced95a85d81136f0758514a|
|007X external|7f2a6c9936819085b079abb9dc518fcefc361bd5|c5d17915bf1926834ea1ea858f49428ed7b8a820|
|Release ancestor|c460eee7fb4f4bef8dbbe599ddbc00bf268b37ab|e8e29f13a29bb332eaa113e4caf49e96306cb08c|

X branches at 007W, 7ed192125a6c878a4f9fd431b6c53229bf823ee0. Its restricted fixture uses S at 9be2ad0af52a5531dde5f1a9736fb9a16d55d89b. The isolated 008B branch descends directly from A. Its exact hash and tree are emitted by the reproduction command. No release drift was observed. Only this qualification directory changes. No PR, application edits, new schema or grants, deployment or production access. 004G, content review only, sendAuthority=false, interim retention and P0 controls are unchanged. Hosted checks, full-platform policy, cutover, historical replay, representative restore and production authorization remain separate and unverified here.
