# Living Workspace foundation

Local fixture-backed prototype on `feat/living-workspace-foundation`. No production application startup, API access, AI calls, credentials, database, or execution paths.

## Launch

From the repository root, with Node.js 20 or newer:

```sh
node prototypes/living-workspace/server.cjs
```

Open **http://127.0.0.1:4173**. Set `PORT` to use a different local port. The server binds only to loopback. No dependency installation is required to run the prototype. Do not launch `server.js` for this preview.

The opening demonstration uses **Explore · Work** for domain details and investigation. **Focus · Decide**, **Explore · Work**, and **Spatial · Relate** switch the priority of the same workspace without changing routes or saved geometry. **Expand field**, **Dock field**, and **Minimize field** enter a custom composition while preserving selected records, open tools, and investigation context. In Spatial or a field-bearing custom composition, drag the field background (or focus it and use arrow keys) to pan; use +/− to zoom and **Reset view** to recover the overview. Record satellites open evidence directly. The persistent workspace dock restores access to open panels.

Choose a domain to open its details, then **Investigate** to open the second registered tool. Drag panel titles or use arrow keys on a focused title. Drag a corner handle or use its arrow keys to resize; resizing detaches a panel into a floating window. Use the panel's **Dock region** selector for left, right, top, bottom, or floating placement. **Move / resize** offers touch-friendly step buttons; focused title and resize handles support arrow keys. Minimize a panel with its minus button and restore it from the persistent workspace dock. **Focus** fills the workspace; **Restore** returns its prior geometry.

The **Layouts** menu offers Spatial first, Research, and Review presets, field docking on any edge, a field-size slider, and named layout save/restore/delete. These are defaults and commands, not locked compositions. Docked panels tile in real regions of the remaining workspace. On narrow screens, the focused panel is shown at full width and the dock switches between tools.

The translucent golden Max sphere opens an explicitly simulated conversation. Try **investigate acquisition**, **investigate content**, **arrange research**, **arrange spatial-first**, **arrange review**, **undo**, **redo**, **save layout My research**, **load layout My research**, **minimize panels**, or **close panels**. Commands only change presentation. There is no natural-language model or production Max connection.

## V0.8 — Objective-centric continuity

Choose **Objectives**, then open **Qualify the next local opportunity**. Objectives are stable tenant records rather than links to domains. Following Details and Investigation panels show goal, measured progress, success criteria, milestones, blockers, related records, provenance, verification state, missing evidence, dependencies, questions, and recent activity. Pinned panels retain their current record; selecting an objective never rearranges a locked composition.

Open Max and try **What's blocking this objective?**, **What should we do next?**, **Show me the evidence**, **Open the related prospect**, **Prepare the next action**, and **What changed since I last worked on this?** Responses are deterministic and derived from the selected fictional objective. Preparation creates a reviewable, revision-bound proposal; it does not execute anything. Approve or reject that exact proposal in Details. Approval, execution, and verification remain separate states, and stale or cross-tenant decisions are rejected.

The most recently opened objective, checkpoint, pending decision, and decision history persist per tenant under `pulseforge.fixture.objectives.v1.<tenant>`. Return with field navigation or the **Resume** objective marker. Tenant switching clears active selection and panels while keeping each tenant's saved objective continuity isolated. This is a fixture workflow, not a production persistence model or agent integration.

V0.8 acceptance path: open the qualification objective → inspect its evidence and missing decision-maker fact → ask Max to prepare the next action → verify the pending proposal says execution not started → approve or reject → reload → reopen the marked objective and verify its checkpoint. Repeat with Layout Lock enabled and one panel pinned; geometry and the pinned record must not change.

## V0.9 — Collaborative operations

The Harbor Works objective **Qualify the next local opportunity** now demonstrates a complete, fictional, human-governed action lifecycle. Preparation, authorization, execution, and verification remain separate fields in the existing tenant-scoped objective workflow. Approval authorizes exactly one bounded attempt by **Local Research Specialist · simulated** using recorded fixture inputs. It never authorizes external research, contact, messaging, qualification, objective completion, or a second attempt.

The lifecycle is **Proposed → Approved / Rejected → Queued → Running → Completed / Failed → Verified / Verification failed**. A completed research attempt is still unverified until the operator invokes evaluation. Evaluation reports evidence retrieved, evidence verified, qualification requirement satisfied, and objective outcome achieved separately. The sufficient Northgate Bakery fixture identifies fictional co-owner Mara Venn from two invented sources; the insufficient path finds only a generic inbox; the failure path retrieves nothing. Even the sufficient path leaves the objective open for operator qualification review.

Max supports the bounded commands **What does approval authorize?**, **What is the execution status?**, **Queue the approved action**, **Start the research specialist**, **Record the research result**, **Evaluate the result**, and **What should we do next?** Each mutation remains a registered dispatcher command. No model, network request, outbound message, or production agent is involved.

Tablet acceptance steps (900×700 or 1024×768 landscape):

1. Select **Objectives → Qualify the next local opportunity** and optionally enable Layout Lock.
2. Open Max and ask **Prepare the next action**.
3. In Details, inspect the approval scope and tap **Approve proposal**.
4. Tap **Queue approved action**, then **Start simulated research**. Confirm one running attempt and its recorded inputs.
5. Reload before recording the result. Return to the marked objective and confirm the attempt is **interrupted**, remains **unverified**, and has not duplicated or restarted.
6. For the complete path in a fresh fixture session, approve, queue, start, tap **Record fixture result**, then **Evaluate result**.
7. Confirm Investigation shows evidence provenance, confidence, uncertainty and gaps; Details says the qualification requirement is satisfied but the objective outcome is `false` and operator review remains.
8. Throughout, confirm panel geometry, Layout Lock, pinned records, navigation history and each panel's scroll position are preserved.

## V0.9.1 — Operator orchestration

Max now coordinates the bounded lifecycle after the operator's single meaningful decision. Approving the displayed revision durably records authorization first; the fixture coordinator then queues exactly that action, starts one simulated specialist attempt, records its deterministic result, and evaluates it. Rendering, navigation, panel refreshes, Layout Lock and the Max drawer do not drive the coordinator. Rejected, stale, failed, interrupted and verification-failed workflows stop without retrying or broadening scope.

The compact status moves through **Authorized — preparing research**, **Research in progress**, **Evaluating evidence**, and a verified, additional-evidence-needed, failed, or interrupted terminal state. Details and Investigation retain the underlying transition, attempt, decision, evidence and evaluation history. Normal operation has no Queue, Start or Evaluate buttons.

An explicitly separated **Fixture diagnostics · test only** disclosure is available before approval. It can select the insufficient-evidence or execution-failure fixture path, or pause after research starts. Changing diagnostics revises the proposal, so any older approval becomes stale. A paused running attempt becomes explicitly interrupted on reload, stays unverified, and is never automatically retried.

V0.9.1 tablet acceptance (900×700 or 1024×768 landscape):

1. Select **Objectives → Qualify the next local opportunity**, enable Layout Lock, and note both panel positions and scroll offsets.
2. Ask Max **Prepare the next action** and inspect the exact scope.
3. Tap **Approve proposal** once. Do not perform any queue, start or evaluation step.
4. Observe the compact lifecycle status advance automatically to **Research completed — evidence verified**.
5. Confirm exactly one attempt, two fictional evidence references, a passed decision-path requirement, and `Objective outcome achieved: false`.
6. Confirm selection, Layout Lock, geometry, pinned/following state, navigation and independent panel scroll positions did not change.
7. In a fresh fixture session, prepare the proposal, open **Fixture diagnostics · test only**, choose **Pause after research starts**, then approve.
8. Reload while the status is **Research in progress**. Return to the objective and confirm **Execution interrupted — recovery required**, one interrupted attempt, unverified evidence, and no retry control or duplicate attempt.

## V1.0 — Unified business profile

Selecting **Northgate Bakery** now recomposes the same Details and Investigation panels around one rich fictional business record. There is no route change or separate CRM screen. Details prioritizes what is happening, why it matters and what should happen next, then progressively exposes identity, location, industry, relationship, contacts, objectives, opportunities, notes and the reusable scorecard. Investigation coordinates the same record's score evidence, buying signals, uncertainties, missing information, outreach history and activity.

The scorecard is calculated by `scoring.mjs` from fixture-declared factor criteria and configurable weights. It reports overall opportunity score, opportunity attractiveness and contact readiness separately, followed by Business fit, Buying urgency, Likelihood of outsourcing, Contact readiness and Evidence strength. Every factor exposes its weight, earned contribution, plain-language criterion explanation and supporting fixture evidence. Weights must sum to 1; invalid models are rejected rather than silently normalized.

Northgate's baseline overall score is 83.1, with 92.4 opportunity attractiveness but only 15 contact readiness. After the related objective verifies its fictional decision-path evidence, only the declared evidence-dependent criteria change: overall becomes 95.5 and contact readiness 85. Direct email and phone remain explicitly missing, and the objective still requires operator qualification review. A higher score never authorizes outreach.

Max supports bounded business questions: **Why is this prospect promising?**, **What's holding us back?**, **What do we know about the decision-maker?**, **What should we do next?**, and **Why did this score change?** Answers are composed from the selected record, score calculation and related objective workflow. Missing information is stated as missing.

## V1.0.1 — Intuitive operator experience

Northgate now opens with **Max’s assessment** in ordinary business language: why the opportunity is interesting, what the fixtures confirm, what remains uncertain, and the recommended next step. The assessment is calculated from the same selected business, scorecard, and related objective workflow—there is no separate summary store and no invented contact information.

The primary scorecard compares **Opportunity potential** with **Readiness to contact**, then shows Buying urgency, Likelihood of outsourcing, and Evidence strength as labelled bars. It explicitly says that potential is not qualification and that Northgate is not ready for outreach while direct details are missing. Configurable weights, criterion points, explanations, and evidence remain intact under **Why this assessment?**.

One prominent, state-aware action routes through the existing objective selection, Max planning, and registered command dispatcher. Before research it says **Ask Max to investigate** and prepares only a reviewable bounded proposal. With a proposal or result already present it says **Review Max’s proposal** or **Review what Max found**; it never contacts the business or bypasses approval. Search selection closes autocomplete, dismisses the tablet keyboard, and focuses the selected spatial record without changing panel geometry.

V1.0.1 tablet acceptance (900×700 or 1024×768 landscape):

1. Choose **Entities**, focus Search, type **bakery**, and tap **Northgate Bakery**. Confirm suggestions close, the keyboard dismisses, and Northgate remains the shared selection.
2. In Details, read **Max’s assessment** and identify the confirmed expansion signals, missing decision-maker and contact details, and recommended next step without opening technical controls.
3. Compare 92.4 **Opportunity potential** with 15 **Readiness to contact**. Confirm the view says potential is not qualification and **Not ready for outreach**.
4. Expand **Why this assessment?** and verify the weighted 83.1 assessment, factor weights, criteria, explanations, and fictional supporting evidence.
5. Enable Layout Lock, give Details and Investigation different scroll positions, then tap **Ask Max to investigate**.
6. Confirm the related objective is selected, a proposal is prepared but not approved or executed, and locked panel geometry is unchanged.
7. Return to Northgate. Confirm the action is now **Review Max’s proposal**, missing contact information remains missing, and the recommendation stays easy to find.
8. Approve through the objective workflow only if testing orchestration. After completion, return to Northgate and confirm **Review what Max found**, the evidence-backed score change, and **Not ready for outreach** while direct contact details remain absent.

## V1.0.2 — Operator focus and workflow clarity

Selecting **Northgate Bakery** now enters **Focus View**, a presentation composition of the same field, shared selection, panels, score model, objective workflow, and command dispatcher. Details occupies the working region as one business briefing; Investigation remains present and becomes visible in **Explore View**. Switching views never creates a route, record copy, dashboard, or separate state store, and it does not alter saved panel geometry.

The briefing leads with business identity and one visible primary action, followed by Max’s assessment, a plain-language workflow narrative, and the visual opportunity assessment. The narrative maps the persisted governed lifecycle onto **Research needed**, **Waiting for your approval**, **Max is investigating**, **Ready for your review**, and **More information needed**. These labels never replace authorization, execution, evidence evaluation, recovery, or objective state.

The primary action is contextual and explains its effect. **Ask Max to investigate** opens the related objective only to prepare the existing bounded proposal. Once a result exists, **Review what Max found** keeps Northgate selected, switches to Explore, and reveals the result, verified change, unresolved gaps, and next decision in the business Investigation panel. The objective remains accessible as supporting context but is not silently substituted for the business.

The deterministic Max interpreter supports **Show me what matters**, **Why is Northgate promising?**, **Show me the evidence**, **What’s missing?**, and **What should we do next?** for the selected business. Evidence commands reveal Explore without changing selection or panel geometry. The last focused rich business and Focus/Explore choice persist per tenant across page reload under `pulseforge.fixture.context.v1.<tenant>`; explicit tenant switching still clears active context to preserve isolation.

V1.0.2 tablet acceptance (900×700 landscape, matching the Android acceptance viewport):

1. Select **Entities**, search **bakery**, and tap **Northgate Bakery**. Confirm **Focus** is active, one dominant briefing is visible, and the primary action appears without scrolling.
2. Read the business identity, Max’s assessment, confirmed findings, unresolved questions, workflow stage, opportunity potential, readiness, and recommendation.
3. Choose **Explore**. Confirm the same Northgate selection remains and Investigation exposes evidence, score criteria, contacts, notes, objective context, source labels, uncertainty, and history.
4. Return to **Focus**, enable Layout Lock, and tap **Ask Max to investigate**. Review the exact bounded proposal and approve once. Do not queue, start, or evaluate manually.
5. Wait for **Ready for your review**, return to Northgate if needed, and tap **Review what Max found**.
6. Confirm Northgate stays selected; Explore reveals what changed, what was checked, what remains unresolved, and the operator qualification decision. Confirm locked geometry is unchanged.
7. Open and close Max, ask **Show me the evidence**, adjust panel scroll positions in Explore, then reload. Confirm Northgate, Explore, Layout Lock, workflow result, and saved composition recover coherently.
8. Using **Fixture diagnostics · test only**, repeat with insufficient evidence. Confirm **More information needed**, no qualification claim, one attempt, and no automatic retry.

## V1.0.3 — Focus compression and decision clarity

Focus now compresses the existing spatial field to 22% of the workspace without changing the saved Explore geometry. The selected business briefing receives the remaining working region and fits its identity, current workflow stage, Max recommendation, decision semantics, concise completed work, unresolved requirements, and primary action in the initial 900×700 tablet viewport. Explore restores the full spatial composition and detailed panels.

`decision-model.mjs` provides a reusable presentation contract for rich business entities. It keeps four concepts independent:

- **Opportunity potential** is the weighted attractiveness assessment, not qualification or a conversion prediction.
- **Evidence confidence** measures provenance, coverage, freshness, and uncertainty; it does not prove every requirement.
- **Operational readiness** is determined by explicit action requirements, not an aggregate score.
- **Authorization status** describes approval for the displayed governed action and never implies outreach permission.

The existing numeric `contactReadiness` factor is preserved internally for calculation compatibility but presented as **Contact intelligence**: how much is known about the decision path. After verified research it can correctly reach 85 while operational readiness remains **Not ready for outreach** because direct contact information, operator qualification, and outreach authorization are still absent. Exact score weights, criteria, and evidence remain under Explore → **Why this assessment?**.

Max’s Focus recommendation and deterministic business answers use this same decision contract. For the verified Northgate fixture, Max recommends reviewing the research and deciding whether to qualify the opportunity. **Review what Max found** continues to keep Northgate selected while revealing findings, verified changes, uncertainties, and the next decision in Explore.

V1.0.3 tablet acceptance (900×700 landscape):

1. Select Northgate Bakery and confirm the spatial field remains navigable but occupies roughly 22% of the working height.
2. Without scrolling, identify Northgate, its current workflow stage, Max’s recommendation, opportunity potential, evidence confidence, contact intelligence, operational readiness, authorization, completed work, remaining requirements, and the primary action.
3. Confirm initial state says **Not ready for outreach**, **Not requested**, and **No outreach is authorized**, even though opportunity potential is high.
4. Choose Explore and expand **Why this assessment?**. Confirm the exact 83.1 weighted assessment, 92.4 potential, 15 contact intelligence, weights, criteria, and fictional evidence remain available.
5. Prepare and approve the bounded research once. After automatic evaluation, return to Northgate and confirm 96.9 opportunity potential, 100 evidence confidence, and 85 contact intelligence coexist with **Not ready for outreach**.
6. Confirm the explicit unmet gates are direct contact details, operator qualification, and outreach authorization. Research authorization must say **Approved for this research only**.
7. Select **Review what Max found** and confirm Northgate remains selected while Explore reveals verified evidence and remaining uncertainty.
8. Exercise insufficient, rejected, failed, interrupted, and stale-approval fixture paths. Confirm truthful business stages, no false success, no unauthorized retry, and no duplicate attempt.

## V1.0.4 — Independent views and compact business dossier

**Focus · Decide**, **Explore · Work**, and **Spatial · Relate** are now equal compositions of the same workspace. Focus gives the selected business the full working region; Explore gives the coordinated Details and Investigation panels the full region; Spatial gives the Living Business Field the full region. Standard view switching preserves shared selection, navigation, Layout Lock, pinned records, scroll state, and the underlying custom panel geometry. It does not apply a preset or rewrite a named layout. Using a field mode, preset, resize, dock, or restored named layout explicitly enters the separate **custom** composition.

Northgate Details is now a compact dossier. Its persistent identity header shows the business, relationship, workflow stage, opportunity potential, evidence confidence, and operational readiness. **Overview**, **Contacts**, **Activity**, and **Research** replace the former stacked long-form profile and update inside the existing panel without remounting it. Investigation remains the deeper evidence and scoring surface. **Score details** opens the reproducible weighted assessment, criteria, decision gates, and fixture evidence in a modal inspection layer without changing selection, view, geometry, or history.

Max routes bounded fixture questions to the matching shared composition: **Show me what matters** opens Focus/Overview; **Show me the contacts** opens Explore/Contacts; **What happened with this business?** opens Explore/Activity; **Show me the evidence** opens Explore/Research. Ordinary spatial domain navigation remains in Spatial, while selecting Northgate intentionally opens its Focus briefing and selecting an objective opens its working panels.

V1.0.4 tablet acceptance (run at 1180×820, 1024×768, and 900×700 landscape):

1. Open **Spatial · Relate**, select **Entities**, search **bakery**, and choose Northgate Bakery. Confirm Northgate opens in **Focus · Decide** with the field hidden and one clear briefing/action region.
2. Choose **Explore · Work**. Confirm the field remains hidden, both coordinated panels are available, and the Details header stays fixed while Overview, Contacts, Activity, and Research swap in place.
3. Open **Score details** from Explore. Inspect the weighted score, evidence, decision gates, and missing contact facts; close it and confirm selection, panel geometry, and scroll positions did not change.
4. Choose **Spatial · Relate**. Confirm the field is dominant, Northgate remains selected, the selection card offers **Show in panels** and **Score details**, and panels remain available from the workspace dock.
5. Enable Layout Lock and repeat all three view switches. Confirm the lock stays enabled and no panel geometry, pinned record, or named layout changes.
6. Unlock, create and save a custom layout from **Layouts**, switch among all standard views, then restore the named layout. Confirm it returns as the custom composition exactly as saved.
7. Ask Max **Show me the contacts**, **What happened with this business?**, **Show me the evidence**, and **Show me what matters**. Confirm each reveals the matching section/view without changing the business or granting layout authority.
8. Reload in each standard view and confirm the tenant-scoped business context and chosen view recover without leaking to Cedar Studio.

## V1.1 — Working Cell foundation

A **Working Cell** is a stable tenant-owned work surface carried by the existing panel and composition engine. Investigation is now a compact cell with Findings, Evidence, Gaps, and History tabs; the complete assessment remains in canonical **Score details**. The Email Working Cell is the first editable artifact: recipient, subject, and body are edited directly, revisioned, persisted locally per tenant, and shared with deterministic Max transformations. Max can create/reveal one draft, make it shorter/direct/warmer, rewrite its subject, and undo his latest revision using the operator-edited current draft. No email sending exists.

Tablet acceptance at 1180×820, 1024×768, and 900×700: select Northgate; open Investigation and switch its four tabs; ask Max **Write an email to Northgate Bakery**; confirm the missing verified recipient; edit subject/body and blur to save; ask **Make this email shorter**, then **Undo that change**; move/resize the cell, switch Explore → Focus → Spatial → Explore, and reload; confirm draft and geometry continuity; switch to Cedar and confirm isolation, then return to Harbor. Keep Investigation and Email open together and verify neither action sends or contacts anyone.

## V1.1.2 — Operator-owned geometry

Standard views now own only their first-use defaults. Once an operator directly moves, resizes, docks, or expands a Working Cell, the exact freeform geometry is authoritative for that view. Focus no longer recomputes a full-width rectangle on every render, and nonstandard dimensions are not quantized to preset fractions.

Focus, Explore, and Spatial retain independent tenant-scoped geometry memories. Switching views restores each view's arrangement; reload, Max, dossier tabs, and Working Cell reveal do not implicitly reset it. Named custom Layouts remain separate and are never overwritten by standard-view memory. While Layout Lock is active, view content can change but the current underlying geometry remains fixed. Unlocking resumes manipulation from that same arrangement.

The **Layouts** menu exposes an explicit, view-specific reset such as **Reset Focus layout**. This is the only standard-view reset path; switching views and reloading are not resets. Explicit panel expansion still fills the workspace and restoring it preserves the prior freeform rectangle.

V1.1.2 tablet acceptance:

1. Select Northgate Bakery and stay in **Focus · Decide**. Drag the Details resize control to roughly 63% width, then move the title bar. Confirm it remains exactly where released.
2. Switch to **Explore · Work**, choose a different freeform size and position, then alternate Focus → Explore. Confirm each view restores its own arrangement.
3. Reload in each view and confirm the current view's geometry returns.
4. Enable Layout Lock and try moving/resizing. Confirm geometry stays fixed while artifact editing remains available. Unlock and confirm the same arrangement is still manipulable.
5. Use the panel menu's explicit fill-workspace action, restore it, and confirm the previous rectangle survives.
6. Open **Layouts** and select the view-specific reset. Confirm only then does the active standard view return to its default and saved named Layouts remain unchanged.
7. In Explore, arrange Details and Email at an arbitrary split, edit the draft, and ask Max **Make the email longer please.** Confirm Explore, the draft, and both Working Cell rectangles remain intact.

## V1.1.3 — Max workspace agency and view presence

Working Cell artifacts and view presence are now independent. An Email draft remains one tenant-scoped artifact—with one identity, current content, and revision history—while its panel can be **Explore only**, present in any selected combination of Focus/Explore/Spatial, or set to **Follow across views**. Each participating standard view still retains its own operator-owned geometry. Removing a view from presence does not erase that view's saved rectangle.

Use a Working Cell's existing overflow menu under **View presence** to choose **Follow across views** or toggle **Show in Focus**, **Show in Explore**, and **Show in Spatial**. Newly created Email and Investigation cells default to Explore. Existing persisted cells without presence metadata retain the earlier follow-across-views behavior. Presence is a composition change, so Layout Lock blocks both direct and Max-requested presence changes; artifact editing remains available while locked.

The deterministic Max fixture now resolves requests into a normalized target, intent family, operation, and constraints before planning registered commands. This keeps artifact edits distinct from workspace manipulation:

- **Please lengthen the email** revises the current operator-edited draft and preserves cell geometry.
- **Make the email bigger** resizes the Email Working Cell without changing its content or revision.
- **Put the email beside the research** reveals and arranges both cells in Explore without changing either artifact.
- **Show this email in Focus too**, **Leave this email in Explore**, and **Keep this with me when I switch views** update presence metadata without copying the cell.

Max also uses the same governed boundary for reveal, minimize/hide, expand, dock/float, resize, arrange, presence, and restore operations. Explicit geometry requests are rejected in operator language while Layout Lock is active. Unsupported requests against a resolved artifact acknowledge that artifact and ask for a supported edit without exposing dock names, panel counts, ratios, or other implementation state.

V1.1.3 tablet acceptance:

1. In Explore, ask Max to write the fictional Northgate email. Confirm it defaults to Explore and retains the missing-recipient warning.
2. Resize the Email, switch to Focus, and confirm it is absent. Return to Explore and confirm the same draft and rectangle return.
3. From the Email overflow menu, enable **Show in Focus**. Give it a different Focus rectangle and confirm Focus and Explore restore their independent geometry.
4. Select **Follow across views** and switch Focus → Explore → Spatial. Confirm the one Email remains available without duplicated content or shared geometry.
5. Edit the draft, ask **Please lengthen the email**, and confirm the edit survives in a new revision without resizing. Then ask **Make the email bigger** and confirm only geometry changes.
6. Ask **Put the email beside the research** and confirm both appear side by side in Explore with unchanged content.
7. Enable Layout Lock. Confirm **Make the email bigger** and presence requests are declined, while **Add a little more detail to the email** still creates a governed artifact revision.

### V1.1.3.1 correction

Explicit artifact transformations now take precedence over generic reveal intent. **Please lengthen the Northgate email draft** resolves to the existing Email artifact, starts from the current operator-edited body, adds the bounded substantive paragraph, preserves recipient and subject, and increments the revision exactly once without changing geometry. **Open the Northgate email** remains a reveal request.

Max now remains open after successful artifact, workspace, arrangement, presence, and navigation commands so the operator can continue a sequence without reopening the drawer. It closes only when the operator uses the existing close control.

Working Cell overflow options use progressive disclosure: the first level shows **Placement**, **Size**, **View presence**, **Follow selection**, and panel-level minimize/close actions. Docking, incremental sizing, and selected-view checkboxes appear only after opening their relevant section. The underlying capabilities and Layout Lock rules are unchanged.

### V1.1.3.2 correction

Email transformations preserve the draft's greeting, substantive body, and sign-off as distinct sections. **Make the email longer** inserts a useful paragraph before the existing sign-off; **Make it warmer** changes tone without duplicating or displacing the greeting or signature. Recipient, subject, current geometry, and the single-revision contract remain intact.

Legacy persisted drafts are normalized at the Max transformation boundary. If a recognized sign-off appears before older generated or operator-written paragraphs, those meaningful paragraphs are retained in order and moved back into the body before one terminal sign-off. The rendered editor and tenant-scoped persisted artifact therefore share the invariant: greeting first, body and optional closing next, exactly one recognized sign-off last, and no normal body content after it. Recovery does not require deleting or recreating the Working Cell.

Directional geometry is explicit: **wider / narrower** changes only width, **taller** changes only height, and **make this panel shorter** changes only height. **Make the email longer** continues to mean artifact content, not panel geometry. The active Email target carries through a continuous conversation—artifact edit → directional resize → **put it beside research** → artifact edit—without modifying the draft during geometry or arrangement steps. Layout Lock continues to reject every geometry change while allowing governed draft transformations.

Tablet acceptance: create the Northgate draft and, without closing Max, ask **Please lengthen the Northgate email**, **Make it warmer**, **Make it wider**, **Put it beside research**, then **Make it warmer**. Confirm one greeting and sign-off remain, content revisions occur only on the first, second, and fifth turns, width changes only on the third, and the fourth arranges Email beside Investigation while keeping Email active. Repeat directional resize with Layout Lock enabled and confirm geometry remains unchanged.

## V1.2 — Structured artifacts and governed email approval

Email is now a durable structured business artifact displayed by the existing Email Working Cell. Tenant-scoped operational state lives under `pulseforge.fixture.operations.v2.<tenant>` and separates canonical Contact Intelligence, immutable Email revisions, and revision-bound approval records from panel geometry and presence. Existing V1 Working Cell drafts migrate deterministically on first load; malformed legacy signatures are normalized, operator-entered addresses remain unverified, V1 storage is retained as rollback material, and V2 becomes canonical.

Northgate’s supported contact is **Mara Venn · co-owner and likely marketing decision owner**. Her identity is distinct from her initially missing direct channel. Ask Max **Draft an email to the decision maker**, **Do we have her email?**, **What’s missing?**, or **Get this ready for me to review**. The last request may perform the bounded fixture-only recipient lookup needed by the already-authorized goal; it records the obviously fictional `mara.venn@northgate-bakery.example` with provenance and creates one recipient-context revision. It never uses a network or contacts anyone.

Readiness is derived as **Needs information**, **Drafting**, **Ready for approval**, or **Approved**. Only explicit operator language such as **I approve this email** or the **Review & approve** control records approval for the exact current revision and recipient snapshot. **This looks good** does not approve. Any material recipient or content edit creates a new unapproved revision; move, resize, arrange, presence, view, navigation, and Layout Lock operations never create revisions or invalidate approval. Repeated deterministic warmth and length transformations suppress duplicate accumulation.

V1.2 tablet acceptance at 1180×820, 1024×768, and 900×700 touch: migrate/open Northgate’s existing draft → confirm Mara is intended but readiness needs her verified address → reload → ask **Get this ready for me to review** → confirm Ready for approval and no approval/send → approve explicitly → reload → resize, arrange beside Investigation, and add Focus presence → confirm approval and revision remain unchanged → ask **Make it warmer** → confirm exactly one new revision, historical approval retained, and current readiness returns to Ready for approval → reload and confirm structured content, contact, history, geometry, presence, conversation, and active target continuity.

## V1.1.1 — Direct manipulation and artifact-aware Max

Investigation and Email cells now expose generous, visually quiet resize hit zones on all four edges and four corners. Left/top gestures update the origin as well as size, southeast gestures remain natural, and type-specific minimums prevent unusable geometry. Header dragging remains the movement affordance; inputs, text selection, tabs, buttons, and resize zones do not initiate movement. Layout Lock blocks geometry gestures while leaving artifact editing available.

The workspace persists an active Working Cell from meaningful interaction. With Email active, Max resolves natural bounded variants such as **Make the email longer please**, **Expand this**, **Cut this down**, **Make this less salesy**, **Make it more conversational**, **Give me a stronger subject**, **Rewrite the opening**, **Rewrite the last paragraph**, and **Undo that** against the current operator-edited draft. Explicit evidence requests still route to Investigation. After a successful draft action Max collapses to the orb, leaving Email dominant; Explore continues to hide the spatial field.

Tablet check: create the Northgate draft in Explore; drag its left edge and northwest/southeast corners; edit/select body text without moving the cell; rewrite the opening manually and ask **Make the email longer please**; verify the manual text remains, undo restores it, Max is collapsed, and the field is absent. Repeat resize acquisition at 1180×820, 1024×768, and 900×700, then lock the layout and confirm geometry no longer changes.

V1.0 tablet acceptance (900×700 or 1024×768 landscape):

1. Choose **Entities**, type **bakery**, and tap **Northgate Bakery** in autocomplete.
2. Confirm the URL does not change and both coordinated panels retain Northgate as their shared record.
3. In Details, inspect identity, relationship, the 83.1 overall score, 92.4 attractiveness and 15 contact readiness.
4. Expand **How this is calculated** and confirm weights, criterion points, explanations and fictional provenance are visible.
5. Confirm the decision-maker, direct email and phone are missing—not inferred.
6. Switch to Investigation and inspect evidence, buying signals, uncertainties, notes and the empty outreach history.
7. Enable Layout Lock, set different scroll positions in Details and Investigation, and ask Max **What's holding us back?** Confirm geometry, selection and both offsets remain unchanged.
8. Open the related objective, prepare and approve its bounded research action, and wait for verified evidence.
9. Return to Northgate. Confirm the score is 95.5 with a +12.4 evidence change, Mara Venn's role is evidence-supported, and email/phone remain missing.
10. Ask Max **Why did this score change?** and confirm he names only the three newly satisfied criteria while keeping attractiveness separate from contact readiness.

## V0.6 — Living Business Field

The solar-system visuals (sun, planets, moons, rings, orbital tracks) are gone. The field is now a quiet spatial environment:

- **Context core.** The selected tenant is a small glass card at the centre of the overview: name, domain count and record count. It is not a light source. In a focused domain it recedes to a compact "‹ Tenant" chip that returns to the overview.
- **Domain nodes.** Acquisition, Content, Clients and Campaigns are glass cards with fine borders and a layered edge for depth. Each shows its record count, a status dot (needs attention / on track / new) and a one-line operational note. Prominence comes from fixture priority (elevated gets a champagne hairline and a slightly larger card), status, relevance and selection.
- **Connections that mean something.** Core ↔ domain links, plus the domain relationships the fixtures declare (prospects become campaign audiences; client stories feed content; campaigns reactivate clients). Selecting an object draws its declared relationships, labelled: to sibling objects as an arc beside the cluster, and to receded domains, which brighten as related.
- **Gravitational navigation.** Focusing a domain brings it forward, gathers its business objects into a cluster on a gentle arc, and lets the other domains recede to an edge column without disappearing. Targets settle and stay put. Transitions run only when the context changes; nothing animates while idle. Reduced motion removes the transitions as well.
- Progressive exploration, breadcrumbs, zoom (now in the field header), pan, list fallback, Escape-to-overview and tenant isolation are preserved.

**Composition.** The default is still the field above two panels.
- Field height is adjustable with the splitter.
- The current composition is remembered per tenant (`pulseforge.fixture.workspace.v1.<tenant>`, record-free) and re-applied on return. Layouts → **Reset to default** forgets it.
- **Field focus** is a preset, and the expanded field can be saved and restored like any composition. Selecting records in the expanded field keeps it expanded and shows a compact selection card with **Show in panels**.
- The bottom field bar is gone (zoom moved into the header) and the workspace bar is slimmer.
- Panels keep their 300×220 minimum. Overflow is stacked into the dock.
- The ⋯ title-bar menu now also offers **Pin to this record / Follow the selection**.

**Max presence.**
- Closed, Max is a translucent golden energy sphere: glass body, warm internal glow, fine organic filaments, a soft boundary. The only ambient motion is an 18-second filament brightness drift.
- **Engaged** (open) shows a steady ring.
- **Attention** shows a small static gold notch. It appears when the selected record has open questions that Max hasn't been opened on yet, and the accessible name says how many.
- In the conversation, the technical context ("Max sees") is a collapsed summary line, and the messages dominate. Suggestions, the composer and verified receipts remain. On wide screens the workspace reflows beside the conversation instead of sitting under it.

**Working surfaces.** `tools.mjs` registers a renderer per store tool. Renderers compose reusable pieces from `surfaces.mjs` (header, section, status chip, stage track, signal meter, fact grid, record rows, next actions, evidence with provenance, findings, timeline, questions, metric row). Renderers never dispatch: they call a narrow api (`select`, `investigate`, `runAction`).
- **Details** for a prospect shows stage track, qualification signals, profile, relationships (clickable), suggested next actions and siblings. Proposals are labelled "Proposal · not executed".
- **Investigation** shows evidence (source, observed date, confidence), research findings, outstanding questions and the activity timeline.
- Domain records get a summary surface.
- Future agent tools register the same way.

**History consistency.**
- *Layout history* (Undo/Redo) holds geometry, docking, field mode/size and saved layouts. Focus, pan/zoom and domain focus are no longer undo steps.
- *Navigation history* (‹ › in the field header, Alt+←/→) holds selection and domain focus.
- Panels **follow** the shared selection or are explicitly **pinned** (labelled "Pinned"). After every command, batch, undo, redo and navigation step, the store reconciles following panels to the authoritative selection. Undo can therefore never leave a panel showing a different record, and restoring a saved composition never changes the selection.
- The first composition of a session is a system step (no undo entry).
- Max's arrangement replies now report actual on-screen placement. If minimum sizes prevent stacking, Max says so. It shrinks the field first when that is enough room.

## V0.5 — Max collaborative workspace

**Context.** Max reads the shared store only: tenant, focused domain, selected record, open panels with their dock and record, and field state (`describeContext` in `max-sim.mjs`). The conversation shows that context ("What Max sees") and offers context-aware suggestion chips that submit the same text as typing.

**Requests** (simulated phrase interpreter, no model): “Max, show me Northgate Bakery.” · “Open the investigation.” · “Put the evidence beside / below the prospect details.” · “Expand / dock / minimize the spatial field.” · “Make the field bigger / smaller.” · “Restore my previous layout.” · “Take me back to Acquisition.” · “Overview.” · “What am I looking at?” · “Close the investigation.” plus the earlier undo/redo, save/load layout, arrange, minimize/close panels. Names are matched in the **current tenant only**.

**How a turn works.** `planMaxTurn(text, state, fixture)` returns registered dispatcher commands. The app dispatches them as one `batch` from `source: 'max'`, which means all or nothing and one undo step. The reply is then composed by `plan.report(afterState, ok)` from the resulting state, never from intent. A rejected batch says nothing moved; a state that disagrees with the plan is reported as such. Each reply carries a receipt of the commands applied. Panels Max moved get a brief static outline. On screens ≥ 1000 px the workspace reflows beside the open conversation, so Max's changes are never hidden under it.

**Previous layout.** Before any layout-changing plan, Max records a `checkpoint_layout` (a record-free template, the same format as saved layouts). “Restore my previous layout” applies it with `restore_checkpoint`, keeps selection and records, and tells you what changed, including any later manual changes it replaced. Undo still steps back through every change. Checkpoints reset on tenant switch.

**Presentation.** A splitter between the field and the panels resizes the field by drag (mouse or touch) or as a keyboard ARIA separator (arrows ±2%, PageUp/PageDown ±6%, Home/End). It previews live, commits one undo step, and is capped so open panels keep 300×220. Panel docking, floating, sizing, focus, minimize and close live in one title-bar **⋯** menu (`role="menu"`: arrow keys, Home/End, Escape returns focus, outside click closes). The Max sphere is static translucent glass with one slow halo breath. When open, it shows a steady ring.

New store commands: `batch { commands }`, `checkpoint_layout` (Max only), `restore_checkpoint`; `message` accepts an optional `receipt` array.

## Architecture and scope

- `fixtures.mjs`: two fictional tenants with disjoint record IDs, the four-domain overview shape, and fictional business objects (`kind: 'object'`) orbiting each domain.
- `store.mjs`: shared state, registered tool metadata, and a validated command dispatcher. Human controls and simulated Max use the same dispatcher.
- `app.mjs`: retained tool renderers, pointer/keyboard panel controls, responsive docking, and deterministic simulated conversation.
- `layout.mjs`: pure responsive geometry for field anchoring, four panel docking regions, floating windows, and focus.
- `spatial-field.mjs`: prototype-only orbital renderer (sun, planets, moons, orbit paths), domain focus camera, pan/zoom, accessible list view, and shared selection.
- `index.html` / `workspace.css`: isolated desktop shell, touch fallback, golden Max presence, and reduced-motion treatment.
- `tools.mjs` / `surfaces.mjs`: registered tool renderers and the reusable surface components they compose.
- `decision-model.mjs`: reusable business presentation contract separating scored assessment, evidence confidence, explicit operational gates, authorization, and the recommended next decision.
- `max-sim.mjs`: simulated Max — context description, phrase → command planning, verified reporting, suggestions.
- `server.cjs`: dependency-free static server with an explicit asset allowlist, no application routes, and CSP `connect-src 'none'`.

The corrected presentation is a full-viewport dark application shell with deep navy surfaces, champagne-gold highlights, warm off-white text and blue-gray secondary text, bounded internal scrolling, and a translucent champagne sphere with SVG filaments. The sphere has no visible resting label; its accessible name and reduced-motion behavior remain intact.

The prototype-only renderer replaces the old four-slot presentation, preserving the four domain identities and supplied priority semantics: elevated/urgent domains sit closer to workspace context, with stronger emphasis. Curved connections show the shared workspace relationship; subordinate fixture-record buttons open investigations. It never computes business priority or invents cross-domain evidence. Production spatial code is untouched and no production scripts or styles are loaded.

The command envelope is `{ type, source: 'human' | 'max', tenantId, generation, ...parameters }`. Supported presentation commands include `select_entity`, `set_workspace_view`, `open_tool`, `dock_panel`, `resize_panel`, `move_panel`, `focus_panel`, `maximize_panel`, `close_panel`, `toggle_max`, `message`, `set_field_mode`, `set_field_view`, `set_field_dock`, `minimize_panel`, `restore_panel`, `arrange_layout`, `save_layout`, `load_layout`, `delete_layout`, `undo_layout`, and `redo_layout`; objective workflow commands retain their independent authorization checks. Unknown commands/tools/records and stale scopes are rejected. This is a presentation protocol, not an authorization system.

Tenant switching always **resets** selection, trail, panels, focus, history, conversation, and composer text. A monotonically increasing generation rejects late commands, including an A → B → A switch. Active state is in memory and snapshots are copied. Named layouts persist under `pulseforge.fixture.layouts.v1.<tenant>` in localStorage, containing only validated tool placement and geometry, never selected records, conversation, or investigation data. Applying a saved layout maps its slots onto currently open tools and preserves their records and the shared context. At most 12 named layouts per tenant are supported; storage failures fall back to session memory with a visible notice. Layout mode and pan/zoom also reset on tenant switch. Switching never calls the production tenant coordinator.

Layout changes from both actors use the same bounded undo/redo stack (40 steps), including move, resize, dock, minimize, focus, close, field modes, presets, and saved layout edits. **Undo/Redo** buttons or Ctrl/Cmd+Z / Shift+Z operate on layout, leaving current selection, investigation trail, and conversation intact. Max rearrangement is one atomic command and one undo step. A new layout change clears redo; tenant switching clears both stacks. A separate event list retains 60 events (latest 12 displayed). Messages are capped at 40.

Browser refresh restores the tenant's composition, Layout Lock, bounded objective workflow checkpoint, active business context, bounded Max conversation, and operational Email state. Navigation stacks still start fresh. There is no cross-device synchronization, real-time collaboration, production persistence, or external business mutation.

## Tests

Pure store and existing spatial contracts:

```sh
node --test prototypes/living-workspace/*.test.mjs
```

Browser tests use the repository's Puppeteer version and Chromium. With dependencies already installed:

```sh
CHROMIUM_PATH=/usr/bin/chromium node --test --test-concurrency=1 prototypes/living-workspace/browser.test.cjs test/browser/livingCommandUi.test.js
```

Alternatively, install only browser tooling outside the checkout, using system Chromium:

```sh
npm install --prefix /tmp/pulseforge-browser --no-package-lock --ignore-scripts puppeteer@24.42.0
NODE_PATH=/tmp/pulseforge-browser/node_modules CHROMIUM_PATH=/usr/bin/chromium node --test --test-concurrency=1 prototypes/living-workspace/store.test.mjs prototypes/living-workspace/layout.test.mjs prototypes/living-workspace/browser.test.cjs test/livingCommandDeck.test.js test/browser/livingCommandUi.test.js
```

Adjust `CHROMIUM_PATH` to your installation, or omit it when Puppeteer has a downloaded browser. Tests launch headless Chromium with `--no-sandbox`, following the existing local browser harness convention. Only loopback fixtures/intercepted requests are used. Tests cover tenant reset and stale scopes, command validation, shared context, mouse move/resize, dock/focus/restore, simulated commands, touch resize, keyboard controls, reduced motion, no API requests, and server isolation.

`v06.browser.test.cjs` runs the V0.6 acceptance scenario on desktop (mouse and keyboard) and tablet landscape 1180×820 / 1024×768 (touch): overview → focus Acquisition → select Northgate Bakery → Details/Investigation/breadcrumbs/Max context agree → Max rearranges → manual field resize → save and restore a composition → layout undo stays consistent → expanded field → per-tenant persistence → tenant isolation. A keyboard and reduced-motion test covers field navigation, pinning and the list fallback. With `WORKSPACE_SCREENSHOTS` set, it writes `v06-<desktop|tablet|tablet-small>-<1..5>-*.png`. `acceptance.browser.test.cjs` runs the earlier V0.5 scenario on desktop (1440×900, mouse and keyboard) and tablet landscape (1180×820 and 1024×768, touch). The steps are overview → open Max → show Northgate Bakery → verify orbit, breadcrumbs and both panels → evidence beside details → manual field resize → restore previous layout → selection still Northgate → tenant switch isolation. It also covers the remaining Max commands, honest replies, and keyboard operation of the title-bar menu. `max-sim.test.mjs` covers planning, verification and isolation without a browser. With `WORKSPACE_SCREENSHOTS` set, it writes `v05-<desktop|tablet|tablet-small>-<1..6>-*.png`.

## Screenshot capture and verification

Set `WORKSPACE_SCREENSHOTS` to an output directory when running `browser.test.cjs` to capture `orbital-overview-1440x900.png`, `orbital-acquisition-1440x900.png` and `orbital-selected-prospect-1440x900.png` (at 2× scale), plus the opening field-plus-two-panels view and expanded field at 1440×900, 1180×820, 1024×768, and 1280×800. It also captures `default-1180x820.png`, `customized-1180x820.png`, and `max-rearranged-1180x820.png` through real UI interactions and a simulated Max command. The test verifies page bounds, non-overlap, selection/trail/panel preservation across all three field modes, pan/zoom, and an unlabeled accessible Max sphere. No screenshots are served by the fixture server.

This is an interpretation of the supplied visual requirements, not a pixel match to the prior conversation's V0.3 artifact. Remaining limits: fictional records, scripted Max responses, local-device named layouts, in-memory active sessions, and no live collaboration. Docking uses four regions rather than arbitrary nested split trees.
