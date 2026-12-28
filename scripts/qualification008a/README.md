# 008A · Business status and briefing integrity

## Reproduction

Use a full clean Linux clone, non-root, offline dependencies matching the lock file, Node 22.24.0, Python 3, Git, PostgreSQL 18.7 (Debian banner, postgres/initdb/pg_ctl on PATH), and Chromium 156.0.8078.79. Supply no .env, database settings, background authority or provider credentials. Use an environment with loopback as the only allowed test network and a private executable scratch directory with short paths. The fixtures create independent local clusters and enforce the unchanged runtime manifest. Obtain Git objects before disconnecting.

```bash
git fetch origin feat/living-workspace-briefing-integrity-008a
git switch --detach FETCH_HEAD
git fetch origin feat/living-workspace-restricted-acceptance-007x
git fetch origin feat/living-workspace-spatial-qualification-007s
git log -1 --format='%H %T %P'
# On the isolated host, use the matching offline dependency cache.
set -euo pipefail
umask 077
export CHROMIUM_PATH=/usr/bin/chromium PF_DISABLE_BACKGROUND_WORKERS=1
PUPPETEER_SKIP_DOWNLOAD=true PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1 npm ci --offline --no-audit --no-fund
q=scripts/qualification008a
out=$(mktemp -d)
echo "$out"
git status --porcelain
# Preserve the failing assertions exactly as committed, with the product at Z.
# The historical launcher locates its Git root from its own path. Use a detached copy.
git clone --quiet --shared --no-checkout . "$out/regression"
git -C "$out/regression" checkout --quiet --detach 5c7f4cead05b2609d2f401d822fa448382b1fb74
ln -s "$(realpath node_modules)" "$out/regression/node_modules"
raw=0
bash "$out/regression/$q/run.sh" baseline "$out/z" || raw=$?
echo "$raw" > "$out/z.exit"
test "$raw" = 1
for lane in sources desktop tablet; do
  test "$(cat "$out/z/$lane.exit")" = 1
  grep 'not ok' "$out/z/$lane.log"
done
# Compare failing names and errors with evidence/*.tap. Exit 1 by itself is insufficient.
bash "$q/run.sh" candidate "$out/briefing"
bash "$q/unit.sh" "$out/unit"
node scripts/qualification007z/run.cjs candidate "$out/context"
bash scripts/qualification007y/run.sh qualify "$out/restricted"
python3 -B "$q/report.py" "$out"
git status --porcelain
```

Record each raw exit, even on setup failure. Preserve the evidence directory for each attempt. Compare the resulting summary.json by full parent path and multiplicity. The checked-in inventory comes from the unchanged Z product using Y's qualify profile and the two Node selections listed in unit.sh. Each qualification script works outside the target checkout. S and X are fetched as Git objects. The 007Y profile performs the identity adaptation in a disposable copy. No historical migration replay is attempted.

## Ownership and scope

| Source | Evidence and consumer | Finding |
|---|---|---|
| pending_comments.status | Paige PostgreSQL test contract supplies status and channel. livingCommandBrief counts pending comments by client. OperatorStatusQueryRouter groups by channel. | The restricted historical fixture lacks status. The daily brief already returned unavailable on read failure. The ordinary Max question instead hit Blueprint advice. Only the classified operator queue question is redirected to the existing read owner. No historic table definition is asserted. |
| content_recommendations | 2026-08-16-specialist-direction, specialistDirection, commandDeck, DomainPriority and SpatialOverview | Filter both tenant and client before each existing limit. Show recommended_direction. A failed read cannot infer zero or cause a downward priority transition. Retain first-load initialization with conflict refusal. Counts describe the existing bounded pending/refined list. |
| sketch_sites | 2026-12-09-sketch-artifact-foundation, commandDeck, DomainPriority and spatial-deck | Distinguish absent schema from no binding. Require an exact tenant and objective match with a single site. Ambiguity cannot provide a target. |
| content_outcomes | tenantWorkspace and runtime manifest reference the relation. No authoritative equivalent DDL for this count or generic outcomes was established. | Unavailable in both fixtures. No synthesized relation or fallback lookup. SPEC-092 content_business_outcomes is publication-linked. SPEC-104 can independently cite those highlights. One such row is seeded to prove it does not set the Workspace count or advance learning. A live populated legacy count remains unverified. |
| cie_business_blueprints | 2026-08-06-client-intelligence-engine, tenantWorkspace, TenantContextResolver, pilotOnboarding, registration, clientIntelligence and Max | A single statement resolves active and approved counts. Missing approval evidence leaves the gate closed and prevents a restart prompt. Home defers actions until reads resolve. The interview endpoint returns a bounded unavailable response for missing, denied or cancelled SQL. |
| campaigns | 2026-07-18 Anchor campaign relation declaration, tenantWorkspace, workspaceLifecycle and Home | Query by client. Confirmed absence stays zero. Failed reads preserve null, the earned lifecycle floor and other evidence. Command Deck's separate mission-based grouping is unchanged. |

The disposable owner imports only the required declarations and existing Z prerequisites. The blind campaign table in the denial case receives no additional grant. The cancellation targets only the fixture runtime's reader blocked by its owner. Restore all source names before verifying physical row versions and sequences. The browser checks use actual authentication, the Command Deck, client Home and deterministic Max. The additional client dashboard requests a third-party script and the shell requests fonts. Browser interception aborts those requests before transport. Legacy DDL observations in the affected selection are distinct from restricted DDL.

## What was observed

The before and after folders contain captures of synthetic data from Chromium 156. Before is the complete red4 run on 007Z. After is the first clean qualification on `dbf35214c4f48e6ece9f83d5a5704c51a6e6338d`, tree `9185d5444a875b94b8fb62ed6c5a04ea336d97cd`. The subsequent reporting commit changes qualification evidence only. Use the commands above to recheck the published tip.

- [Frozen failures and exits](evidence/baseline.json), [before](evidence/before.json), [after](evidence/after.json), [all attempt codes](evidence/attempts.json), [per-fixture SQLSTATE inventory](evidence/sql.tsv), [full named results, write counts and cleanup](evidence/results.json), [frozen name inventory](evidence/inventory.json).
- [Desktop outage before](evidence/before/desktop/missing-content.png) and [after](evidence/after/desktop/missing-content.png). [Tablet Home before](evidence/before/tablet/home-missing.png) and [after](evidence/after/tablet/home-missing.png). [Restored Max answer](evidence/after/tablet/max-recovered.png).
- The client 10 SQL control counted two campaigns, two pending comments, two scoped recommendations, one Sketch site, one approved Blueprint and one publication outcome. Client 1 was empty for each. Client 110 reused identifiers and supplied conflicting ownership. Frozen Z showed three recommendations and generic titles. It downgraded the content priority on failed lookup, called the business steady and rewrote the priority row on recovery. The candidate shows two actual directions and preserves the existing urgent row during the outage.
- Frozen Z reported empty outcomes and campaigns on missing sources and returned HTTP 500 for denied and cancelled campaign queries. The candidate returns 200 with unavailable and null, retaining the independently approved Blueprint. A missing Blueprint cannot establish a negative fact or unlock Max. Client Home hides the unavailable action. During the same conversation Max now reports two pending items, then an unknown count during interruption, then two after restoration. Foreign inspection, activation and opening are refused.
- The source fixture and both added browser databases each compared 232 public tables, including physical row versions, and 51 sequences after initialization. Zero deltas and no new outbound records. Each had one startup client update, eight first-load domain priorities and eight discovery profiles, and two version-one context/event pairs with matching transaction IDs. The source fixture recorded three login writes and the browsers two each. Session writes are itemized separately. The 007Z recovery fixtures intentionally exercise additional authorized builds, interruptions and inconsistent history.
- Each added browser checked forty protected-table denials. The API fixture checked thirty. Original X and expanded Z had separate journeys and independent denials. None of the restricted fixtures permitted DDL. The affected selection also contains legacy tests whose original DDL traces must remain separate. The raw SQL inventory counts observed error records, including controlled cancellations and injected failures, without inferring business status from their frequency. It also retains unrelated optional dashboard reads such as agent statistics. The unchanged frozen-R control records statement digests, without the route-level diagnostics of the newer fixtures.
- Browser interception blocked the pre-existing Google font and dashboard CDN requests before transport. No provider credentials, external responses, model calls or scheduled work were needed. The helper output is private and contains more than the sanitized evidence here.

## Attempt ledger

The initial sparse checkout syntax was corrected before execution. The first control clone failed with nested alternates (128), then the corrected clone passed. The executor temporarily returned HTTP 502 after red1. The original files survived reconnection. The additional Node control passed. No database test was counted as passing while disconnected.

| Attempt | Disposition |
|---|---|
| red1 | HTTP test failed as expected. Browser lanes registered no cases. They are unqualified. The launcher now enforces totals. |
| red2 | Both browsers hit a nested button selector while opening Daily brief. Use the direct child and keyboard activation. |
| red3 | Bare dashboard redirected to Command Deck. Exercise Home using the actual dashboard deep link. |
| red4 | Frozen source test and both real journeys failed. See the three TAP files for exact assertions. Ten HTTP child failures and four in each browser, plus their parent failures. |
| green1 | HTTP response metadata discarded the count even when prose was right. Browser tests passed, but screenshot inspection showed CSS overriding hidden. Preserve typed counts and require no visible CTA rectangles. |
| green2 | Both strengthened browser tests passed. A test-only omission left the post-restoration session-only response undefined. Add that read, keeping the assertion. |
| final | Clean detached product and tooling with independent unit, briefing, context and restricted profiles. Count names with their complete parent paths. The report sums invocations and includes nested tests. |

The remaining missing legacy relation and unavailable briefing inputs are observations. No claim is made that a populated legacy schema was restored. Preserve 004G, review-only authority, sendAuthority=false, interim retention, and all P0 gates. No production, hosted CI, release merge, cutover, historical replay, representative restoration or activation clearance follows from this exercise.

The clean pass recorded 353 TAP tests across 22 selections with no skips, cancellations or TODOs. The four individual launcher exits and external validation were all 0. The enclosing login shells initially reported 1 after those exits. A traced no-op reproduced a successful child and explicit exit 0 followed by the host logout hook invoking clear_console, which failed without a terminal. Use a non-login shell for the enclosing process. This is independent of the earlier HTTP and UI failures.

The additional SQLSTATE counts include two types of deliberately rejected 007Z inserts (23514), the original knowledge cancellation (57014), and the campaign denial and cancellation (42501 and 57014). Use the fixture and route columns to separate these from ordinary optional reads. Eight initial priority records per two-client journey are expected even if a source is absent. On failed recommendation reads the existing priority row stays intact. Legacy affected-selection trace observations were 78 for client activation, 216 for Command Deck and 26 for Max opening, identical to the Z control.
