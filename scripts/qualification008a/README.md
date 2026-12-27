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

## Evidence boundaries

The before and after directories contain synthetic browser captures only. Before comes from frozen 007Z. After comes from the passing browser lanes of b3e1b57a8abd255ee4a17d3e0d89010fda23fbc4. That intermediate run was **not** a qualification pass. The session-only recovery probe omitted a post-restoration read. The final run performs that read, limits the ordinary queue handoff to the explicit operator question and hides the Home action while loading. Reproduce the final screenshots in the desktop and tablet folders of briefing. Keep SQL traces, raw snapshots and session data outside Git.

Attempts are retained separately. The first control clone failed with nested alternates (128), then the corrected clone passed. Initial HTTP reproduction failed (1) with no browser cases registered. The next browser runs hit an overly broad button selector and a bare dashboard redirect in turn (both 1). The baseline TAP captures the complete fourth run with genuine source and browser failures. The first product run failed the pending count metadata check (1). The second failed only the omitted recovery read (1). CSS overrode the hidden attribute in initial captures, so the strengthened assertion checks visible rectangles. No timeout or inherited assertion was relaxed.

No authorization for production, hosted CI, cutover, historical replay, representative restoration, send authority or P0 clearance follows from these synthetic runs.
