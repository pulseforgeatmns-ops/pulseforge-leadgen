# 008B · End-to-end operator acceptance

**NO-GO for consolidated release qualification.** Two visible failures survive a green 008A regression profile. See the [acceptance report](REPORT.md), [chronological walkthrough](WALKTHROUGH.md), [six journeys](evidence/matrix.json), [attempts](evidence/attempts.json) and [named inventory](evidence/regression.json).

## Reproduce from Git

Use a full clone, a non-root Linux account, Git, Python 3, Node 22.24.0, PostgreSQL 18.7 with the Debian banner, and Chromium 156.0.8078.79. Put postgres, pg_ctl and initdb on PATH. Use a short, private scratch root and an offline npm cache for the exact lockfile. Fetch these objects before isolating the network.

```bash
git fetch origin feat/living-workspace-operator-acceptance-008b
git switch --detach FETCH_HEAD
git fetch origin feat/living-workspace-restricted-acceptance-007x
git fetch origin feat/living-workspace-spatial-qualification-007s
git log -1 --format='%H %T %P'
git diff --name-only cba0bb9d1cdf7c746203cc7306f77b6d3ca39456 HEAD
```

Run on a loopback-only host in a clean environment without .env, provider keys, database settings, worker authority or inherited services. The runner uses ephemeral fixture credentials and a fresh local cluster per journey. Supply sufficient working space for clean clones, Chromium and PostgreSQL. The Git checkout holding these scripts must have the offline dependencies installed. The qualification itself writes outside that checkout.

```bash
set -euo pipefail
umask 077
export CHROMIUM_PATH=/usr/bin/chromium PF_DISABLE_BACKGROUND_WORKERS=1
PUPPETEER_SKIP_DOWNLOAD=true PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1 npm ci --offline --no-audit --no-fund
A=cba0bb9d1cdf7c746203cc7306f77b6d3ca39456
q=$PWD/scripts/qualification008b
out=$(mktemp -d)
echo "$out"
deps=$(realpath node_modules)
mkdir "$out/profile"
run008a() {
  local lane=$1 rc=0 repo
  shift
  repo="$out/app-$lane"
  git clone -qn --shared . "$repo"
  git -C "$repo" checkout -q --detach "$A"
  ln -s "$deps" "$repo/node_modules"
  test -z "$(git -C "$repo" status --porcelain)"
  (cd "$repo" && "$@" "$out/profile/$lane") > "$out/$lane.log" 2>&1 || rc=$?
  echo "$rc" > "$out/$lane.exit"
  test "$(git -C "$repo" rev-parse HEAD)" = "$A"
  test -z "$(git -C "$repo" status --porcelain)"
}
run008a unit bash scripts/qualification008a/unit.sh
run008a briefing bash scripts/qualification008a/run.sh candidate
run008a context node scripts/qualification007z/run.cjs candidate
run008a restricted bash scripts/qualification007y/run.sh qualify
python3 -B "$out/app-unit/scripts/qualification008a/report.py" "$out/profile"
rc=0
bash "$q/run.sh" "$out/journeys" || rc=$?
echo "$rc" > "$out/journeys.exit"
review=0
python3 -B "$q/review.py" "$out/journeys" "$out/profile" "$out/comparison" || review=$?
for exitfile in "$out"/*.exit; do echo "$exitfile $(cat "$exitfile")"; done
test "$rc" = 0 && test "$review" = 0
```

A single optional width argument after the evidence directory runs a diagnostic only. Without it the runner executes two serial passes at 1440, 1180 and 900. Each test collects independent failures, finishes the remaining workflow where safe, and then asserts an empty issue list. The original 008A checks should pass. On the frozen product the 008B runner and reviewer should each exit 1. An exit code alone never identifies the defect. Check the exact names, geometry, traces, cleanup and captures. Never reuse an output directory.

## Interpretation

- The launcher checks out the exact 008A product. Its real 008A fixture imports the Z prerequisites and adapts the external X harness around S owner preparation. The SQL observer, TCP adapter and process reaper remain unchanged. These tests do not dispatch the historical migration graph.
- The browser submits real login forms and uses the shell, selector, working controls and Max composer. No renderer is invoked from the harness. Only the receiving browser observes the navigation event. The CDP fault step releases an unchanged, authenticated 200 after switching, then substitutes an empty 503 for a separately held answer on return. This probes late client handling. It does not establish a spontaneous application outage.
- The independent owner changes fictional rows at explicit checkpoints, temporarily renames the existing approval status column and restores it, then expires the test session. Runtime schema changes are forbidden. Nothing targets a live account. Do not publish raw traces, cookies, owner output, environment files, client profiles or database snapshots.
- Each evidence JSON contains the ordered actions and elapsed milliseconds, independent SQL expectations and observed models, canonical citations, receipt fields, panel geometry and clipping checks, writes, SQL errors, start and stop outcomes and image hashes. Session numbers are ordinal aliases. A matching event only establishes that the application acknowledged rendering. The visible panel and screenshot checks decide whether that acknowledgement was accurate.
