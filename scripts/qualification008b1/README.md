# 008B.1 · Reproduce the spatial visibility checks

[Findings and scope](REPORT.md) · [Before and after](WALKTHROUGH.md) · [Named inventory](evidence/regression.json) · [Attempts](evidence/attempts.json)

## Prepare a clean, offline host

Use Linux as a non-root user, Git, Bash, Python 3, Node 22.24.0, PostgreSQL 18.7 (Debian build with postgres, initdb and pg_ctl on PATH) and Chromium 156.0.8078.79. Use a short private scratch path outside the repository, a prefilled offline cache for the lockfile and a loopback-only test network. Do not supply a .env file, provider keys, queue authority, database settings or an existing database. The fixtures allocate their own local clusters. Do not run on a shared database host.

Fetch the named Git objects before going offline. A full clone is required. The external 008B, 007S and 007X objects must be present even though their profiles are absent from the product tree.

```bash
set -euo pipefail
umask 077
git fetch origin feat/living-workspace-operator-acceptance-008b
git fetch origin feat/living-workspace-restricted-acceptance-007x
git fetch origin feat/living-workspace-spatial-qualification-007s
git fetch origin feat/living-workspace-spatial-visibility-008b1
git switch --detach FETCH_HEAD
A=cba0bb9d1cdf7c746203cc7306f77b6d3ca39456
B=613961ea666fe0e311ebf227ea84b6fc8a68ed08
P=aa355df6f69846a21be12708ee816e8dec818b5a
test "$(git rev-parse HEAD^)" = "$P"
test "$(git rev-parse "$P^{tree}")" = eb9274d7a8e79eb222c583c0327f16fff5b26e20
git diff --exit-code "$P" HEAD -- . ':(exclude)scripts/qualification008b1'
git log -4 --format='%H %T %P'
# Enable loopback-only isolation before installing or running tests.
export CHROMIUM_PATH=/usr/bin/chromium PF_DISABLE_BACKGROUND_WORKERS=1
PUPPETEER_SKIP_DOWNLOAD=true PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1 npm ci --offline --no-audit --no-fund
test -z "$(git status --porcelain)"
out=$(mktemp -d)
echo "$out"
q=$PWD/scripts/qualification008b1
deps=$(realpath node_modules)
```

## Reproduce the frozen refusal and supplemental controls

Keep all output private. Each command needs a new path. Only the two frozen failure groups are expected to exit 1. A nonzero exit without the specific findings is insufficient. The unmodified A/B replay uses B's own launcher. The controls reuse its authenticated prefix, adding measurements at capture, then exercise both input methods, real Max questions and fault injection between receipt creation and matching. No mocked answers are used. The alternate-surface control tests an identical ID in multiple places.

```bash
git clone -qn --shared . "$out/B"
git -C "$out/B" checkout -q --detach "$B"
ln -s "$deps" "$out/B/node_modules"
for w in 1440 1180 900; do
  rc=0
  bash "$out/B/scripts/qualification008b/run.sh" "$out/before$w" "$w" || rc=$?
  echo "$rc" > "$out/before$w.rc"
  test "$rc" = 1
  grep '^# FAIL' "$out/before$w/diagnostic-$w.log"
  rc=0
  bash "$q/run.sh" controls "$A" "$out/red$w" "$w" || rc=$?
  echo "$rc" > "$out/red$w.rc"
  test "$rc" = 1
  grep '^# FAIL' "$out/red$w/diagnostic-$w.log"
  bash "$q/run.sh" controls "$P" "$out/green$w" "$w"
done
bash "$q/run.sh" alternates "$P" "$out/extra900" 900
```

Compare the exact failed checks, clipping, hit samples and restoration in each operator.json with [measurements](evidence/visibility.json). The controls.inc fragment is appended to the frozen prefix in temporary storage. It is deliberately separate from operator acceptance. The alternate control uses the same prefix and its own assertions. Neither diagnostic replaces a full journey.

## Requalify the product and review

The existing 008A selection runs without source edits. The external 008B launcher is extracted from Git and receives the repository path and the detached target commit and tree in place of A. Its complete journey and business fixture must match the original digests. The no-width command runs both rounds serially without automatic retries. Leave the launcher untouched until the shell exits. The independent reviewer compares the original order, questions, actions and named cases. It checks all 31 unconditional screenshot names and requires the 15b diagnostic and related observations exactly when the title hit test failed.

```bash
mkdir "$out/profile"
lane() {
  local label=$1 rc=0
  shift
  local app="$out/app-$label"
  git clone -qn --shared . "$app"
  git -C "$app" checkout -q --detach "$P"
  ln -s "$deps" "$app/node_modules"
  test -z "$(git -C "$app" status --porcelain)"
  (cd "$app" && "$@" "$out/profile/$label") >"$out/$label.log" 2>&1 || rc=$?
  echo "$rc" >"$out/$label.exit"
  test "$(git -C "$app" rev-parse HEAD)" = "$P"
  test -z "$(git -C "$app" status --porcelain)"
  test "$rc" = 0
}
lane unit bash scripts/qualification008a/unit.sh
lane briefing bash scripts/qualification008a/run.sh candidate
lane context node scripts/qualification007z/run.cjs candidate
lane restricted bash scripts/qualification007y/run.sh qualify
python3 -B "$out/app-unit/scripts/qualification008a/report.py" "$out/profile"
sha256sum "$q"/{run.sh,controls.inc,surfaces.cjs,review.py} > "$out/hashes"
rc=0
bash "$q/run.sh" journey "$P" "$out/journeys" || rc=$?
echo "$rc" >"$out/journeys.rc"
sha256sum -c "$out/hashes"
python3 -B "$q/review.py" "$out/journeys" "$out/profile" "$out/reviewed"
test "$rc" = 0
git status --porcelain
```

The recorded runs used separate clean clones for the unit → restricted and briefing → context sequences. These independent sequences can run serially as shown. Durations vary with contention. Keep original raw exits and evidence for any failed attempt. Never submit runtime logs, environment files, cookies, disposable owner output or database files to Git. Review only sanitized evidence. This procedure does not exercise hosted CI, migration replay, restore, deployment or production.
