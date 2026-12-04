#!/usr/bin/env bash
# Consolidated operator shell for Anchor acquisition shadow rollout (integration line).
# Production sending MUST stay OFF until replacement canary operator authorization.
#
# Usage (from repo root on an operator workstation with DATABASE_URL and gh auth):
#   export RELEASE_SHA=73a15f05d94f34e405ee199360183b1da0599a8f
#   export DATABASE_URL=…   # production or staging Postgres (migrations only)
#   bash scripts/engineering/anchorAcquisitionShadowRolloutProduction.sh plan
#   bash scripts/engineering/anchorAcquisitionShadowRolloutProduction.sh migrate
#   bash scripts/engineering/anchorAcquisitionShadowRolloutProduction.sh deploy-gate
#
# Subcommands:
#   plan          — print checklist; verify local tree matches RELEASE_SHA
#   verify-ci     — require full-regression success for RELEASE_SHA (needs gh)
#   migrate       — apply acquisition migrations in strict order (fail closed)
#   deploy-gate   — print exact Render release-gate workflow_dispatch steps
#   post-deploy   — read-only HTTP checks (no send, no cron mutation)
#   post-deploy-shadow — full shadow rollout (migrations, supersede, prep, canary JSON)

set -euo pipefail

REPO="${PULSEFORGE_REPO:-pulseforgeatmns-ops/pulseforge-leadgen}"
DEPLOY_BRANCH="${DEPLOY_BRANCH:-migration/render-current-main}"
RELEASE_SHA="${RELEASE_SHA:-d87254a80fc02fb8cc2fe81728e578a06766004c}"
FULL_REGRESSION_WORKFLOW="${FULL_REGRESSION_WORKFLOW:-full-regression.yml}"
APP_URL="${APP_URL:-https://pulseforge-api-migration.onrender.com}"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

die() { echo "ERROR: $*" >&2; exit 1; }
info() { echo "==> $*"; }

require_sha() {
  [[ "$RELEASE_SHA" =~ ^[0-9a-f]{40}$ ]] || die "RELEASE_SHA must be 40 hex chars (got: $RELEASE_SHA)"
}

git_tip_matches() {
  require_sha
  local tip
  tip="$(git rev-parse "$DEPLOY_BRANCH" 2>/dev/null || git rev-parse "origin/$DEPLOY_BRANCH")"
  [[ "$tip" == "$RELEASE_SHA" ]] || die "Branch $DEPLOY_BRANCH tip is $tip, expected RELEASE_SHA=$RELEASE_SHA"
  info "Git tip matches RELEASE_SHA"
}

cmd_plan() {
  require_sha
  cat <<EOF

Anchor acquisition — shadow rollout plan
----------------------------------------
Release SHA (integration):     $RELEASE_SHA
Deploy branch:                 $DEPLOY_BRANCH
Full regression workflow:      $FULL_REGRESSION_WORKFLOW
App URL (post-deploy checks):  $APP_URL

Outstanding technical debt (NOT resolved by this release):
  - Max semantic generalization acceptance target: 38/50 graded turns still fail
    the aspirational bar (docs/P0-MAX-SEMANTIC-GENERALIZATION-AUDIT.md,
    docs/P0-MAX-REASONING-001-BASELINE.md). CI tracks it as it.todo — non-blocking.

Kill switches (must remain until replacement canary approval):
  - Program mode shadow / preparationOnly — NO production sending
  - Do NOT authorize frozen envelopes for live dispatch
  - GOVERNED_ANCHOR_PAIGE remains production default; sending autosend OFF

Migration order (before code that depends on new indexes):
  1. Existing governed outbound schema (already on DB)
  2. migrations/2026-12-02-anchor-acquisition-candidate-decisions.sql
  3. migrations/2026-12-02-anchor-envelope-program-day-index.sql (if not in (2))
  4. migrations/2026-12-03-bouncer-api-spend.sql (Bouncer api_usage reservation policy 20/200)
  5. migrations/2026-10-06-ao-mailbox-001.sql — only if ao_communication_identities missing

Post-deploy replacement canary (Render shell, survives instance replacement):
  node scripts/engineering/replacementCanaryReviewOrchestrator.cjs --confirm-production

EOF
  git_tip_matches || echo "WARN: checkout $DEPLOY_BRANCH @ $RELEASE_SHA before migrate/deploy"
}

cmd_verify_ci() {
  require_sha
  command -v gh >/dev/null || die "gh CLI required for verify-ci"
  local run_id conclusion status
  run_id="$(gh run list --repo "$REPO" --workflow "$FULL_REGRESSION_WORKFLOW" \
    --branch "$DEPLOY_BRANCH" --json databaseId,headSha,conclusion,status \
    --jq ".[] | select(.headSha == \"$RELEASE_SHA\") | .databaseId" | head -1)"
  [[ -n "$run_id" ]] || die "No full-regression run found for $RELEASE_SHA"
  conclusion="$(gh run view "$run_id" --repo "$REPO" --json conclusion --jq .conclusion)"
  status="$(gh run view "$run_id" --repo "$REPO" --json status --jq .status)"
  info "Full regression run $run_id: status=$status conclusion=$conclusion"
  [[ "$status" == "completed" && "$conclusion" == "success" ]] \
    || die "Full regression not green for $RELEASE_SHA (wait for run $run_id)"
  gh run view "$run_id" --repo "$REPO" --json jobs --jq '.jobs[] | "\(.name): \(.conclusion)"'
}

cmd_migrate() {
  require_sha
  [[ -n "${DATABASE_URL:-}" ]] || die "DATABASE_URL required for migrate"
  command -v psql >/dev/null || die "psql required"
  local f
  for f in \
    migrations/2026-12-02-anchor-acquisition-candidate-decisions.sql \
    migrations/2026-12-02-anchor-envelope-program-day-index.sql \
    migrations/2026-12-03-bouncer-api-spend.sql
  do
  if [[ -f "$f" ]]; then
    info "Applying $f"
    psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f "$f"
  else
    die "Missing migration file: $f"
  fi
  done
  if [[ -f migrations/2026-10-06-ao-mailbox-001.sql ]]; then
    local exists
    exists="$(psql "$DATABASE_URL" -tAc "SELECT to_regclass('public.ao_communication_identities') IS NOT NULL" || true)"
    if [[ "$exists" != "t" ]]; then
      info "Applying migrations/2026-10-06-ao-mailbox-001.sql (table absent)"
      psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/2026-10-06-ao-mailbox-001.sql
    else
      info "Skipping ao-mailbox migration (ao_communication_identities already exists)"
    fi
  fi
  info "Migrations complete"
}

cmd_deploy_gate() {
  require_sha
  git_tip_matches
  cat <<EOF

Manual GitHub Actions — Render production release gate
------------------------------------------------------
1. Open: https://github.com/$REPO/actions/workflows/render-release-gate.yml
2. Click "Run workflow"
3. Branch: $DEPLOY_BRANCH
4. sha (required): $RELEASE_SHA
5. Run workflow

The job refuses unless:
  - sha is the current tip of $DEPLOY_BRANCH
  - "Full platform regression (off PR path)" succeeded for that sha
  - RENDER_DEPLOY_HOOK_URL secret is configured (environment: production)

Render must have auto-deploy OFF. This hook deploys exactly $RELEASE_SHA.

EOF
}

cmd_post_deploy() {
  require_sha
  info "GET $APP_URL/api/status (expect 200, no outbound send side effects)"
  curl -fsS "$APP_URL/api/status" | head -c 2048 || die "status check failed"
  echo ""
  info "Confirm tenant 10 program remains shadow/preparationOnly via operator dashboard — not automated here."
  info "Do NOT authorize daily outbound send until replacement canary approval."
}

cmd_post_deploy_shadow() {
  require_sha
  [[ -n "${DATABASE_URL:-}" ]] || die "DATABASE_URL required (Render shell already injects it)"
  export RELEASE_SHA
  export APP_URL
  export SUPERSEDE_APPROVAL_REF="${SUPERSEDE_APPROVAL_REF:-anchor-post-deploy-shadow-${RELEASE_SHA:0:8}}"
  info "Running post-deploy shadow rollout (sending stays OFF). Approval ref: $SUPERSEDE_APPROVAL_REF"
  node scripts/engineering/replacementCanaryReviewOrchestrator.cjs --confirm-production
}

SUB="${1:-plan}"
case "$SUB" in
  plan) cmd_plan ;;
  verify-ci) cmd_verify_ci ;;
  migrate) cmd_migrate ;;
  deploy-gate) cmd_deploy_gate ;;
  post-deploy) cmd_post_deploy ;;
  post-deploy-shadow) cmd_post_deploy_shadow ;;
  *)
    die "Usage: $0 {plan|verify-ci|migrate|deploy-gate|post-deploy|post-deploy-shadow}"
    ;;
esac