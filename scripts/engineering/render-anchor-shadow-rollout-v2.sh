#!/usr/bin/env bash
# Render shell launcher — delegates to the repo-native orchestrator (no /tmp copy, no pinned SHA).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
APP_ROOT="${RENDER_APP_ROOT:-${PULSEFORGE_APP_ROOT:-/opt/render/project/src}}"
cd "$APP_ROOT"
export NODE_PATH="${NODE_PATH:-$APP_ROOT/node_modules}"

[[ -n "${DATABASE_URL:-}" ]] || { echo "DATABASE_URL missing" >&2; exit 1; }
[[ -f "$APP_ROOT/server.js" || -f "$ROOT/server.js" ]] || { echo "Expected deploy tree with server.js" >&2; exit 1; }

exec node "$ROOT/scripts/engineering/replacementCanaryReviewOrchestrator.cjs" "$@"