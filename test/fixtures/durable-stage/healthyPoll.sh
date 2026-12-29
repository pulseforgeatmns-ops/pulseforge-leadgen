#!/bin/sh
# Minimal, real Linux IPC child for the 200ms capacity tests. No database,
# networking or timers. The parent still validates the entire echoed fence.
set -eu
test "${NODE_CHANNEL_FD:-}" = 3
printf '%s\n' '{"type":"ready"}' >&3
IFS= read -r message <&3
case "$message" in
  '{"type":"run",'*'}') ;;
  *) exit 74 ;;
esac
binding=${message#*,}
binding=${binding%?}
printf '{"type":"terminal",%s,"outcome":{"status":"completed","reason":null},"evidenceRefs":{"integrationIds":["fixture-integration"]},"proof":{"verifiedPoll":true,"integrationCount":1}}\n' "$binding" >&3
