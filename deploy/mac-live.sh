#!/usr/bin/env bash
# The same live system on a Mac, public through Tailscale Funnel. No ports are opened on the home network.
#   deploy/mac-live.sh start | stop | status
set -euo pipefail
cd "$(dirname "$0")/.."
TS=$(command -v tailscale || echo /Applications/Tailscale.app/Contents/MacOS/Tailscale)
case "${1:-}" in
  start)
    docker compose -f deploy/compose.yml up -d --build
    "$TS" funnel --bg 8501
    # Keep the Mac awake for as long as the system runs
    pgrep -f 'caffeinate -is -w' >/dev/null || (nohup caffeinate -is -w "$(pgrep -x com.docker.backend | head -1)" >/dev/null 2>&1 &) ;;
  stop) "$TS" funnel --https=443 off || true; docker compose -f deploy/compose.yml stop ;;
  status) "$TS" funnel status; docker compose -f deploy/compose.yml ps --format '{{.Service}} {{.Status}}' ;;
  *) grep '^#  ' "$0"; exit 2 ;;
esac
