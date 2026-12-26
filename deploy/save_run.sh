#!/usr/bin/env bash
# Saves the last two hours of the running system as the recorded run the public demo shows.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=vm4/dashboard/recorded; mkdir -p $OUT
docker compose -f deploy/compose.yml exec -T web sh -c 'tar -C "$(readlink -f /snapshot/current)" -cf - scores.parquet status.json' | tar -xf - -C $OUT
ls -la $OUT
