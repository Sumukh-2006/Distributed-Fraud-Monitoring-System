#!/usr/bin/env bash
# Recomputes the last N minutes of live scores offline and compares: deploy/parity.sh 30
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose -f deploy/compose.yml run --rm --no-deps -T -w /work/vm2 -e SPARK_MASTER_URL='local[2]' stream bash -c \
  'export PYTHONPATH=/work/vm2:$PYTHONPATH MODEL_PATH="models/$(cat models/CURRENT)"; python3 /work/vm3/verifier/verify_parity.py --minutes '"${1:-30}" 2>&1 \
  | tr '\r' '\n' | grep -E '^\{"checked|Error' 
