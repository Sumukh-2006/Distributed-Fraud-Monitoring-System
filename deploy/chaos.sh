#!/usr/bin/env bash
# The failure lab. Scores the same 5,000 payments once in peace and once per failure, then compares every row.
#
#   deploy/chaos.sh up                 start 3 brokers, 2 data nodes, master and 2 workers
#   deploy/chaos.sh clean              the reference run
#   deploy/chaos.sh worker|driver|master|broker|datanode|namenode|duplicates
#   deploy/chaos.sh all                everything, one after the other
#   deploy/chaos.sh down               stop the lab and delete its data
set -euo pipefail  # so never `| grep -q`: it quits early and the writer then counts as failed
cd "$(dirname "$0")/.."

export COMPOSE_PROJECT_NAME=fraudlab
export BROKERS=kafka1:9092,kafka2:9092,kafka3:9092 KAFKA_VOTERS=1@kafka1:9093,2@kafka2:9093,3@kafka3:9093
export REPLICAS=3 MIN_IN_SYNC=2 HDFS_REPLICATION=2 BOOTSTRAP=as-is FAIL_ON_DATA_LOSS=true BOOTSTRAP_UNTIL=2026-12-12T12:00:00
PAYMENTS=${PAYMENTS:-5000} RATE=${RATE:-50}
OUT=evidence/v2_failures; mkdir -p "$OUT/runs"
dc() { docker compose -f deploy/compose.yml -f deploy/compose.lab.yml --progress quiet "$@"; }
box() { echo "fraudlab-$1-1"; }
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

up() {
  dc up -d kafka1 kafka2 kafka3 namenode datanode1 datanode2 spark-master worker1 worker2
  until dc exec -T namenode hdfs dfsadmin -report 2>/dev/null | grep 'Live datanodes (2)' >/dev/null; do sleep 3; done
  echo "lab is up"
}

wait_log() { # container, pattern, seconds
  for _ in $(seq "$3"); do docker logs --since "$BEGAN" "$1" 2>&1 | grep -E "$2" >/dev/null && return 0; sleep 1; done
  echo "gave up waiting for '$2' in $1" >&2; return 1
}

inject() {
  case "$1" in
    clean|duplicates) return ;;
    worker)   docker kill "$(box worker1)" >/dev/null ;;
    driver)   docker kill "$(box stream)" >/dev/null; sleep 5; docker start "$(box stream)" >/dev/null ;;
    master)   docker kill "$(box spark-master)" >/dev/null; sleep 30; docker start "$(box spark-master)" >/dev/null ;;
    broker)   docker kill "$(box kafka2)" >/dev/null ;;
    datanode) docker kill "$(box datanode1)" >/dev/null ;;
    namenode) docker kill "$(box namenode)" >/dev/null; sleep 30; docker start "$(box namenode)" >/dev/null ;;
  esac
}

run() {
  local name=$1 twice="" ; BEGAN=$(now)
  export RUN_ID="lab_${name}_$(date +%s)" TOPIC="lab-$name-$(date +%s)"
  [ "$name" = duplicates ] && twice=--twice
  echo "== $name"
  dc rm -sf stream topics >/dev/null 2>&1 || true
  dc run --rm topics >/dev/null
  dc up -d --no-deps stream
  wait_log "$(box stream)" "Streaming query started" 240
  dc run -d --rm --no-deps --name fraudlab-sender replay python3 vm1/replay.py --input /data/live.parquet --mode as-is \
     --since "$BOOTSTRAP_UNTIL" --limit "$PAYMENTS" --rate "$RATE" $twice >/dev/null
  wait_log "$(box stream)" '\[Batch 1\] [0-9]+ payments' 180
  local broke; broke=$(now); inject "$name"
  local ok=0
  dc run --rm --no-deps -T -v "$PWD/$OUT/runs:/out" -v "$PWD/deploy/compare_runs.py:/work/vm2/compare_runs.py:ro" -w /work/vm2 \
     stream python3 compare_runs.py export "$RUN_ID" "/out/$name.parquet" --expect "$PAYMENTS" 2>/dev/null | grep stored: || ok=1
  docker logs --since "$broke" "$(box stream)" 2>&1 | grep -oE '^[0-9: ,-]+ \[INFO\] FraudMonitoringJob: \[Batch [0-9]+\].*' > "$OUT/runs/$name.log" || true
  docker rm -f fraudlab-sender >/dev/null 2>&1 || true
  docker start "$(box worker1)" "$(box kafka2)" "$(box datanode1)" >/dev/null
  if [ "$name" != clean ]; then
    docker run --rm -v "$PWD/$OUT/runs:/out" -v "$PWD/deploy/compare_runs.py:/c.py:ro" fraud-app:dev \
      python3 /c.py compare /out/clean.parquet "/out/$name.parquet" > "$OUT/$name.json" || ok=1
    cat "$OUT/$name.json"
  fi
  echo "$name broke=$broke next_batch=$(head -1 "$OUT/runs/$name.log" | cut -c1-19) result=$([ $ok = 0 ] && echo SAME || echo DIFFERENT)" | tee -a "$OUT/runs/summary.txt"
  return $ok
}

case "${1:-}" in
  up) up ;;
  down) dc down -v ;;
  all) up; for f in clean worker driver master broker datanode namenode duplicates; do run $f || true; done ;;
  clean|worker|driver|master|broker|datanode|namenode|duplicates) run "$1" ;;
  *) grep '^#  ' "$0"; exit 2 ;;
esac
