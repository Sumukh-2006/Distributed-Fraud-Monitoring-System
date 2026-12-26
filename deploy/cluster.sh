#!/usr/bin/env bash
# The failure lab on three real machines: temporary, about $0.25 an hour in total.
#
#   deploy/cluster.sh create            three machines on a private Azure network
#   deploy/cluster.sh deploy            build and start everything
#   deploy/cluster.sh run <experiment>  clean | executor | master_driver | machine | late_ok | late_dropped
#   deploy/cluster.sh all               every experiment
#   deploy/cluster.sh destroy           delete the machines and check that nothing is left
#
# Machine 1: Kafka, Spark master, driver. Machine 2: Kafka, NameNode, data node, worker. Machine 3: Kafka, data node, worker.
set -euo pipefail
cd "$(dirname "$0")/.."
source deploy/.env
# The core limit is per region, so another region lets this run next to the live site.
REGION=${CLUSTER_REGION:-$AZURE_REGION}
GROUP=fraud-v2-cluster SIZE=${CLUSTER_SIZE:-Standard_B2as_v2} KEY=$HOME/.ssh/fraud_v2 OUT=evidence/v2_cluster
UNTIL=2026-12-12T12:00:00 PAYMENTS=5000 RATE=50 STATE=.superpowers/cluster.env
mkdir -p "$OUT/runs" .superpowers
[ -f $STATE ] && source $STATE
SSH="-i $KEY -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=$HOME/.ssh/fraud_v2_hosts -o ServerAliveInterval=15 -o LogLevel=ERROR"
on() { local pub="PUB$1"; ssh $SSH "azureuser@${!pub}" "${@:2}"; }
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
settings() {
  echo "export IP1=$IP1 IP2=$IP2 IP3=$IP3 COMPOSE_PROJECT_NAME=fraudlab BROKERS=kafka1:9092,kafka2:9092,kafka3:9092" \
    "KAFKA_VOTERS=1@kafka1:9093,2@kafka2:9093,3@kafka3:9093 REPLICAS=3 MIN_IN_SYNC=2 HDFS_REPLICATION=2 BOOTSTRAP=as-is FAIL_ON_DATA_LOSS=true" \
    "BOOTSTRAP_UNTIL=$UNTIL RUN_ID=${RUN_ID:-none} TOPIC=${TOPIC:-none};"
}
dc() { on "$1" "cd /opt/fraud && $(settings) sudo -E docker compose -f deploy/compose.yml -f deploy/compose.lab.yml -f deploy/compose.cluster.yml --progress quiet ${*:2}"; }

create() {
  local me; me=$(curl -sS https://checkip.amazonaws.com)
  [ -f "$KEY" ] || ssh-keygen -q -t ed25519 -N '' -C fraud-v2 -f "$KEY"
  az group create -n $GROUP -l "$REGION" -o none
  az network nsg create -g $GROUP -n nsg -o none
  az network nsg rule create -g $GROUP --nsg-name nsg -n ssh --priority 100 --access Allow --protocol Tcp \
    --destination-port-ranges 22 --source-address-prefixes "$me/32" -o none
  az network vnet create -g $GROUP -n net --address-prefix 10.20.0.0/24 --subnet-name lab --subnet-prefix 10.20.0.0/24 -o none
  for i in 1 2 3; do
    az vm create -g $GROUP -n "m$i" --image Ubuntu2404 --size "$SIZE" --os-disk-size-gb 32 --storage-sku StandardSSD_LRS \
      --admin-username azureuser --ssh-key-values "$KEY.pub" --vnet-name net --subnet lab --nsg nsg \
      --private-ip-address "10.20.0.1$i" --public-ip-sku Standard -o none &
  done; wait
  [ "$(az vm list -g $GROUP --query 'length(@)' -o tsv)" = 3 ] || { echo "Azure did not create all three. Try another CLUSTER_SIZE or CLUSTER_REGION, after: $0 destroy"; exit 1; }
  : > $STATE
  for i in 1 2 3; do echo "IP$i=10.20.0.1$i PUB$i=$(az vm show -d -g $GROUP -n "m$i" --query publicIps -o tsv)" >> $STATE; done
  echo "three machines are up"
}

deploy() {
  for i in 1 2 3; do
    on $i "sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq docker.io docker-compose-v2 docker-buildx git >/dev/null 2>&1
      [ -d /opt/fraud ] || sudo git clone -q '$REPO' /opt/fraud
      cd /opt/fraud && sudo git fetch -q && sudo git checkout -q --detach 'origin/${CLUSTER_VERSION:-main}'
      sudo docker compose -f deploy/compose.yml build -q spark-master namenode" &
  done; wait
  dc 1 up -d --no-deps kafka1 spark-master & dc 2 up -d --no-deps kafka2 namenode datanode1 worker1 & dc 3 up -d --no-deps kafka3 datanode2 worker2 & wait
  until on 2 "sudo docker exec fraudlab-namenode-1 hdfs dfsadmin -report 2>/dev/null" | grep 'Live datanodes (2)' >/dev/null; do sleep 3; done
  echo "the cluster is running"
}

wait_log() { # pattern, seconds
  for _ in $(seq $(($2 / 3))); do on 1 "sudo docker logs --since $BEGAN fraudlab-stream-1 2>&1" | grep -E "$1" >/dev/null && return 0; sleep 3; done
  echo "gave up waiting for '$1'" >&2; return 1
}

run() {
  local name=$1 flags="" expect=$PAYMENTS ok=0; BEGAN=$(now)
  case $name in
    clean|executor|master_driver|machine) ;;
    late_ok) flags="--late-every 100 --late-by 40" ;;
    late_dropped) flags="--late-every 100 --late-by 3600"; expect=$((PAYMENTS - PAYMENTS / 100)) ;;
    *) echo "unknown experiment $name"; return 2 ;;
  esac
  RUN_ID="cl_${name}_$(date +%s)"; TOPIC="cl-$name-$(date +%s)"
  echo "== $name"
  dc 1 rm -sf stream >/dev/null 2>&1 || true
  dc 1 run --rm --no-deps -T topics >/dev/null
  dc 1 up -d --no-deps stream
  wait_log "Streaming query started" 360
  dc 1 run -d --rm --no-deps --name sender replay python3 vm1/replay.py --input /data/live.parquet --mode as-is \
     --since $UNTIL --limit $PAYMENTS --rate $RATE $flags >/dev/null
  wait_log '\[Batch 1\] [0-9]+ payments' 240
  local broke; broke=$(now)
  case $name in
    executor) on 3 "sudo docker kill fraudlab-worker2-1" >/dev/null ;;
    master_driver) on 1 "sudo docker kill fraudlab-spark-master-1 fraudlab-stream-1; sleep 10; sudo docker start fraudlab-spark-master-1 fraudlab-stream-1" >/dev/null ;;
    machine) az vm stop -g $GROUP -n m3 --skip-shutdown -o none 2>/dev/null; echo "machine 3 is off since $(now)" ;;
  esac
  on 1 "sudo mkdir -p /opt/out"
  dc 1 run --rm --no-deps -T -v /opt/out:/out -v /opt/fraud/deploy/compare_runs.py:/work/vm2/compare_runs.py:ro -w /work/vm2 \
    stream python3 compare_runs.py export "$RUN_ID" "/out/$name.parquet" --expect $expect 2>/dev/null | grep stored: || ok=1
  on 1 "cat /opt/out/$name.parquet" > "$OUT/runs/$name.parquet"
  on 1 "sudo docker logs --since $broke fraudlab-stream-1 2>&1" | grep -oE '^[0-9: ,-]+ \[INFO\] FraudMonitoringJob: \[Batch [0-9]+\].*' > "$OUT/runs/$name.log" || true
  case $name in
    executor) on 3 "sudo docker start fraudlab-worker2-1" >/dev/null ;;
    machine) az vm start -g $GROUP -n m3 -o none; sleep 30 ;;
  esac
  if [ "$name" != clean ]; then
    docker run --rm -v "$PWD/$OUT/runs:/out" -v "$PWD/deploy/compare_runs.py:/c.py:ro" fraud-app:dev \
      python3 /c.py compare /out/clean.parquet "/out/$name.parquet" > "$OUT/$name.json" || ok=1
    cat "$OUT/$name.json"
  fi
  echo "$name broke=$broke result=$([ $ok = 0 ] && echo SAME || echo DIFFERENT)" | tee -a "$OUT/runs/summary.txt"
}

case "${1:-}" in
  create) create ;;
  deploy) deploy ;;
  run) run "$2" ;;
  all) for e in clean executor master_driver machine late_ok late_dropped; do run $e || true; done ;;
  destroy) az group delete -n $GROUP --yes -o none; rm -f $STATE; echo "left in $GROUP: $(az group exists -n $GROUP)" ;;
  ssh) on "$2" "${@:3}" ;;
  *) grep '^#  ' "$0"; exit 2 ;;
esac
