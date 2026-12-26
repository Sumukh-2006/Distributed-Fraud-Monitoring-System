#!/usr/bin/env bash
# Prepares storage, fills in missing history, then runs the scoring job. Docker restarts it if it exits.
set -euo pipefail
cd /work/vm2

export MODEL_VERSION="$(cat models/CURRENT)"
export MODEL_PATH="$HDFS_NAMENODE/models/$MODEL_VERSION"
export SPARK_MASTER_URL="spark://spark-master:7077"
export PYSPARK_PYTHON=python3

if [ ! -f /data/live.parquet ]; then
  python3 /work/vm1/generate_v2.py --out /data/live.tmp.parquet --seed 4242
  python3 /work/vm1/scenarios.py --add-baseline /data/live.tmp.parquet
  mv /data/live.tmp.parquet /data/live.parquet
fi

SUBMIT=(spark-submit --master "$SPARK_MASTER_URL"
  --driver-memory "${DRIVER_MEMORY:-2g}" --executor-memory 1g
  --conf spark.driver.host=stream --conf spark.driver.bindAddress=0.0.0.0
  # Do not idle up to 3 s per stage hoping for a data-local slot: batches are tiny and the network is fast.
  --conf spark.locality.wait=0s
  --conf spark.sql.shuffle.partitions=4 --conf spark.default.parallelism=4
  --conf "spark.hadoop.dfs.replication=${HDFS_REPLICATION:-1}"
  --conf spark.hadoop.dfs.client.block.write.replace-datanode-on-failure.policy=NEVER
  # Closing an HDFS file asks the NameNode whether the data has arrived, and by default sleeps 400 ms before asking
  # again. Each commit closes several tiny files, which cost seconds per batch. Start at 10 ms, with more retries.
  --conf spark.hadoop.dfs.client.block.write.locateFollowingBlock.initial.delay.ms=10
  --conf spark.hadoop.dfs.client.block.write.locateFollowingBlock.retries=12
  # Headroom for the driver. Every small broadcast join reserves whole pages (8 MB by default) until Java cleans up,
  # and the history shown in Spark's own web page lives in the same memory.
  --conf spark.buffer.pageSize=1m --conf spark.cleaner.periodicGC.interval=5min
  --conf spark.sql.ui.retainedExecutions=100 --conf spark.ui.retainedJobs=300 --conf spark.ui.retainedStages=300
  # If a join ever stalls, give up after 2 minutes instead of 5. The batch is then replayed.
  --conf spark.sql.broadcastTimeout=120
  --conf spark.executorEnv.PYTHONPATH="$PYTHONPATH"
  --conf spark.ui.showConsoleProgress=false)

python3 -m app.prepare /data/live.parquet "models/$MODEL_VERSION"

case "${BOOTSTRAP:-live}" in
  live)  "${SUBMIT[@]}" app/bootstrap_live.py --input "$HDFS_NAMENODE/data/live.parquet" ;;
  as-is) "${SUBMIT[@]}" app/bootstrap_live.py --input "$HDFS_NAMENODE/data/live.parquet" --until "$BOOTSTRAP_UNTIL" ;;
esac

exec "${SUBMIT[@]}" app/stream_job.py
