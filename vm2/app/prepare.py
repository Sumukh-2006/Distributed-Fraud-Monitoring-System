"""Waits for HDFS, then uploads the replay data and the trained model if they are not there yet.

Usage: python -m app.prepare <replay file> <model folder>
"""
import os
import sys
import time

from pyspark.sql import SparkSession


def main(data: str, model: str) -> None:
    root = os.environ["HDFS_NAMENODE"]
    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false") \
        .config("spark.hadoop.dfs.replication", os.getenv("HDFS_REPLICATION", "1")) \
        .config("spark.hadoop.ipc.client.connect.max.retries", "2").getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path
    fs = None
    for attempt in range(60):
        try:
            fs = path(root + "/").getFileSystem(conf)
            probe = path(f"{root}/.probe")
            fs.create(probe, True).close()  # fails while the NameNode is starting or in safe mode
            fs.delete(probe, False)
            break
        except Exception:  # noqa: BLE001
            print(f"waiting for HDFS ({attempt + 1})", flush=True)
            time.sleep(5)
    else:
        sys.exit("HDFS did not become ready")
    for local, target in ((data, f"{root}/data/live.parquet"), (model, f"{root}/models/{os.path.basename(model)}")):
        if not fs.exists(path(target)):
            part = path(target + ".uploading")
            fs.delete(part, True)
            fs.mkdirs(path(target).getParent())
            fs.copyFromLocalFile(False, True, path(f"file://{os.path.abspath(local)}"), part)
            fs.rename(part, path(target))  # a half-finished upload is never mistaken for a complete one
            print("uploaded", target, flush=True)
    spark.stop()


if __name__ == "__main__":
    main(*sys.argv[1:3])
