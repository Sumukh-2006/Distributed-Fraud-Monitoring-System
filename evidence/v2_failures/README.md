# What happens when things break

The same 5,000 payments were scored once without failures and once per failure below, on 3 Kafka brokers, 1 NameNode,
2 data nodes, a Spark master, 2 workers and a driver, each in its own container on one computer. Every stored row was then compared:
payment ids, all four scores (within 0.000000001), decisions, reasons, graph snapshots, and the v1 rule results.

| What we did | What happened | Longest pause between batches | Missing | Duplicated | Different |
|---|---|---:|---:|---:|---:|
| Killed one of two Spark workers, for the rest of the run | Its tasks moved to the other worker | 12 s | 0 | 0 | 0 |
| Killed the driver, restarted 5 s later | It resumed from the checkpoint in HDFS | 58 s | 0 | 0 | 0 |
| Stopped the Spark master for 30 s | Running work continued without it | 14 s | 0 | 0 | 0 |
| Killed 1 of 3 Kafka brokers, for the rest of the run | Other brokers took over; the sender waited 30 s and sent again | 19 s | 0 | 0 | 0 |
| Killed 1 of 2 data nodes, for the rest of the run | Reads and writes used the other copy | 13 s | 0 | 0 | 0 |
| Stopped the HDFS NameNode for 30 s | The job failed, restarted by itself and resumed | 97 s | 0 | 0 | 0 |
| Sent every payment twice | One result per payment | 12 s | 0 | 0 | 0 |

The longest pause in the clean run was 12 s, because batches start every 10 s.

Repeat it with Docker and about 12 GB of memory: `deploy/chaos.sh all`. The raw comparisons are the JSON files here, and the batch logs are in `runs/`.

The NameNode is a single point of failure: while it is down nothing is stored, and work waits in Kafka. A second, standby NameNode would remove the pause.
