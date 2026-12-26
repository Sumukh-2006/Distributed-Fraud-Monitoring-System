# The same tests on three real machines

Containers on one computer share its disk, memory and network. So the system was also run on three separate Azure machines
(2 cores and 8 GB each, in one private network) on 26 December 2026. The machines were deleted afterwards.

| Machine | Runs |
|---|---|
| 1 | Kafka broker, Spark master, driver |
| 2 | Kafka broker, HDFS NameNode, data node, Spark worker |
| 3 | Kafka broker, HDFS data node, Spark worker |

The same 5,000 payments were scored each time, and every stored row was compared with the clean run: ids, scores, decisions,
reasons, graph snapshots and v1 rule results.

| What we did | What happened | Longest gap between results | Missing | Different |
|---|---|---:|---:|---:|
| Nothing (clean run) | The reference | 38 s | | |
| Killed the Spark worker on machine 3 | The other worker took over | 38 s | 0 | 0 |
| Killed the Spark master and the driver | Resumed from the checkpoint in HDFS | 188 s | 0 | 0 |
| **Switched off machine 3 without a shutdown** | Kafka, HDFS and Spark each carried on with what was left | 163 s | 0 | 0 |
| Sent every 100th payment 40 s late | Accepted, and nothing changed | 41 s | 0 | 0 |
| Sent every 100th payment an hour late | Older than the cut-off, so dropped as designed | 41 s | 36 | 28 |

## Reading the table

- Switching off a machine takes away a broker, a data node and half the Spark workers at once. It gives no error, so the other
  machines have to wait for timeouts. That is why one batch took almost 3 minutes.
- The driver and master also needed about 3 minutes on these small machines. In the lab on one computer, killing only the
  driver cost 58 s. Batches are up to 40 s apart here even without a failure.
- In the last row 50 payments were held back. All 36 missing ones are among them. The other 14 arrived at the end and were still
  newer than Spark's cut-off, so they were scored. 28 other payments got a slightly different score because the
  dropped ones were no longer part of their history. The combined decision changed for 2 of them, and the v1 rule decision for 4.
- Machine 1 was never switched off as a whole. It holds the only driver and Spark master, so it would have to come back first.
- These small machines are slower than the live one, and batches held up to 1,900 payments. The speed test is [here](../v2_speed/README.md).
- The code was commit `b5d30f3`, before the rules were made faster.

Repeat it with `deploy/cluster.sh create`, `deploy`, `all` and `destroy`. It costs about $0.30 an hour while the machines exist.
