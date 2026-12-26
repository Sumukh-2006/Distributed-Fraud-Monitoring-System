# How fast is it?

**One 4-core, 16 GB machine keeps up with 500 payments a second.** Half are decided within 12.5 s and 95% within 19 s, measured from
Kafka receiving a payment to the stored decision. Batches start every 10 s, so several seconds of that is waiting for the next batch.

![Time to a decision as traffic grows](speed.png)

| Payments a second | Half decided within | 95% decided within | Slowest 5% of batches take over | Keeps up |
|---:|---:|---:|---:|---|
| 50 | 10.1 s | 14.8 s | 8.7 s | Yes |
| 200 | 11.0 s | 16.3 s | 11.2 s | Yes |
| 500 | 12.5 s | 19.1 s | 13.6 s | Yes |
| 700 | 13.7 s | 22.3 s | 16.8 s | No, just missed |

Each rate ran for 3 minutes with the full system: rules, both models, graph, and all tables on HDFS. "Keeps up" was fixed before the
run: the last payment must be decided within 25 s of arriving. At 700 it took 25.8 s.

## What limits it

At 500 payments a second:

| | Half decided within | 95% decided within |
|---|---:|---:|
| 4 Kafka partitions, 2 workers | 12.5 s | 19.1 s |
| 1 Kafka partition, 2 workers | 12.8 s | 19.3 s |
| 4 Kafka partitions, 1 worker | 11.2 s | 17.6 s |

Neither Kafka nor the number of workers is the limit here. Everything shares the same 4 cores, and much of each batch is planning
and committing tables, which happens on the driver. **So this test does not show that adding machines makes it faster.** That would need
workers on their own machines, which the student account's core limit does not allow at this size.

## What the test changed

The first run could not even keep up with 200 a second. One batch took 264 s. Four causes were found and fixed:

| Cause | Fix |
|---|---|
| The v1 rules ran twice per batch, because Spark rebuilds a cached result when a table behind it is written | The cached result no longer depends on that table |
| The rules check every payment slowly in Python | Only accounts that could trigger a window rule take that path |
| Spark workers used 750 MB beyond their Java heap, and Linux killed them | Fewer native memory pools, and more headroom |
| GraphFrames started thousands of small tasks above 20,000 links | Groups are found in memory up to 100,000 links |

The same test then took 18.1 s instead of 264.8 s for 95% of decisions.

## Read these numbers with care

- More traffic here means more customers: every 50 payments a second get their own 20,000 accounts. The before and after comparison kept
  the same 20,000 accounts, so each paid far more often and up to a third of payments looked like bursts. That is the harder case.
- The extra accounts have no payment history, so looking up their usual behaviour is cheaper than it would be for real customers.
- Three minutes per rate does not show slow growth over days.
- The 50 and 200 runs used commit `6938bf6`, the others `ddb4b34`, which differs in input checks and the batch size limit.

Repeat it with `python3 deploy/bench.py`. Raw numbers: [`rates.csv`](rates.csv).
