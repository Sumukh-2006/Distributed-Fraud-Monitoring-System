# Interview questions, answered from our own measurements

Say the short answer first. The rest is there if they ask for more. Every number links to a saved report.

## The one-minute version

"Payments arrive in Kafka. Spark scores them in small batches every 10 seconds. Three detectors look at each payment: fixed
rules, a model of the account's normal behaviour, and a graph of who paid whom in the last 15 minutes. A small logistic
regression combines them into approve, review or block, with reasons in plain English. Results go to Iceberg tables on HDFS. We
broke it seven ways, and every score matched the undisturbed run."

## The eleven questions from the project plan

**1. Why GraphFrames and not GraphX?**
GraphX has no Python API. GraphFrames works on DataFrames from Python and uses GraphX underneath for connected components.
We use GraphFrames to find three-account cycles. For group sizes in small live snapshots we use union-find in memory,
because starting GraphFrames took 3 to 4 s for a few hundred edges. A test checks that both give the same answer.

**2. Why not train the model on the rule engine's output?**
It would only learn to copy the rules. Our labels come from how each payment was generated. The proof that they are independent:
the rules catch 0% of account takeovers and mule rings, and 66% of bursts. [Results](RESULTS.md)

**3. Why keep the rules if the model is better?**
Three reasons: a hard floor (₹50,000 or more is always reviewed), an explanation an auditor accepts, and an exact reference for
testing the pipeline. They do not improve the ranking: 0.747 with rules against 0.749 without. Say so before they find it.

**4. How do you avoid train/serve skew?**
Training and live scoring call the same `build_features` and `graph_features`. A test streams 600 payments and compares them with
offline scoring to within 0.000000001. `verify_parity.py` repeats that check on the running system.
It matters: running live exposed a bug that unit tests had missed (see "Tell me about a hard bug").

**5. GraphFrames is batch-only, so in what sense is this near real-time?**
Rules and the behaviour model use everything up to the payment itself. The graph is a snapshot refreshed every minute, so it is
30 to 90 seconds old. That is why the first payments of a ring can pass.

**6. What happens if the driver dies in the middle of a write?**
Spark replays the batch from its checkpoint with the same Kafka offsets. Each table commit is atomic, and rows are inserted only
if their id is new. We killed the driver mid-run: it was back in 58 s with 0 of 5,000 rows different.
[Failures](../../evidence/v2_failures/README.md)

**7. Why PR-AUC instead of accuracy?**
Fraud is about 1% of payments, so approving everything is 99% accurate. PR-AUC only rewards finding fraud without false alarms.

**8. Why did the ensemble beat each part?**
The parts fail on different fraud. Behaviour alone flags 68% of ring payments, because a mule's payment looks normal on its own.
With the graph it is 90%. On round trips, which no model was trained on, the ensemble is worse: 50% against 65%.

**9. How do you stop Iceberg small-file and snapshot growth?**
Every hour, between batches, the job merges small files, expires table versions older than 24 hours and deletes old rows. It runs
inside the job so that there is only one writer.

**10. What are the limits of your synthetic data?**
We designed the fraud, so the scores prove that the system works, not that it would do well at a bank. To test that, we retrained on
IBM's public dataset. PR-AUC fell from 0.815 to 0.206, where chance is 0.001. [External check](../../evidence/v2_external/README.md)

**11. What was wrong with v1's full-history reload, and how did you measure the fix?**
Every batch read all past payments onto the driver. A batch took 5 s with 2,000 stored payments and 32 s with 20,000. Now it reads
240 s of history and takes 1.6 s with 200,000. [Measurements](../../evidence/v2_bounded_history/README.md)

## Distributed systems

**Is it exactly-once?**
The effect is. Delivery is at-least-once: the sender retries, and Spark can replay a batch. Ids make repeats harmless. We sent every
payment twice and stored 5,000 results for 5,000 payments.

**Why 240 seconds of history when the rule window is 120?**
A new payment can change a neighbour up to 120 s away, and judging that neighbour needs its own 120 s. Loading only 120 s, as first
planned, gave wrong decisions in our tests.

**Why key Kafka messages by source account?**
Order is kept only within a partition. One account's payments must stay in order for bursts to make sense.

**What if one partition falls behind?**
The graph waits 30 s before using a snapshot. The clock decides which snapshot a payment uses, not the batch number, so a crash or
a different batch size cannot change a score.

**What does `acks=all` with `min.insync.replicas=2` give you?**
A payment is confirmed only when two of three brokers have it, so losing one broker loses nothing. We killed one. The sender
waited 30 s, sent again to the new leaders, and nothing was lost.

**What are the single points of failure?**
The HDFS NameNode and the Spark driver. With the NameNode down for 30 s, the job stopped for 97 s and then caught up from Kafka. A
standby NameNode would fix that. The public site runs on one machine with one broker, because the student credit pays for one.

**Containers on one computer are not really distributed, are they?**
Correct, so we also ran it on three machines on a real network. We killed a worker, then the driver and
Spark master, then switched off a whole machine that held a Kafka broker, a data node and half the workers. All 5,000 results
stayed the same each time. The machine cost a pause of 163 s, the driver and master 188 s. [Cluster](../../evidence/v2_cluster/README.md)

**What happens to late payments?**
Up to 1 minute late is accepted. Later than that is dropped, and the Health page counts the drops.

**How fast is it?**
On one 4-core machine it keeps up with 500 payments a second: half are decided within 12.5 s, 95% within 19 s. 700 just misses our limit.
One worker was as fast as two, because they share the same cores and the driver does much of the work. So we measured one machine's
capacity, not that adding machines makes it faster. Say that before they ask. [Speed test](../../evidence/v2_speed/README.md)

**What would you change at 100 times the traffic?**
More partitions and workers first, since the rules, features and models already run on the workers. Then the graph: group sizes would go back
to GraphFrames above 100,000 links. Then a second NameNode. The thresholds would need retraining, because dense traffic changes the graph.

## Tell me about a hard bug

Pick one, and tell it as problem, evidence, cause, fix, proof.

**Live payments were invisible.** I launched a mule ring on the live system and nothing was caught, though offline tests flagged 90%.
The stored graph score was the same number, 0.028, for every payment. Spark runs a streaming batch in a cloned session. We wrote
through the clone and read through the original, whose table cache was stale. I reproduced it in a test with two sessions, down to the same
number, then made each batch use one session. The parity check went from 28 of 456 payments different to 0 of 124.

**Batches took 9 s for 1 s of work.** The same code took about 1.7 s in one process. I sampled the driver's threads: most of the waiting was
in `completeFile`. When HDFS closes a file, the client sleeps 400 ms before asking again whether it is stored, and each commit closes several
small files. Starting that wait at 10 ms cut batches on the server from about 9.5 s to 6 s.

**The rules ran twice, and nobody noticed.** At 200 payments a second one batch took 264 s. The slowest stages used 0.5 s of Java time in
180 s, so the time went into Python: the v1 rules, at about 2 ms a payment. They also ran twice, because the cached result was built from
the table being written, and Spark rebuilds such a cache after each write. I cut that link, and sent only accounts that could
trigger a window rule through the slow code. 9,000 payments went from 19.8 s to 0.23 s, and tests check that the answers are identical.

**One broken message could stop everything.** An independent review found it. The code that sets broken messages aside had only been tested
with hand-made batches. In a real stream it looked for its data in the wrong Spark session and crashed, and after every restart it met
the same message again. The lesson: test through the real entry point, not just the function.

**The live site froze after 90 batches.** The short tests had all passed. The first long run found it: after 15 minutes the page stood
still for 8 minutes, until a join timed out and the job restarted. The log said the driver could not reserve memory. More memory only
delayed it, so I took a heap dump. After 65 batches it held 139 Spark sessions and 136 cached plans, and following one of them showed a chain:
each batch's plan pointed to the one before. Every batch registered a temporary view and never dropped it, and Spark copies the views into
each session it makes for a cached query. Python objects that refer to each other in circles kept more alive. I drop the views, collect
the circles after each batch, and a test fails without either. After 299 batches the driver held 4 sessions. The lesson: a job that runs
for ever needs a test that runs for hours.

## Questions to ask yourself before the interview

- Can I draw the path of one payment, naming what is stored at each step?
- Can I explain why each of the three detectors misses something?
- Can I say what the numbers do not prove?
