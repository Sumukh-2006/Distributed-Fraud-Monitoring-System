# Study guide

One section per part of the build: what exists, why, where to look, and a question to test yourself with.

| # | What was built | Why | Read | Check yourself |
|---|---|---|---|---|
| 1 | One Docker image with pinned versions, and CI | Spark, Iceberg and GraphFrames only work in matching versions | `deploy/Dockerfile.spark`, `.github/workflows/ci.yml` | Why does CI use the same image as the live system? |
| 2 | A public demo that is always on | A link on a resume must work without a cluster | `vm4/dashboard/app.py` | How does a visitor know they are seeing a recorded run? |
| 3 | Rules on the workers, with 240 s of history | v1 pulled all history to the driver, so batches kept getting slower | `vm2/app/rules_distributed.py`, `history.py` | Why is 120 s of history wrong? |
| 4 | 600,000 labelled payments | A model needs labels that do not come from the rules | `vm1/generate_v2.py`, [dataset card](DATASET_CARD.md) | Name two harmless patterns that look like fraud |
| 5 | An endless replay into Kafka | The live site needs steady, realistic traffic | `vm1/replay.py` | What happens if a send times out but did arrive? |
| 6 | Behaviour features and boosted trees | "Unusual for this account" needs a baseline per account | `vm2/app/features.py`, `profiles.py` | Why can a payment not see others in the same second? |
| 7 | Account graph snapshots | Rings are visible only when accounts are joined | `vm2/app/graph.py` | Why 60 s snapshots with a 30 s wait? |
| 8 | Ensemble, cut-offs and reasons | Each detector misses something different | `vm2/app/scoring.py`, [results](RESULTS.md) | Which day sets the cut-offs, and why not the test days? |
| 9 | The live job, crash-safe tables, housekeeping | Parts that work alone can fail together | `vm2/app/live_scoring.py`, `tables.py`, `maintenance.py` | A batch dies after storing events but before scores. What happens? |
| 10 | Five pages and three fraud buttons | Interviewers understand by trying | `vm4/dashboard/`, `vm1/scenarios.py` | Why do demo payments not count anywhere? |
| 11 | The failure lab | "It survives failures" needs proof | `deploy/chaos.sh`, [report](../../evidence/v2_failures/README.md) | Which failure stops the system, and why? |
| 12 | One-command public deployment | A demo cannot depend on college Wi-Fi | `deploy/azure.sh`, [handover](HANDOVER.md) | Which ports are open? |
| 13 | The same tests on three machines | Containers on one computer share a kernel and a disk | `deploy/cluster.sh`, [report](../../evidence/v2_cluster/README.md) | What does switching off a machine take away? |
| 14 | A speed test | "How much can it handle?" is always asked | `deploy/bench.py`, [report](../../evidence/v2_speed/README.md) | Is the limit Kafka, the workers or the driver? |
| 15 | A check on IBM's data | We designed our own fraud | `vm2/training/external_check.py`, [report](../../evidence/v2_external/README.md) | Why leave out days 11 to 18? |
| 16 | README, questions, resume lines | Good work can still be explained badly | [questions](INTERVIEW.md) | Can you give the one-minute version from memory? |

## One payment, step by step

1. The replay sends it to Kafka. The key is the sending account, so one account's payments stay in order.
2. Every 10 s Spark reads what is new, sets broken messages aside and drops repeats.
3. The payment is added to `events`, if its id is new.
4. Spark makes sure today's account profiles and this minute's graph snapshot exist. Both are fixed once written.
5. Features are computed from the last 15 minutes, the profile and the snapshot.
6. Two models score it. A third combines their scores with the four rule flags. Cut-offs turn that into a decision with reasons.
7. The result is added to `transaction_scores`. Side by side, the v1 rules update their own tables.
8. The last two hours are published as small files, swapped in as one, and the website reads them.

## Words worth getting right

- **Near real-time**, not real-time: a decision takes seconds.
- **At-least-once delivery with repeatable writes**, not "exactly-once delivery".
- **Flagged** means review or block. **Blocked** is only the stronger one.
- **Synthetic** payments, always. Never "bank data".
