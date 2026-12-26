# Batch time against stored history

One batch of 200 new payments, Spark `local[2]` in Docker on an M-series Mac, 26 December 2026.

| Stored payments | v1: reload everything | v2: load 240 s |
|---:|---:|---:|
| 2,000 | 5.1 s | 1.8 s |
| 8,000 | 18.1 s | not run |
| 20,000 | 31.9 s | 1.5 s |
| 200,000 | not run (v1 already exceeds the 10 s trigger at 8,000) | 1.6 s |

v2 figures are the median of three batches, v1 figures are one batch. Both ran side by side on the same
machine, so treat them as a comparison and not as absolute speeds.

**Correctness.** Decisions and alerts match the v1 answer key exactly for in-order, random and late batches.
An earlier design loaded only 120 s of history and got up to 87 of 1,990 decisions wrong;
`vm2/tests/test_history.py` keeps that from coming back.

Reproduce: `docker compose -f deploy/compose.test.yml run --rm test python vm2/tests/bench_history.py new 2000 20000 200000`
