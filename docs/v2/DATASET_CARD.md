# Dataset card: synthetic payments v2

**What it is.** 14 days of payments between 20,000 invented accounts, made by `vm1/generate_v2.py`.
No real people, accounts or transactions.

| | Training set (seed 42) | Live set (seed 4242) |
|---|---:|---:|
| Payments | 604,771 | 604,777 |
| Fraud | 1.00% | 1.00% |
| Mule ring | 1,996 | 2,008 |
| Account takeover | 1,513 | 1,512 |
| Velocity burst | 1,223 | 1,220 |
| Round trip | 726 | 726 |
| Large amount | 605 | 605 |

Both sets use the same accounts and habits, but the payments differ. The live site replays the second set, so it
never shows a payment the model was trained on.

**Split.** By time: days 1 to 10 train, days 11 and 12 tune, days 13 and 14 test.

**Labels.** `is_fraud` comes from how the payment was made, not from the rules. Before the test days, 2% of frauds
are marked normal and the same number of normal payments are marked fraud, because real labels contain mistakes.
Test labels are exact. `fraud_pattern` is the truth and is for analysis only.

**Harmless look-alikes.** Salary runs, genuine large transfers, new phones, trips, phones shared in a family, busy
shops, and friends splitting a bill, which has the same shape as a small mule ring.

**Limits.** We designed both the fraud and the look-alikes. Good results show that the system works. They do not
show how it would perform on real fraud. Real fraudsters also adapt, and these do not.

**Reproduce.** `docker compose -f deploy/compose.test.yml run --rm test python vm1/generate_v2.py --out data/v2/train.parquet --seed 42`
