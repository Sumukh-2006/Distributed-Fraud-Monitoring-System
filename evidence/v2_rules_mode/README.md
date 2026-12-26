# The version 1 rules inside the version 2 stack

The original test file (`data/transactions.csv`), in time order, was sent through Kafka into the version 2 job with `SCORING_MODE=rules`, started by the
same script as the live system. The stored tables were then exported and checked by the original verifier.

| | Expected | Stored | Missing | Extra | Different |
|---|---:|---:|---:|---:|---:|
| Decisions | 1,990 | 1,990 | 0 | 0 | 0 |
| Alerts | 129 | 129 | 0 | 0 | not reported |

The verifier compares text, so the export writes true and false in small letters and amounts with two decimals, as in the answer key.
Before that change it called 14 alerts different: 725500.0 against 725500.00. No other value was touched.

Repeat the check:

```bash
python3 vm3/verifier/run_verification.py --actual-decisions evidence/v2_rules_mode/decisions.csv --actual-alerts evidence/v2_rules_mode/alerts.csv
```
