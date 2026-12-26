# The same code on someone else's data

IBM's public anti-money-laundering dataset (synthetic,
[HI-Small on Kaggle](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml),
licence CDLA-Sharing-1.0, not redistributed here). Models were retrained on its days 3 to 8 and tested on days 9 and 10:
315,786 payments, 368 of them laundering (0.12%).

| Setup | PR-AUC | Compared with chance | Laundering found by checking the top 1% |
|---|---:|---:|---:|
| Rules only | 0.001 | no better | 0% |
| Graph only | 0.014 | 12 times | 16% |
| Behaviour model only | 0.176 | 151 times | 48% |
| Rules + model | 0.176 | 151 times | 48% |
| **Ensemble (all three)** | **0.206** | **177 times** | **44%** |

## What this says

- The behaviour model and the graph carry over to data we did not design. Combining them gives the best PR-AUC here too.
- The rules do not carry over at all. They were written for bursts within two minutes.
- The absolute score is much lower than on our own data (0.206 against 0.815). At 90% precision the ensemble finds only 4%.
  Our own dataset is easier than this one, and a real bank would be harder still.
- If an analyst can only check the top 1%, the behaviour model alone is slightly better than the ensemble (48% against 44%).

## What had to change

- US dollar payments between different accounts, days 1 to 10. After day 10 the file holds almost only laundering, which would flatter any model.
- Its laundering unfolds over days, so time runs 96 times faster for the window and graph features. The feature code is the same.
- It has no devices, cities or account ages, so those features are empty, and the rupee limits of rules 1 and 3 do not apply.
- Its payment format column is a strong hint (most laundering is ACH). We have no such column, so we left it out.

Repeat it with `python -m training.external_check data/v2/aml/HI-Small_Trans.csv evidence/v2_external`.
