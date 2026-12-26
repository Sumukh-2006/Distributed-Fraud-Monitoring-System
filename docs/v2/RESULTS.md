# Does the ensemble earn its place?

Tested once on days 13 and 14 of the synthetic dataset: 86,532 payments, 793 of them fraud (0.92%). No training or
tuning step read these days. Model version `20261226-60ec1d6`.

## Overall

| Setup | PR-AUC (95% range) | Fraud found at 90% precision | Fraud flagged | False alerts per 1,000 payments |
|---|---|---:|---:|---:|
| Rules only | 0.164 (0.111 to 0.230) | 0% | 26% | 7.3 |
| Behaviour model only | 0.749 (0.699 to 0.796) | 51% | 80% | 6.8 |
| Graph only | 0.288 (0.202 to 0.372) | 14% | 43% | 7.9 |
| Rules + model | 0.747 (0.698 to 0.796) | 50% | 80% | 6.9 |
| **Ensemble (all three)** | **0.815 (0.774 to 0.853)** | **63%** | **86%** | **6.3** |

Plain accuracy is left out on purpose: approving everything would score 99%.

## Share of each fraud pattern flagged

| Setup | Mule ring (278) | Account takeover (144) | Velocity burst (183) | Large amount (86) | Round trip (102)* |
|---|---:|---:|---:|---:|---:|
| Rules only | 0% | 0% | 66% | 100% | 0% |
| Behaviour model only | 68% | 98% | 84% | 100% | 65% |
| Graph only | 73% | 10% | 18% | 100% | 6% |
| Rules + model | 68% | 98% | 84% | 100% | 66% |
| **Ensemble** | **90%** | **98%** | **84%** | **100%** | **50%** |

\* Never shown to any model. It tests how the system handles a kind of fraud it was not trained on.
"Flagged" means REVIEW or BLOCK. Large amounts are 100% for every setup because 50,000 INR or more is always reviewed.

## What we learned

- **The graph adds something real.** Mules forwarding money look normal one payment at a time. The ensemble flags 90%
  of ring payments against 68% without the graph, with fewer false alerts.
- **The rules add almost nothing to the model's ranking.** Rules + model is no better than the model alone. We keep them as a
  floor for large payments, for explanations, and as an exact reference for testing the pipeline.
- **The ensemble is worse on the unseen pattern.** It flags 50% of round trips against 65% for the behaviour model
  alone. It learned to lean on graph signals that mean "ring", and a round trip is not one. Retraining when a new
  pattern appears would matter in practice.

## Limits

We designed both the fraud and the harmless look-alikes, so these numbers show that the system works. They are not a
prediction for real payments. Traffic was about 0.5 payments per second; at a much higher density the graph looks
different and the model would need retraining.

The numbers come from `python -m training.ablation`; raw output is in `evidence/v2_results/`.

## On data we did not design

The same features and models, retrained on IBM's public anti-money-laundering dataset, reach a PR-AUC of 0.206 where
chance gives 0.001. That is far below the 0.815 above, and the rules alone do no better than chance.
Details and limits: [`evidence/v2_external`](../../evidence/v2_external/README.md).
