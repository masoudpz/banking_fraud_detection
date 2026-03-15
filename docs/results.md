# Training And Backtesting Results

## Data Used

The reports in this repository were generated from the full PaySim dataset:

- source file: `data/raw/PS_20174392719_1491204439457_log.csv`
- total rows in backtesting report: `6,362,620`

## Phase 3 Training Summary

Source: `monitoring/reports/training_metrics.json`

### Logistic Regression

Validation:

- precision: `0.9965`
- recall: `1.0000`
- F1: `0.9983`
- PR-AUC: `0.5952`

Test:

- precision: `1.0000`
- recall: `0.9990`
- F1: `0.9995`
- PR-AUC: `0.9985`
- confusion matrix: `tp=4020, fp=0, tn=990025, fn=4`

### Random Forest

Validation:

- precision: `0.9896`
- recall: `1.0000`
- F1: `0.9948`
- PR-AUC: `0.9999`

Test:

- precision: `0.9998`
- recall: `0.9998`
- F1: `0.9998`
- PR-AUC: `1.0000`
- confusion matrix: `tp=4023, fp=1, tn=990024, fn=1`

### Training Interpretation

Both models perform extremely well on the final held-out test split.

Key points:

- Logistic regression achieved a cleaner confusion matrix on the test split with zero false positives.
- Random forest achieved slightly stronger fraud capture and nearly perfect PR-AUC.
- The difference is small enough that operational concerns can reasonably influence deployment choice.

The saved training report marks `logistic_regression` as the best artifact. That is acceptable for deployment, but it does not tell the whole story about historical stability.

## Phase 5 Backtesting Summary

Source: `monitoring/reports/backtesting_metrics.json`

Backtesting is the more important signal for model selection because it checks whether performance remains strong across multiple historical windows rather than only one split.

### Window 1

Best model: `random_forest`

Logistic regression test:

- precision: `0.2304`
- recall: `1.0000`
- F1: `0.3745`
- PR-AUC: `0.5705`
- confusion matrix: `tp=550, fp=1837, tn=962179, fn=0`

Random forest test:

- precision: `1.0000`
- recall: `1.0000`
- F1: `1.0000`
- PR-AUC: `0.9998`
- confusion matrix: `tp=550, fp=0, tn=964016, fn=0`

Interpretation:

- Logistic regression caught every fraud, but at the cost of too many false positives.
- Random forest preserved perfect recall without that precision collapse.

### Window 2

Best model: `random_forest`

Logistic regression test:

- precision: `0.9960`
- recall: `1.0000`
- F1: `0.9980`
- PR-AUC: `0.7120`
- confusion matrix: `tp=744, fp=3, tn=1041465, fn=0`

Random forest test:

- precision: `0.9713`
- recall: `1.0000`
- F1: `0.9854`
- PR-AUC: `1.0000`
- confusion matrix: `tp=744, fp=22, tn=1041446, fn=0`

Interpretation:

- In this window, logistic regression is much better than it was in window 1.
- Random forest still wins overall because its validation and historical profile remains more consistently strong.
- Both models retained perfect recall, which is valuable in fraud detection, but random forest showed stronger ranking quality through PR-AUC.

## Overall Conclusion

### Best offline model

`random_forest`

Why:

- Best model in both backtest windows
- Stronger PR-AUC over time
- Better stability under rolling retraining

### Best online deployment model right now

`logistic_regression`

Why:

- Much simpler artifact export
- Easy to reproduce with plain Python math in the streaming service
- Low operational complexity

## Engineering Tradeoff

The repository intentionally captures a realistic production tension:

- the strongest offline model is not always the easiest online model to serve
- the easiest online model may still be good enough if latency, portability, and operational simplicity matter more

In this project:

- choose `random_forest` when discussing offline champion performance
- choose `logistic_regression` when discussing the current deployed online scoring path

## Retraining Manifest

Source: `spark_pipeline/artifacts/retraining/retraining_manifest.json`

The current manifest selects:

- window 1: `random_forest`
- window 2: `random_forest`

That makes the retraining story consistent with the backtesting interpretation: if this project evolves toward a richer serving layer, random forest is the model family to prioritize next.
