# Full-content model results

This directory contains cleaned metrics from experiments predicting the
direction of raw returns for the T+1, T+3, and T+5 horizons. It contains no raw
news, article URLs, prediction-level rows, database, Data Lake, embedding
cache, model weights, or credentials.

## Files

```text
hierarchical_phobert_metrics.json
fixed/
├── fulltext_only_metrics.json
├── fulltext_market_metrics.json
└── fulltext_market_history_metrics.json
expanded/
├── fulltext_only_metrics.json
├── fulltext_market_metrics.json
└── fulltext_market_history_metrics.json
```

`fixed` uses training data through 2024-12-31, validation data from 2025, and
test data after 2025-12-31. `expanded` uses training data through 2025-12-31,
validation data through 2026-04-30, and test data after 2026-04-30. Expanded is
a temporal holdout with a longer training window, not a multi-fold walk-forward
evaluation.

Binary experiment label order:

```text
0 = decrease: raw return < 0
1 = increase: raw return > 0
```

Zero returns and unavailable targets are masked. The neutral bands from the
Gold three-class label contract are not used in this binary experiment.

Macro-F1 is the primary metric. The full report and interpretation are in
`news_system/FULLTEXT_MODEL_EVALUATION_REPORT.md`.

Permutation importance for PhoBERT embedding, market, and history feature
groups is in `FEATURE_IMPORTANCE_REPORT.md`. The complete data for 30
permutations per feature is in `feature_importance_permutation.json`.

## Summary

| Setting | Feature set | T+1 Macro-F1 | T+3 Macro-F1 | T+5 Macro-F1 | Mean |
|---|---|---:|---:|---:|---:|
| Fixed | Fulltext-only | 0.4684 | 0.5208 | 0.5156 | 0.5016 |
| Fixed | Fulltext + market | 0.4621 | 0.5318 | 0.4965 | 0.4968 |
| Fixed | Fulltext + market + history | 0.4362 | 0.5037 | 0.5688 | 0.5029 |
| Expanded | Fulltext-only | 0.4353 | 0.5170 | 0.5377 | 0.4967 |
| Expanded | Fulltext + market | 0.4574 | 0.5348 | 0.5467 | 0.5130 |
| Expanded | Fulltext + market + history | 0.4377 | 0.5014 | 0.5976 | 0.5122 |

The JSON files preserve the objective history, class counts, split counts,
per-split metrics, per-class F1 scores, and confusion matrices produced by the
training pipeline. Local machine paths in the `input` field have been replaced
with logical dataset paths.
